//! A registry that declares an identity the installed one did not. Three replicas hold series,
//! some sharing a code, with volumes under them; each upgrades at a time of its own, whole or in
//! bounded steps, over writes it has not collected, while changes are delivered in pieces, out
//! of order and more than once. Every replica is checked against the model under its own
//! registry after each apply, collect and install. Some runs first bring every replica level,
//! so that rows sharing a code are known everywhere before any upgrade. Once all have upgraded and exchanged
//! everything, rows sharing a code are one on every replica with every volume under it, and
//! installing again sends nothing. Half the runs start from databases that record no shape, as
//! a build before shapes were recorded left them.

mod support;

use fongo_sync_sqlite::core::Change;
use fongo_sync_sqlite::{Collection, Made, Registry};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;
use support::peer::{Peer, same_everywhere, settle};
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE series (id INTEGER PRIMARY KEY, code TEXT, name TEXT)",
    "CREATE TABLE volumes (
        id INTEGER PRIMARY KEY,
        series_id INTEGER NOT NULL REFERENCES series(id) ON DELETE CASCADE,
        title TEXT)",
];

const ROWS: &str = "SELECT COALESCE(code, '-') || ' ' || COALESCE(name, '-') || ':' || COALESCE(
        (SELECT group_concat(title, ',') FROM
            (SELECT title FROM volumes WHERE series_id = series.id ORDER BY title)), '')
      FROM series ORDER BY 1";

fn registry(identity: bool) -> Registry {
    let series = Collection::minted("series", "series", "id")
        .field("code")
        .field("name");
    let series = if identity {
        series.identity(&["code"])
    } else {
        series
    };
    Registry::new(vec![
        series,
        Collection::minted("volumes", "volumes", "id")
            .owner("series_id", "series")
            .field("title"),
    ])
    .unwrap()
}

#[derive(Debug, Clone)]
enum Op {
    Make { code: u8, name: u8 },
    Volume { pick: u8, title: u8 },
    Recode { pick: u8, code: u8 },
    Rename { pick: u8, name: u8 },
    Retitle { pick: u8, title: u8 },
    Drop { pick: u8 },
    DropVolume { pick: u8 },
    Push,
    Deliver { from: u8, count: u8, reversed: bool },
    Upgrade { step: Option<usize> },
}

fn arb_op() -> impl Strategy<Value = Op> {
    let step = prop_oneof![
        Just(None),
        Just(Some(1)),
        Just(Some(2)),
        Just(Some(3)),
        Just(Some(64))
    ];
    prop_oneof![
        4 => (0u8..4, 0u8..4).prop_map(|(code, name)| Op::Make { code, name }),
        3 => (any::<u8>(), 0u8..4).prop_map(|(pick, title)| Op::Volume { pick, title }),
        2 => (any::<u8>(), 0u8..4).prop_map(|(pick, code)| Op::Recode { pick, code }),
        1 => (any::<u8>(), 0u8..4).prop_map(|(pick, name)| Op::Rename { pick, name }),
        1 => (any::<u8>(), 0u8..4).prop_map(|(pick, title)| Op::Retitle { pick, title }),
        1 => any::<u8>().prop_map(|pick| Op::Drop { pick }),
        1 => any::<u8>().prop_map(|pick| Op::DropVolume { pick }),
        3 => Just(Op::Push),
        4 => (any::<u8>(), 1u8..12, any::<bool>())
            .prop_map(|(from, count, reversed)| Op::Deliver { from, count, reversed }),
        1 => step.prop_map(|step| Op::Upgrade { step }),
    ]
}

/// The code a draw names: none for 0, so that some series share no identity.
fn code(n: u8) -> String {
    match n {
        0 => "NULL".into(),
        n => format!("'c{n}'"),
    }
}

/// The id of the `pick`th row of `table`, as SQL; no row where the table is empty.
fn picked(table: &str, pick: u8) -> String {
    format!(
        "(SELECT id FROM {table} ORDER BY id LIMIT 1
          OFFSET {pick} % max(1, (SELECT count(*) FROM {table})))"
    )
}

async fn upgrade(peer: &mut Peer, upgraded: &mut bool, step: Option<usize>) {
    *upgraded = true;
    match step {
        None => peer.upgrade(registry(true)).await,
        Some(rows) => peer.upgrade_in_steps(registry(true), rows).await,
    }
}

async fn forget_shapes(peer: &mut Peer) {
    peer.run("DELETE FROM fongo_meta WHERE key LIKE 'shape:%'")
        .await;
}

async fn perform(
    world: &World,
    peer: &mut Peer,
    upgraded: &mut bool,
    hub: &mut Vec<Change>,
    op: &Op,
) {
    world.later(1);
    match *op {
        Op::Make { code: c, name } => {
            let sql = format!(
                "INSERT INTO series (code, name) VALUES ({}, 'n{name}')",
                code(c)
            );
            peer.run(&sql).await;
        }
        Op::Volume { pick, title } => {
            let sql = format!(
                "INSERT INTO volumes (series_id, title) SELECT id, 't{title}' FROM series
                  WHERE id = {}",
                picked("series", pick)
            );
            peer.run(&sql).await;
        }
        Op::Recode { pick, code: c } => {
            let sql = format!(
                "UPDATE series SET code = {} WHERE id = {}",
                code(c),
                picked("series", pick)
            );
            peer.run(&sql).await;
        }
        Op::Rename { pick, name } => {
            let sql = format!(
                "UPDATE series SET name = 'n{name}' WHERE id = {}",
                picked("series", pick)
            );
            peer.run(&sql).await;
        }
        Op::Retitle { pick, title } => {
            let sql = format!(
                "UPDATE volumes SET title = 't{title}' WHERE id = {}",
                picked("volumes", pick)
            );
            peer.run(&sql).await;
        }
        Op::Drop { pick } => {
            let sql = format!("DELETE FROM series WHERE id = {}", picked("series", pick));
            peer.run(&sql).await;
        }
        Op::DropVolume { pick } => {
            let sql = format!("DELETE FROM volumes WHERE id = {}", picked("volumes", pick));
            peer.run(&sql).await;
        }
        Op::Push => {
            peer.push(hub).await;
        }
        Op::Deliver {
            from,
            count,
            reversed,
        } => {
            if hub.is_empty() {
                return;
            }
            let from = from as usize % hub.len();
            let to = (from + count as usize).min(hub.len());
            let mut part = hub[from..to].to_vec();
            if reversed {
                part.reverse();
            }
            peer.apply(&part).await;
        }
        Op::Upgrade { step } => upgrade(peer, upgraded, step).await,
    }
}

async fn run(
    seed: u64,
    shapeless: bool,
    before: &[(usize, Op)],
    level: bool,
    script: &[(usize, Op)],
) {
    let world = World::new(seed);
    let mut hub = Vec::new();
    let mut peers = Vec::new();
    for n in 0..3 {
        let mut peer = Peer::in_world(&world, n, SCHEMA, registry(false)).await;
        if shapeless {
            forget_shapes(&mut peer).await;
        }
        peers.push(peer);
    }
    let mut upgraded = [false; 3];
    // Rows every replica already holds when the first of them upgrades are joined by nothing
    // but the install.
    for (n, op) in before {
        let op = match op {
            Op::Upgrade { .. } => &Op::Push,
            op => op,
        };
        perform(&world, &mut peers[*n], &mut upgraded[*n], &mut hub, op).await;
    }
    if level {
        settle(&mut peers, &mut hub).await;
    }
    for (n, op) in script {
        perform(&world, &mut peers[*n], &mut upgraded[*n], &mut hub, op).await;
    }
    for (n, peer) in peers.iter_mut().enumerate() {
        if !upgraded[n] {
            let step = [None, Some(1), Some(3)][(seed % 3) as usize];
            upgrade(peer, &mut upgraded[n], step).await;
        }
    }
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, ROWS).await;
    let mut codes: Vec<&str> = rows
        .iter()
        .map(|r| r.split(' ').next().unwrap())
        .filter(|c| *c != "-")
        .collect();
    let all = codes.len();
    codes.dedup();
    assert_eq!(codes.len(), all, "rows share a code: {rows:?}");
    for (n, peer) in peers.iter_mut().enumerate() {
        peer.upgrade(registry(true)).await;
        let sent = peer.push(&mut Vec::new()).await;
        assert!(
            sent.is_empty(),
            "peer {n} sent after installing again: {sent:?}"
        );
    }
    assert_eq!(same_everywhere(&mut peers, ROWS).await, rows);
}

/// As `tests/property.rs` reads them.
fn cases() -> u32 {
    std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(48)
}

fn rng_seed() -> RngSeed {
    match std::env::var("PROPTEST_RNG_SEED") {
        Ok(_) => ProptestConfig::default().rng_seed,
        Err(_) => RngSeed::Fixed(17),
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: cases(),
        rng_seed: rng_seed(),
        failure_persistence: None,
        max_shrink_time: support::shrink_time(),
        ..ProptestConfig::default()
    })]
    #[test]
    fn replicas_upgrading_to_an_identity_at_different_times_agree_with_the_model(
        seed in any::<u64>(),
        shapeless in any::<bool>(),
        before in proptest::collection::vec((0usize..3, arb_op()), 0..40),
        level in any::<bool>(),
        script in proptest::collection::vec((0usize..3, arb_op()), 0..100)
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(run(seed, shapeless, &before, level, &script));
    }
}

/// One replica holds `pairs` pairs of series sharing a code, each series with a volume of its
/// own and one titled as its pair's is, all sent; then writes it has not collected; then the
/// upgrade. Installed in steps of `rows` rows it ends as a copy installed whole does, and a
/// second replica that takes what it sends shows the same.
async fn upgraded_over(pairs: usize, rows: usize, shapeless: bool) {
    let world = World::new(pairs as u64);
    let mut hub = Vec::new();
    let mut first = Peer::in_world(&world, 0, SCHEMA, registry(false)).await;
    let other = Peer::in_world(&world, 1, SCHEMA, registry(true)).await;
    for sql in [
        format!(
            "WITH RECURSIVE n (i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < {})
             INSERT INTO series (code, name) SELECT 'c' || (i / 2), 'n' || i FROM n",
            pairs * 2 - 1
        ),
        "INSERT INTO volumes (series_id, title) SELECT id, 'own' || id FROM series".into(),
        "INSERT INTO volumes (series_id, title) SELECT id, 'both' FROM series".into(),
    ] {
        first.run(&sql).await;
    }
    first.push(&mut hub).await;
    world.later(5);
    for sql in [
        "UPDATE series SET name = name || '!' WHERE id % 3 = 0",
        "DELETE FROM series WHERE id % 7 = 0",
        "INSERT INTO volumes (series_id, title) SELECT id, 'late' FROM series WHERE id % 5 = 0",
        "INSERT INTO series (code, name) VALUES ('c0', 'late'), ('c1', 'late')",
        "UPDATE series SET code = 'c2' WHERE id = 11",
    ] {
        first.run(sql).await;
    }
    if shapeless {
        forget_shapes(&mut first).await;
    }
    let mut whole = first.copy(&world, 2).await;
    whole.upgrade(registry(true)).await;
    let whole_sent = whole.push(&mut Vec::new()).await;
    first.upgrade_in_steps(registry(true), rows).await;
    let sent = first.push(&mut hub).await;
    assert_eq!(sent.len(), whole_sent.len(), "{pairs} pairs by {rows}");
    let mut peers = vec![first, other];
    settle(&mut peers, &mut hub).await;
    let shown = same_everywhere(&mut peers, ROWS).await;
    assert_eq!(whole.lines(ROWS).await, shown, "{pairs} pairs by {rows}");
    let series = peers[0]
        .int("SELECT count(*) - count(DISTINCT code) FROM series")
        .await;
    assert_eq!(series, 0, "{shown:?}");
    peers[0].upgrade_in_steps(registry(true), rows).await;
    assert!(peers[0].push(&mut Vec::new()).await.is_empty());
}

#[tokio::test]
async fn an_identity_declared_over_a_few_rows_joins_them_in_steps() {
    for shapeless in [false, true] {
        upgraded_over(4, 1, shapeless).await;
        upgraded_over(9, 2, shapeless).await;
    }
}

// One case to a test: together they outlast a test's time limit on a busy machine.
#[tokio::test]
async fn an_identity_declared_over_hundreds_of_rows_joins_them_in_small_steps() {
    upgraded_over(150, 7, false).await;
}

#[tokio::test]
async fn an_identity_declared_over_hundreds_of_rows_joins_them_in_large_steps() {
    upgraded_over(150, 64, false).await;
}

#[tokio::test]
async fn an_identity_declared_over_hundreds_of_rows_recording_no_shape_joins_them_in_small_steps() {
    upgraded_over(150, 7, true).await;
}

#[tokio::test]
async fn an_identity_declared_over_hundreds_of_rows_recording_no_shape_joins_them_in_large_steps() {
    upgraded_over(150, 64, true).await;
}

/// A series the upgrade joins to another, whose row a table outside the registry holds so that
/// it cannot be removed, stands on with its own id in its mapping. Asked with others, in any
/// order, its id names the group, as asked alone: the checks here name references through
/// `gids_of`.
#[tokio::test]
async fn a_series_left_standing_by_the_upgrade_names_its_group_among_others() {
    let shelved: Vec<&str> = SCHEMA
        .iter()
        .copied()
        .chain(["CREATE TABLE shelf (series_id INTEGER NOT NULL REFERENCES series(id))"])
        .collect();
    let mut peer = Peer::new(&shelved, registry(false)).await;
    peer.run(
        "INSERT INTO series (code, name) VALUES ('c1', 'one'), ('c1', 'two'), ('c2', 'alone')",
    )
    .await;
    peer.push(&mut Vec::new()).await;
    peer.run("INSERT INTO shelf VALUES (1), (2)").await;
    let order = [2, 1, 3, 2, 99];
    let original = peer
        .replica
        .gids_of(&mut peer.conn, "series", &order)
        .await
        .unwrap();
    peer.upgrade(registry(true)).await;
    let mut alone = Vec::new();
    for id in 1..=3 {
        alone.push(Some(peer.gid("series", id).await));
    }
    assert_eq!(alone[0], alone[1]);
    assert_ne!(alone[0], alone[2]);
    let mapped = peer
        .int("SELECT count(DISTINCT gid) FROM fongo_ids WHERE collection = 'series'")
        .await;
    assert_eq!(mapped, 3, "each row still holds an id of its own");
    assert_ne!(original[0], original[1]);
    assert_eq!(
        peer.replica
            .mapped_gids(&mut peer.conn, "series", &order)
            .await
            .unwrap(),
        original,
        "a retained row still names its own entity, even when its group has another id"
    );
    for order in [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ] {
        let together = peer
            .replica
            .gids_of(&mut peer.conn, "series", &order)
            .await
            .unwrap();
        let one_by_one: Vec<_> = order.iter().map(|&id| alone[id as usize - 1]).collect();
        assert_eq!(together, one_by_one, "{order:?}");
    }
    let listed = peer
        .replica
        .gids_in(&mut peer.conn, "series")
        .await
        .unwrap();
    assert_eq!(
        listed,
        [
            ("[1]".to_string(), alone[0].unwrap()),
            ("[2]".to_string(), alone[1].unwrap()),
            ("[3]".to_string(), alone[2].unwrap()),
        ]
    );
    assert_eq!(
        peer.replica
            .gids_in(&mut peer.conn, "no_such")
            .await
            .unwrap(),
        []
    );
}

async fn made(peer: &mut Peer, gid: fongo_sync_sqlite::core::Gid) -> Option<Made> {
    peer.replica
        .made(&mut peer.conn, "series", gid)
        .await
        .unwrap()
}

/// A series found when its collection was first installed was made by no replica. Once the
/// upgrade joins a series made since on another replica to it, the group's earliest making is
/// that adoption, so every replica says no replica made either.
#[tokio::test]
async fn a_series_the_upgrade_joins_to_one_found_at_install_was_made_by_no_replica() {
    let mut first = Peer::bare(SCHEMA, registry(false)).await;
    first
        .run("INSERT INTO series (code, name) VALUES ('c1', 'found')")
        .await;
    first.install().await;
    let mut peers = vec![first, Peer::new(SCHEMA, registry(false)).await];
    peers[1]
        .run("INSERT INTO series (code, name) VALUES ('c1', 'made')")
        .await;
    let mut hub = Vec::new();
    settle(&mut peers, &mut hub).await;
    let found = peers[0].gid("series", 1).await;
    let id = peers[1]
        .int("SELECT id FROM series WHERE name = 'made'")
        .await;
    let since = peers[1].gid("series", id).await;
    for peer in peers.iter_mut() {
        assert_eq!(made(peer, found).await, Some(Made::Adopted));
    }
    assert_eq!(made(&mut peers[0], since).await, Some(Made::Elsewhere));
    assert_eq!(made(&mut peers[1], since).await, Some(Made::Here));
    for peer in peers.iter_mut() {
        peer.upgrade(registry(true)).await;
    }
    settle(&mut peers, &mut hub).await;
    for peer in peers.iter_mut() {
        for gid in [found, since] {
            assert_eq!(made(peer, gid).await, Some(Made::Adopted));
        }
    }
}

#[tokio::test]
async fn mapped_gids_follow_collection_and_the_callers_transaction() {
    use fongo_sync_sqlite::{Error, Replica};
    use sqlx::Connection;

    let mut peer = Peer::bare(SCHEMA, registry(false)).await;
    let replica = peer.replica.clone();
    let conn = &mut peer.conn;
    assert!(matches!(
        replica.mapped_gids(conn, "series", &[]).await,
        Err(Error::NotInstalled)
    ));
    replica.install(conn).await.unwrap();
    let ids = [-1, 0, i64::MAX, -1];
    sqlx::query(
        "INSERT INTO series (id, name) VALUES (-1, 'a'), (0, 'b'), (9223372036854775807, 'c')",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        replica.mapped_gids(conn, "series", &ids).await.unwrap(),
        [None; 4]
    );
    replica.collect(conn).await.unwrap();
    let original = replica.gids_of(conn, "series", &ids).await.unwrap();
    assert!(original.iter().all(Option::is_some));
    assert_eq!(
        replica.mapped_gids(conn, "series", &ids).await.unwrap(),
        original
    );
    assert!(
        replica
            .mapped_gids(conn, "series", &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        replica.mapped_gids(conn, "unknown", &ids).await.unwrap(),
        [None; 4]
    );
    assert_eq!(
        replica.mapped_gids(conn, "volumes", &ids).await.unwrap(),
        [None; 4]
    );
    let natural = Replica::new(
        Registry::new(vec![
            Collection::natural("series", "series", &["id"]).field("id"),
        ])
        .unwrap(),
    );
    assert_eq!(
        natural.mapped_gids(conn, "series", &ids).await.unwrap(),
        [None; 4]
    );

    let mut tx = conn.begin().await.unwrap();
    sqlx::query("DELETE FROM series WHERE id = -1")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(
        replica.mapped_gids(&mut tx, "series", &ids).await.unwrap(),
        original
    );
    replica.collect(&mut tx).await.unwrap();
    assert_eq!(
        replica.mapped_gids(&mut tx, "series", &ids).await.unwrap(),
        [None, original[1], original[2], None]
    );
    sqlx::query("INSERT INTO series (id, name) VALUES (-1, 'replacement')")
        .execute(&mut *tx)
        .await
        .unwrap();
    replica.collect(&mut tx).await.unwrap();
    let replacement = replica.mapped_gids(&mut tx, "series", &[-1]).await.unwrap()[0];
    assert!(replacement.is_some() && replacement != original[0]);
    tx.rollback().await.unwrap();
    assert_eq!(
        replica.mapped_gids(conn, "series", &ids).await.unwrap(),
        original
    );
}

#[tokio::test]
async fn mapped_gids_reject_ambiguous_or_malformed_mappings() {
    use fongo_sync_sqlite::Error;
    let mut peer = Peer::new(SCHEMA, registry(false)).await;
    peer.run("INSERT INTO series (name) VALUES ('one'), ('two')")
        .await;
    peer.push(&mut Vec::new()).await;
    let id = peer.gid("series", 1).await;
    peer.run("CREATE TEMP TABLE fongo_ids (x)").await;
    assert_eq!(
        peer.replica
            .mapped_gids(&mut peer.conn, "series", &[1])
            .await
            .unwrap(),
        [Some(id)]
    );
    for sql in [
        "UPDATE main.fongo_ids SET gid = x'01' WHERE local = 2",
        "UPDATE main.fongo_ids SET local = 1, gid = zeroblob(16) WHERE local = 2",
    ] {
        peer.run(sql).await;
        assert!(matches!(
            peer.replica
                .mapped_gids(&mut peer.conn, "series", &[1, 2])
                .await,
            Err(Error::Corrupt(_))
        ));
    }
}
/// A new series and its volume are collected together. The series joins an existing
/// row and its local id is reused. The next series made there joins a different row in
/// the same collect that records its own volume. Each volume must keep its own owner.
#[tokio::test]
async fn a_volume_names_the_series_that_just_reused_a_merged_rows_id() {
    let world = World::new(16387382525199330939);
    let mut a = Peer::in_world(&world, 0, SCHEMA, registry(false)).await;
    let b = Peer::in_world(&world, 1, SCHEMA, registry(true)).await;
    let mut hub = Vec::new();
    a.run("INSERT INTO series VALUES (1, 'a', 'one'), (2, 'b', 'two')")
        .await;
    a.push(&mut hub).await;
    a.run("INSERT INTO series VALUES (3, 'a', 'one')").await;
    a.run("INSERT INTO volumes VALUES (1, 3, 'first')").await;
    a.upgrade_in_steps(registry(true), 2).await;
    assert_eq!(
        a.lines("SELECT CAST(id AS TEXT) FROM series ORDER BY id")
            .await,
        ["1", "2"]
    );
    a.run("INSERT INTO series VALUES (3, 'b', 'two')").await;
    a.run("INSERT INTO volumes VALUES (2, 3, 'second')").await;
    a.push(&mut hub).await;
    let mut peers = [a, b];
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, ROWS).await;
    assert_eq!(rows, ["a one:first", "b two:second"]);
}
