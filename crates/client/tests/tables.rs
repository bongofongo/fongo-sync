//! The client's own tables: layouts 1, which recorded no layout, 2 and 3 are upgraded in place; a
//! build of layout 1 fails on later tables, and one of layout 2 refuses them by their recorded
//! layout; this build refuses a later layout; a device whose tables were upgraded from before
//! layout 4 counts as having skipped an envelope, and one upgraded from layout 6 or 7 walks
//! nothing again; what layout 8 packed into one number is taken apart into its columns.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::protocol::api::CAPABILITIES_PATH;
use fongo_sync_client::{
    Apply, Error, LogFault, Method, create_library, fetch, fingerprint, join_library, sync_with,
};
use support::store::MemStore;
use support::{Peer, Server, as_layout_eight, assert_converged, now};

async fn pair(server: &Server) -> [Peer; 2] {
    let made = create_library(server, now).await.unwrap();
    let joined = join_library(server, &made.recovery_code(), now)
        .await
        .unwrap();
    [Peer::new(made).await, Peer::new(joined).await]
}

/// The tables as a build of layout 1 makes them.
const LAYOUT_ONE: [&str; 2] = [
    "CREATE TABLE IF NOT EXISTS fongo_client_state (
    library BLOB PRIMARY KEY,
    cursor INTEGER NOT NULL DEFAULT 0,
    through INTEGER,
    envelope BLOB)",
    "CREATE TABLE IF NOT EXISTS fongo_client_appended (
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    through INTEGER NOT NULL,
    PRIMARY KEY (library, seq))",
];

/// A row of `fongo_client_state` that layout 1 has columns for.
type StateRow = (Vec<u8>, i64, Option<i64>, Option<Vec<u8>>);

/// Puts the client's rows into tables of layout 1, as a build of that layout would have left them.
async fn as_layout_one(peer: &mut Peer) {
    let state: Vec<StateRow> = sqlx::query_as(
        "SELECT library, cursor, sending_through, sending_envelope FROM fongo_client_state",
    )
    .fetch_all(&mut peer.conn)
    .await
    .unwrap();
    let appended: Vec<(Vec<u8>, i64, i64)> =
        sqlx::query_as("SELECT library, seq, through FROM fongo_client_appended")
            .fetch_all(&mut peer.conn)
            .await
            .unwrap();
    for table in ["meta", "state", "appended", "passed"] {
        peer.run(&format!("DROP TABLE fongo_client_{table}")).await;
    }
    for sql in LAYOUT_ONE {
        peer.run(sql).await;
    }
    for (library, cursor, through, envelope) in state {
        sqlx::query("INSERT INTO fongo_client_state VALUES (?, ?, ?, ?)")
            .bind(library)
            .bind(cursor)
            .bind(through)
            .bind(envelope)
            .execute(&mut peer.conn)
            .await
            .unwrap();
    }
    for (library, seq, through) in appended {
        sqlx::query("INSERT INTO fongo_client_appended VALUES (?, ?, ?)")
            .bind(library)
            .bind(seq)
            .bind(through)
            .execute(&mut peer.conn)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn tables_of_layout_one_are_upgraded_in_place_and_a_build_of_it_then_fails() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    b.run("INSERT INTO settings VALUES ('b1', 'x')").await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    // An append whose answer is lost leaves its envelope recorded.
    a.run("INSERT INTO settings VALUES ('a1', 'x')").await;
    let mut once = true;
    server.lose_if(move |r| r.method == Method::Post && std::mem::take(&mut once));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    b.run("INSERT INTO settings VALUES ('b2', 'x')").await;
    b.sync(&server).await.unwrap();

    as_layout_one(&mut a).await;
    assert_eq!(a.cursor().await, 1);
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.lines("SELECT CAST(layout AS TEXT) FROM fongo_client_meta")
            .await,
        ["9"]
    );
    // The recorded envelope was found in the log, not sent again.
    assert_eq!(server.log(id).len(), 3);
    assert_eq!(a.cursor().await, 3);

    // A layout-1 build's sync asks for capabilities and adds a row for a library that has none,
    // then reads these columns, and would later write them; both now fail, so it stops at the
    // read, before it reads the log or writes anything else.
    for sql in [
        "SELECT cursor, through, envelope FROM fongo_client_state WHERE library = ?",
        "UPDATE fongo_client_state SET through = NULL, envelope = NULL WHERE library = ?",
    ] {
        let failed = sqlx::query(sql).bind(&id.0[..]).execute(&mut a.conn).await;
        assert!(failed.is_err(), "{sql}");
    }
    b.sync(&server).await.unwrap();
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn tables_of_a_later_layout_are_refused_before_reaching_the_server() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    a.run("UPDATE fongo_client_meta SET layout = 10").await;
    let asked = server.count(Method::Get, CAPABILITIES_PATH);
    let written = a.lines("SELECT CAST(total_changes() AS TEXT)").await;
    let refused = a.sync(&server).await;
    assert!(
        matches!(
            refused,
            Err(Error::NewerClientTables {
                found: 10,
                known: 9
            })
        ),
        "{refused:?}"
    );
    assert_eq!(server.count(Method::Get, CAPABILITIES_PATH), asked);
    let since = a.lines("SELECT CAST(total_changes() AS TEXT)").await;
    assert_eq!(since, written, "a later layout's tables were written to");
    let id = a.credentials.library_id();
    assert!(matches!(
        fongo_sync_client::cursor(&mut a.conn, id).await,
        Err(Error::NewerClientTables { .. })
    ));
}

/// The tables as a build of layout 2 makes them, and its record of their layout.
const LAYOUT_TWO: [&str; 4] = [
    "CREATE TABLE IF NOT EXISTS fongo_client_meta (layout INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS fongo_client_state (
    library BLOB PRIMARY KEY,
    cursor INTEGER NOT NULL DEFAULT 0,
    sending_through INTEGER,
    sending_envelope BLOB,
    sending_after INTEGER,
    stopped_seq INTEGER,
    stopped_digest BLOB,
    passing_seq INTEGER,
    passing_digest BLOB)",
    "CREATE TABLE IF NOT EXISTS fongo_client_appended (
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    through INTEGER NOT NULL,
    digest BLOB,
    PRIMARY KEY (library, seq))",
    "INSERT INTO fongo_client_meta (layout) VALUES (2)",
];

/// The columns of `fongo_client_state` that layout 2 has.
const STATE_TWO: &str = "library, cursor, sending_through, sending_envelope, sending_after, \
                         stopped_seq, stopped_digest, passing_seq, passing_digest";

/// Puts the client's rows into tables of layout 2, as a build of that layout would have left them.
async fn as_layout_two(peer: &mut Peer) {
    for sql in [
        "CREATE TEMP TABLE old_state AS SELECT * FROM fongo_client_state".to_string(),
        "CREATE TEMP TABLE old_appended AS SELECT * FROM fongo_client_appended".to_string(),
        "DROP TABLE fongo_client_meta".to_string(),
        "DROP TABLE fongo_client_state".to_string(),
        "DROP TABLE fongo_client_appended".to_string(),
        "DROP TABLE fongo_client_passed".to_string(),
        "DROP TABLE fongo_client_unclaimed".to_string(),
        "DROP TABLE fongo_client_retiring".to_string(),
        "DROP TABLE fongo_client_uploads".to_string(),
        "DROP TABLE fongo_client_downloads".to_string(),
        "DROP TABLE fongo_client_conflicts".to_string(),
        "DROP TABLE fongo_client_refused".to_string(),
        "DROP TABLE fongo_client_named".to_string(),
        "DROP TABLE fongo_client_moved".to_string(),
    ]
    .into_iter()
    .chain(LAYOUT_TWO.map(String::from))
    .chain([
        format!("INSERT INTO fongo_client_state SELECT {STATE_TWO} FROM temp.old_state"),
        "INSERT INTO fongo_client_appended SELECT library, seq, through, digest
         FROM temp.old_appended"
            .to_string(),
        "DROP TABLE temp.old_state".to_string(),
        "DROP TABLE temp.old_appended".to_string(),
    ]) {
        peer.run(&sql).await;
    }
}

/// Puts the client's tables back to layout 4, as a build of that layout would have left them.
async fn as_layout_four(peer: &mut Peer) {
    as_layout_eight(&mut peer.conn).await;
    for sql in [
        "ALTER TABLE fongo_client_state DROP COLUMN rescan",
        "ALTER TABLE fongo_client_state DROP COLUMN fetch_digest",
        "DROP TABLE fongo_client_uploads",
        "DROP TABLE fongo_client_downloads",
        "DROP TABLE fongo_client_conflicts",
        "DROP TABLE fongo_client_refused",
        "DROP TABLE fongo_client_named",
        "DROP TABLE fongo_client_moved",
        "UPDATE fongo_client_meta SET layout = 4",
    ] {
        peer.run(sql).await;
    }
}

/// Puts the client's tables back to layout 3, as a build of that layout would have left them.
async fn as_layout_three(peer: &mut Peer) {
    as_layout_four(peer).await;
    for sql in [
        "ALTER TABLE fongo_client_state DROP COLUMN sending_claims",
        "ALTER TABLE fongo_client_state DROP COLUMN skipped",
        "ALTER TABLE fongo_client_state DROP COLUMN settled_sent",
        "ALTER TABLE fongo_client_state DROP COLUMN blobs_seen",
        "DROP TABLE fongo_client_unclaimed",
        "DROP TABLE fongo_client_retiring",
        "UPDATE fongo_client_meta SET layout = 3",
    ] {
        peer.run(sql).await;
    }
}

async fn skipped_of(peer: &mut Peer) -> Vec<String> {
    peer.lines("SELECT coalesce(CAST(skipped AS TEXT), 'never') FROM fongo_client_state")
        .await
}

#[tokio::test]
async fn tables_of_layout_three_are_upgraded_in_place_and_count_as_having_skipped() {
    let server = Server::new();
    server.with(|s| s.caps.blobs = true);
    let [mut a, mut b] = pair(&server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(skipped_of(&mut a).await, ["never"]);
    as_layout_three(&mut a).await;
    assert_eq!(layout_of(&mut a).await, ["3"]);
    let report = a.sync(&server).await.unwrap();
    assert_eq!(layout_of(&mut a).await, ["9"]);
    assert_eq!(skipped_of(&mut a).await, ["0"]);
    assert!(report.files.skipped, "{report:?}");
    // The device that never upgraded did not skip.
    assert!(!b.sync(&server).await.unwrap().files.skipped);
}

async fn layout_of(peer: &mut Peer) -> Vec<String> {
    peer.lines("SELECT CAST(layout AS TEXT) FROM fongo_client_meta")
        .await
}

#[tokio::test]
async fn tables_of_layout_two_are_upgraded_in_place_and_hash_the_log_read_so_far() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    for key in ["b1", "b2", "b3"] {
        b.run(&format!("INSERT INTO settings VALUES ('{key}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    a.sync(&server).await.unwrap();
    // An append whose answer is lost leaves its envelope recorded.
    a.run("INSERT INTO settings VALUES ('a1', 'x')").await;
    let mut once = true;
    server.lose_if(move |r| r.method == Method::Post && std::mem::take(&mut once));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    as_layout_two(&mut a).await;
    assert_eq!(layout_of(&mut a).await, ["2"]);
    assert_eq!(
        fingerprint(&mut a.conn, id).await.unwrap().seq,
        0,
        "layout 2 kept no fingerprint"
    );

    // A failure part-way through the upgrade leaves layout 2 as it was.
    a.run(
        "CREATE TEMP TRIGGER crash BEFORE UPDATE ON fongo_client_state
         BEGIN SELECT RAISE(ABORT, 'crash'); END",
    )
    .await;
    assert!(matches!(a.sync(&server).await, Err(Error::Database(_))));
    a.run("DROP TRIGGER temp.crash").await;
    assert_eq!(layout_of(&mut a).await, ["2"]);
    let columns = a
        .lines("SELECT name FROM pragma_table_info('fongo_client_state')")
        .await;
    assert_eq!(columns.join(", "), STATE_TWO);

    a.sync(&server).await.unwrap();
    assert_eq!(layout_of(&mut a).await, ["9"]);
    // The recorded envelope was found in the log, not sent again.
    assert_eq!(server.log(id).len(), 4);
    assert_eq!(a.cursor().await, 4);
    b.sync(&server).await.unwrap();
    let ours = fingerprint(&mut a.conn, id).await.unwrap();
    assert_eq!(ours.seq, 4);
    assert_eq!(ours, fingerprint(&mut b.conn, id).await.unwrap());
    // A build of layout 2 reads the recorded layout first and refuses any but its own.
    assert_eq!(layout_of(&mut a).await, ["9"]);
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn a_log_rolled_back_before_an_upgrade_is_found_by_hashing_it() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    for key in ["b1", "b2", "b3"] {
        b.run(&format!("INSERT INTO settings VALUES ('{key}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    a.sync(&server).await.unwrap();
    as_layout_two(&mut a).await;
    server.roll_back(id, 2);
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::LogFault(LogFault::Behind { cursor: 3 }))
    ));
}

/// Several connections to one database of layout 2 sync at once, each on a thread of its own: one
/// upgrades the tables and the others wait for it, in either journal mode.
#[test]
fn connections_upgrading_at_once_all_succeed() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    for wal in [false, true] {
        for round in 0..8 {
            let dir = support::scratch(&format!("upgrading-at-once-{wal}-{round}"));
            let path = dir.join("x.db");
            let server = Server::new();
            let made = runtime().block_on(async {
                let made = create_library(&server, now).await.unwrap();
                let mut a = Peer::new_at(&path, made.clone()).await;
                if wal {
                    a.run("PRAGMA journal_mode = WAL").await;
                }
                a.run("INSERT INTO settings VALUES ('a', 'x')").await;
                a.sync(&server).await.unwrap();
                as_layout_two(&mut a).await;
                made
            });
            std::thread::scope(|scope| {
                let syncs: Vec<_> = (0..3)
                    .map(|_| {
                        scope.spawn(|| {
                            runtime().block_on(async {
                                let mut peer = Peer::open(&path, made.clone()).await;
                                peer.sync(&server).await
                            })
                        })
                    })
                    .collect();
                for sync in syncs {
                    let synced = sync.join().unwrap();
                    assert!(synced.is_ok(), "wal {wal}, round {round}: {synced:?}");
                }
            });
            runtime().block_on(async {
                let mut a = Peer::open(&path, made).await;
                assert_eq!(layout_of(&mut a).await, ["9"]);
            });
        }
    }
}

/// The layout of the client's tables as a build of layout `known`, 2 or later, reads it before
/// anything else, its statements and rule as those builds have them: `Err` with the layout found
/// when it refuses.
async fn reads_layout(conn: &mut sqlx::SqliteConnection, known: i64) -> Result<(), (i64, i64)> {
    let exists = |table: &'static str| {
        sqlx::query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").bind(table)
    };
    if exists("fongo_client_meta")
        .fetch_optional(&mut *conn)
        .await
        .unwrap()
        .is_none()
    {
        return Ok(());
    }
    let found: Vec<i64> = sqlx::query_scalar("SELECT layout FROM fongo_client_meta")
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    match found[..] {
        [] => Ok(()),
        [earlier] if earlier <= known => Ok(()),
        [later] => Err((later, known)),
        _ => panic!("no single known layout"),
    }
}

#[tokio::test]
async fn a_build_of_layout_two_refuses_upgraded_tables() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    as_layout_two(&mut a).await;
    assert_eq!(reads_layout(&mut a.conn, 2).await, Ok(()));
    a.sync(&server).await.unwrap();
    assert_eq!(reads_layout(&mut a.conn, 2).await, Err((9, 2)));
}

/// A build of layout 8 would read three facts from `blobs_seen` where only one is kept now, so it
/// must not read these tables at all: it refuses them as soon as they are upgraded.
#[tokio::test]
async fn a_build_of_layout_eight_refuses_upgraded_tables() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    as_layout_eight(&mut a.conn).await;
    assert_eq!(reads_layout(&mut a.conn, 8).await, Ok(()));
    a.sync(&server).await.unwrap();
    assert_eq!(reads_layout(&mut a.conn, 8).await, Err((9, 8)));
}

fn chain(library: [u8; 16], log: &[Vec<u8>]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let domain = b"fongo-sync/v1/log-chain\0";
    let mut at: [u8; 32] = Sha256::new()
        .chain_update(domain)
        .chain_update([0])
        .chain_update(library)
        .finalize()
        .into();
    for (i, envelope) in log.iter().enumerate() {
        at = Sha256::new()
            .chain_update(domain)
            .chain_update([1])
            .chain_update(at)
            .chain_update((i as u64 + 1).to_be_bytes())
            .chain_update(Sha256::digest(envelope))
            .finalize()
            .into();
    }
    at
}

fn page_reads(server: &Server, from: usize) -> usize {
    server.with(|s| {
        s.requests[from..]
            .iter()
            .filter(|(m, t)| *m == Method::Get && t.contains("/batches"))
            .count()
    })
}

/// The first sync after an upgrade from layout 2 hashes the log read so far page by page. A
/// request failing at any page keeps the pages hashed before it, and the next sync goes on from
/// there, reading each page once more at most.
#[tokio::test]
async fn hashing_the_log_after_an_upgrade_goes_on_from_where_a_failure_stopped_it() {
    const PAGE: u64 = 4;
    const LOG: u64 = 40;
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(PAGE as u32));
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    b.run("INSERT INTO settings VALUES ('b', 'x')").await;
    b.sync(&server).await.unwrap();
    let one = server.log(id)[0].clone();
    for _ in 1..LOG {
        server.inject(id, one.clone());
    }
    while a.sync(&server).await.unwrap().more {}
    assert_eq!(a.cursor().await, LOG);
    let whole = chain(id.0, &server.log(id));
    for failing in 1..=LOG / PAGE {
        as_layout_two(&mut a).await;
        // The capabilities, then one read per page of the log.
        server.fail_at(1 + failing as usize);
        assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
        server.behave();
        let part = fingerprint(&mut a.conn, id).await.unwrap();
        assert_eq!(part.seq, (failing - 1) * PAGE, "failing at page {failing}");
        let from = server.with(|s| s.requests.len());
        a.sync(&server).await.unwrap();
        let left = (LOG - part.seq) / PAGE;
        assert_eq!(
            page_reads(&server, from),
            left as usize + 1,
            "failing at {failing}"
        );
        let done = fingerprint(&mut a.conn, id).await.unwrap();
        assert_eq!((done.seq, done.digest), (LOG, whole));
    }
}

/// Counts the calls to `caught_up`.
#[derive(Default)]
struct Counting {
    caught_up: usize,
}

impl Apply for Counting {
    async fn caught_up(
        &mut self,
        _: &mut sqlx::SqliteConnection,
        _: &fongo_sync_client::sqlite::Replica,
    ) -> Result<Option<fongo_sync_client::sqlite::Applied>, Error> {
        self.caught_up += 1;
        Ok(None)
    }
}

/// Tables of layout 2 over a log longer than one sync hashes. `a` has read all of it and has a
/// write of its own to send.
async fn upgraded_over_a_long_log(server: &Server) -> [Peer; 2] {
    server.with(|s| s.caps.max_page_batches = Some(4));
    let [mut a, mut b] = pair(server).await;
    let id = a.credentials.library_id();
    b.run("INSERT INTO settings VALUES ('b0', 'x')").await;
    b.sync(server).await.unwrap();
    let one = server.log(id)[0].clone();
    for _ in 1..5000 {
        server.inject(id, one.clone());
    }
    while a.sync(server).await.unwrap().more {}
    as_layout_two(&mut a).await;
    a.run("INSERT INTO settings VALUES ('a1', 'x')").await;
    [a, b]
}

/// Until the log is hashed to the cursor, a sync sends nothing, does not call `caught_up`, and
/// says more is to read; the sync that finishes the hash does both.
#[tokio::test]
async fn syncs_hashing_the_log_after_an_upgrade_send_and_settle_nothing() {
    let server = Server::new();
    let [mut a, _b] = upgraded_over_a_long_log(&server).await;
    let id = a.credentials.library_id();
    let mut counting = Counting::default();
    let first = sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut counting,
    )
    .await
    .unwrap();
    assert!(first.more);
    assert_eq!((first.sent, counting.caught_up), (0, 0));
    assert_eq!(server.log(id).len(), 5000);
    assert_eq!(fingerprint(&mut a.conn, id).await.unwrap().seq, 4000);
    let second = sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut counting,
    )
    .await
    .unwrap();
    assert!(!second.more);
    assert!(second.sent > 0);
    assert_eq!(counting.caught_up, 1);
    assert_eq!(fingerprint(&mut a.conn, id).await.unwrap().seq, 5001);
}

/// Rolled back before the cursor, past what the first sync after the upgrade hashes: that sync
/// finds it, sending nothing and settling nothing.
#[tokio::test]
async fn a_rollback_beyond_the_first_hash_after_an_upgrade_is_found_at_once() {
    let server = Server::new();
    let [mut a, _b] = upgraded_over_a_long_log(&server).await;
    let id = a.credentials.library_id();
    server.roll_back(id, 4500);
    let mut counting = Counting::default();
    let found = sync_with(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        now,
        &mut counting,
    )
    .await;
    assert!(
        matches!(
            found,
            Err(Error::LogFault(LogFault::Behind { cursor: 5000 }))
        ),
        "{found:?}"
    );
    assert_eq!(counting.caught_up, 0);
    assert_eq!(server.log(id).len(), 4500);
}

/// After an upgrade from layout 2, with pages of one envelope, the log grows between syncs by
/// as many envelopes as a sync could read and more. The hash reaches the cursor of the upgrade in
/// the syncs its length takes, whatever the growth, and the outbox then goes out.
#[tokio::test]
async fn hashing_after_an_upgrade_ends_however_fast_the_log_grows() {
    for grow in [100usize, 499, 500, 600, 1500] {
        let server = Server::new();
        server.with(|s| s.caps.max_page_batches = Some(1));
        let [mut a, mut b] = pair(&server).await;
        let id = a.credentials.library_id();
        b.run("INSERT INTO settings VALUES ('b0', 'x')").await;
        b.sync(&server).await.unwrap();
        let one = server.log(id)[0].clone();
        for _ in 1..1500 {
            server.inject(id, one.clone());
        }
        while a.sync(&server).await.unwrap().more {}
        as_layout_two(&mut a).await;
        a.run("INSERT INTO settings VALUES ('a1', 'x')").await;
        let mut sent_at = None;
        for syncs in 1..=4 {
            if a.sync(&server).await.unwrap().sent > 0 {
                sent_at = Some(syncs);
                break;
            }
            for _ in 0..grow {
                server.inject(id, one.clone());
            }
        }
        // 1,500 pages of one envelope: a whole sync's pages, then the rest.
        assert_eq!(sent_at, Some(2), "growing by {grow} a sync");
    }
}

/// A sync of a layout-2 build that loaded its state before another connection upgraded the
/// tables goes on with its own statements: it moves the cursor and leaves the digest of the
/// envelope at the old cursor, with that position. This build reads on from there, checking that
/// digest, and requires the log to reach the moved cursor.
#[tokio::test]
async fn an_older_build_running_through_the_upgrade_moves_the_cursor_past_the_anchor() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    for key in ["b0", "b1", "b2"] {
        b.run(&format!("INSERT INTO settings VALUES ('{key}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    a.sync(&server).await.unwrap();
    b.run("INSERT INTO settings VALUES ('b3', 'x')").await;
    b.sync(&server).await.unwrap();
    // What a layout-2 build's advance writes, having read and applied envelope 4.
    a.run("UPDATE fongo_client_state SET cursor = max(cursor, 4)")
        .await;
    a.sync(&server).await.unwrap();
    assert_eq!(fault_of(&mut a).await, None);
    let print = fingerprint(&mut a.conn, id).await.unwrap();
    assert_eq!((print.seq, print.digest), (4, chain(id.0, &server.log(id))));
    // A log that no longer reaches a cursor moved so is still found.
    a.run("UPDATE fongo_client_state SET cursor = max(cursor, 5)")
        .await;
    server.roll_back(id, 4);
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::LogFault(LogFault::Behind { cursor: 5 }))
    ));
}

async fn fault_of(peer: &mut Peer) -> Option<LogFault> {
    fongo_sync_client::log_fault(&mut peer.conn, peer.credentials.library_id())
        .await
        .unwrap()
}

/// A sync of a layout-2 build that read to 3 before the device resolved a fault writes its
/// advance after the resolution set the cursor to 0. The device must still read the log from 0,
/// where other devices have since refilled positions with envelopes it never applied.
#[tokio::test]
async fn an_older_build_raising_the_cursor_after_a_resolution_loses_nothing() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    let mut c = Peer::new(
        join_library(&server, &a.credentials.recovery_code(), now)
            .await
            .unwrap(),
    )
    .await;
    for key in ["b1", "b2", "b3"] {
        b.run(&format!("INSERT INTO settings VALUES ('{key}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    a.sync(&server).await.unwrap();
    assert_eq!(a.cursor().await, 3);
    server.roll_back(id, 1);
    c.sync(&server).await.unwrap();
    for key in ["c1", "c2"] {
        c.run(&format!("INSERT INTO settings VALUES ('{key}', 'x')"))
            .await;
        c.sync(&server).await.unwrap();
    }
    assert!(matches!(a.sync(&server).await, Err(Error::LogFault(_))));
    fongo_sync_client::resend_all(&mut a.conn, &a.replica, id)
        .await
        .unwrap();
    a.run("UPDATE fongo_client_state SET cursor = max(cursor, 3)")
        .await;
    for _ in 0..10 {
        for p in [&mut a, &mut b, &mut c] {
            match p.sync(&server).await {
                Ok(_) => {}
                Err(Error::LogFault(_)) => {
                    fongo_sync_client::resend_all(&mut p.conn, &p.replica, id)
                        .await
                        .unwrap();
                }
                Err(e) => panic!("{e:?}"),
            }
        }
    }
    let mut d = Peer::new(
        join_library(&server, &a.credentials.recovery_code(), now)
            .await
            .unwrap(),
    )
    .await;
    while d.sync(&server).await.unwrap().more {}
    let want = d.settings().await;
    assert_eq!(want.len(), 5, "{want:?}");
    for p in [&mut a, &mut b, &mut c] {
        assert_eq!(fault_of(p).await, None);
        assert_eq!(p.settings().await, want);
    }
}

async fn sending(peer: &mut Peer, server: &Server, key: &str) {
    peer.run(&format!(
        "INSERT OR REPLACE INTO settings VALUES ('{key}', 'x')"
    ))
    .await;
    peer.sync(server).await.unwrap();
}

/// Syncs until a sync reads the whole log, at most `n` times; whether one did.
async fn caught_up(peer: &mut Peer, server: &Server, n: usize) -> bool {
    for _ in 0..n {
        if !peer.sync(server).await.unwrap().more {
            return true;
        }
    }
    false
}

/// Pages of one envelope, and an older build moves the cursor across more of the log than one
/// sync reads: the syncs after it read on from where the last one got, and cross it.
#[tokio::test]
async fn a_gap_an_older_build_left_longer_than_one_sync_reads_is_crossed() {
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(1));
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    sending(&mut b, &server, "b0").await;
    a.sync(&server).await.unwrap();
    let one = server.log(id)[0].clone();
    for _ in 0..1500 {
        server.inject(id, one.clone());
    }
    sending(&mut b, &server, "b9").await;
    let len = server.log(id).len();
    a.run(&format!(
        "UPDATE fongo_client_state SET cursor = max(cursor, {len})"
    ))
    .await;
    assert!(caught_up(&mut a, &server, 4).await);
    assert_eq!(fault_of(&mut a).await, None);
    let print = fingerprint(&mut a.conn, id).await.unwrap();
    assert_eq!(
        (print.seq, print.digest),
        (len as u64, chain(id.0, &server.log(id)))
    );
}

/// After a resolution, the log refilled by another device ends exactly where an older build had
/// read, more than one sync reads past where the resolution put the cursor; the device's first
/// append lands right after that. The device must still read and apply all of the refill.
async fn append_right_after_a_raised_cursor(connections: usize) {
    let dir = support::scratch(&format!("append-after-raised-{connections}"));
    let path = dir.join("x.db");
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(1));
    let made = create_library(&server, now).await.unwrap();
    let code = made.recovery_code();
    let join = || join_library(&server, &code, now);
    let mut b = Peer::new(join().await.unwrap()).await;
    let mut c = Peer::new(join().await.unwrap()).await;
    let mut a = Peer::new_at(&path, made.clone()).await;
    a.run("PRAGMA journal_mode = WAL").await;
    a.run("PRAGMA busy_timeout = 10000").await;
    let id = made.library_id();
    sending(&mut b, &server, "b1").await;
    let one = server.log(id)[0].clone();
    for _ in 0..1200 {
        server.inject(id, one.clone());
    }
    assert!(caught_up(&mut a, &server, 4).await);
    let stored = a.cursor().await;
    server.roll_back(id, 1);
    c.sync(&server).await.unwrap();
    sending(&mut c, &server, "c1").await;
    let theirs = server.log(id)[1].clone();
    while (server.log(id).len() as u64) < stored - 1 {
        server.inject(id, theirs.clone());
    }
    sending(&mut c, &server, "c-last").await;
    assert_eq!(server.log(id).len() as u64, stored);
    assert!(matches!(a.sync(&server).await, Err(Error::LogFault(_))));
    fongo_sync_client::resend_all(&mut a.conn, &a.replica, id)
        .await
        .unwrap();
    a.run(&format!(
        "UPDATE fongo_client_state SET cursor = max(cursor, {stored})"
    ))
    .await;
    if connections == 1 {
        for _ in 0..6 {
            a.sync(&server).await.unwrap();
        }
    } else {
        let mut other = Peer::open(&path, made.clone()).await;
        other.run("PRAGMA busy_timeout = 10000").await;
        for _ in 0..4 {
            let (x, y) = tokio::join!(a.sync(&server), other.sync(&server));
            x.unwrap();
            y.unwrap();
        }
        for _ in 0..2 {
            a.sync(&server).await.unwrap();
        }
    }
    assert_eq!(fault_of(&mut a).await, None);
    let mut d = Peer::new(join().await.unwrap()).await;
    assert!(caught_up(&mut d, &server, 4).await);
    assert_eq!(a.settings().await, d.settings().await);
    assert!(a.settings().await.contains(&"c-last=x".to_string()));
}

#[tokio::test]
async fn an_append_right_after_a_raised_cursor_does_not_skip_what_lies_before() {
    append_right_after_a_raised_cursor(1).await;
}

#[tokio::test]
async fn two_connections_appending_right_after_a_raised_cursor_skip_nothing() {
    append_right_after_a_raised_cursor(2).await;
}

/// Crossing a gap longer than one sync reads, the second sync is dropped part-way and the third
/// fails part-way: what the first read is kept, nothing goes back, and the syncs after them go on
/// from there.
#[tokio::test]
async fn crossing_a_long_gap_goes_on_after_a_crash() {
    let dir = support::scratch("long-gap-crash");
    let path = dir.join("x.db");
    let server = Server::new();
    server.with(|s| s.caps.max_page_batches = Some(1));
    let made = create_library(&server, now).await.unwrap();
    let mut b = Peer::new(
        join_library(&server, &made.recovery_code(), now)
            .await
            .unwrap(),
    )
    .await;
    let mut a = Peer::new_at(&path, made.clone()).await;
    let id = made.library_id();
    sending(&mut b, &server, "b0").await;
    a.sync(&server).await.unwrap();
    let one = server.log(id)[0].clone();
    for _ in 0..1500 {
        server.inject(id, one.clone());
    }
    sending(&mut b, &server, "b9").await;
    let len = server.log(id).len() as u64;
    a.run(&format!(
        "UPDATE fongo_client_state SET cursor = max(cursor, {len})"
    ))
    .await;
    let position = async |a: &mut Peer| fingerprint(&mut a.conn, id).await.unwrap().seq;
    assert!(a.sync(&server).await.unwrap().more);
    let first = position(&mut a).await;
    assert!(first > 900 && first < len, "the first sync kept {first}");
    // Dropped while its 300th request hangs.
    server.hang_at(300, false);
    {
        let syncing = a.sync(&server);
        tokio::select! {
            _ = syncing => panic!("the sync did not hang"),
            () = server.hung() => {}
        }
    }
    server.behave();
    sqlx::Connection::close(a.conn).await.unwrap();
    let mut a = Peer::open(&path, made.clone()).await;
    assert_eq!(position(&mut a).await, first);
    server.fail_at(200);
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    assert!(position(&mut a).await >= first);
    assert!(caught_up(&mut a, &server, 3).await);
    assert_eq!(fault_of(&mut a).await, None);
    let print = fingerprint(&mut a.conn, id).await.unwrap();
    assert_eq!(
        (print.seq, print.digest),
        (len, chain(id.0, &server.log(id)))
    );
}

/// Inside a gap an older build left, the cursor reported is where this build has read to, so a
/// notification of the log's head says a sync is worth running until the gap is crossed.
#[tokio::test]
async fn the_cursor_reported_inside_a_gap_is_where_this_build_has_read() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    for key in ["b0", "b1"] {
        sending(&mut b, &server, key).await;
    }
    a.sync(&server).await.unwrap();
    for key in ["b2", "b3"] {
        sending(&mut b, &server, key).await;
    }
    a.run("UPDATE fongo_client_state SET cursor = max(cursor, 4)")
        .await;
    let head = fongo_sync_client::protocol::api::Notification { seq: 4 };
    assert_eq!(a.cursor().await, 2);
    assert!(fongo_sync_client::worth_syncing(&head, a.cursor().await));
    a.sync(&server).await.unwrap();
    assert_eq!(a.cursor().await, 4);
    assert!(!fongo_sync_client::worth_syncing(&head, a.cursor().await));
    assert_eq!(fingerprint(&mut a.conn, id).await.unwrap().seq, 4);
}

/// The tables as a build of layout 3 makes them, and its record of their layout.
const LAYOUT_THREE: [&str; 5] = [
    "CREATE TABLE IF NOT EXISTS fongo_client_meta (layout INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS fongo_client_state (
    library BLOB PRIMARY KEY,
    cursor INTEGER NOT NULL DEFAULT 0,
    sending_through INTEGER,
    sending_envelope BLOB,
    sending_after INTEGER,
    stopped_seq INTEGER,
    stopped_digest BLOB,
    passing_seq INTEGER,
    passing_digest BLOB,
    anchor BLOB,
    anchor_seq INTEGER,
    chain_seq INTEGER NOT NULL DEFAULT 0,
    chain BLOB,
    fault_kind INTEGER,
    fault_seq INTEGER,
    fault_other INTEGER,
    resets INTEGER NOT NULL DEFAULT 0,
    tracked_from INTEGER NOT NULL DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS fongo_client_appended (
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    through INTEGER NOT NULL,
    digest BLOB,
    PRIMARY KEY (library, seq))",
    "CREATE TABLE IF NOT EXISTS fongo_client_passed (
    library BLOB NOT NULL,
    seq INTEGER NOT NULL,
    digest BLOB,
    PRIMARY KEY (library, seq))",
    "INSERT INTO fongo_client_meta (layout) VALUES (3)",
];

/// The columns of `fongo_client_state` that layout 3 has.
const STATE_THREE: &str = "library, cursor, sending_through, sending_envelope, sending_after, \
                           stopped_seq, stopped_digest, passing_seq, passing_digest, anchor, \
                           anchor_seq, chain_seq, chain, fault_kind, fault_seq, fault_other, \
                           resets, tracked_from";

/// Rewrites the client's rows into tables made by layout 3's own statements, as a build of that
/// layout would have written them.
async fn written_by_layout_three(peer: &mut Peer) {
    for sql in [
        "CREATE TEMP TABLE old_state AS SELECT * FROM fongo_client_state".to_string(),
        "CREATE TEMP TABLE old_appended AS SELECT * FROM fongo_client_appended".to_string(),
        "CREATE TEMP TABLE old_passed AS SELECT * FROM fongo_client_passed".to_string(),
    ]
    .into_iter()
    .chain(
        [
            "meta",
            "state",
            "appended",
            "passed",
            "unclaimed",
            "retiring",
            "uploads",
            "downloads",
            "conflicts",
            "refused",
        ]
        .map(|t| format!("DROP TABLE fongo_client_{t}")),
    )
    .chain(LAYOUT_THREE.map(String::from))
    .chain([
        format!("INSERT INTO fongo_client_state SELECT {STATE_THREE} FROM temp.old_state"),
        "INSERT INTO fongo_client_appended SELECT library, seq, through, digest
         FROM temp.old_appended"
            .to_string(),
        "INSERT INTO fongo_client_passed SELECT library, seq, digest FROM temp.old_passed"
            .to_string(),
        "DROP TABLE temp.old_state".to_string(),
        "DROP TABLE temp.old_appended".to_string(),
        "DROP TABLE temp.old_passed".to_string(),
    ]) {
        peer.run(&sql).await;
    }
}

/// Every row of the tables layout 3 has, as text.
async fn rows_of_layout_three(peer: &mut Peer) -> Vec<String> {
    let mut out = peer
        .lines(&format!(
            "SELECT quote({}) FROM fongo_client_state",
            STATE_THREE.replace(", ", ") || ' ' || quote(")
        ))
        .await;
    out.extend(
        peer.lines(
            "SELECT 'appended ' || seq || ' ' || through || ' ' || quote(digest)
               FROM fongo_client_appended ORDER BY seq",
        )
        .await,
    );
    out.extend(
        peer.lines(
            "SELECT 'passed ' || seq || ' ' || quote(digest) FROM fongo_client_passed ORDER BY seq",
        )
        .await,
    );
    out
}

/// A later version's envelope, signed by `device`.
fn newer_envelope(peer: &Peer, device: &fongo_sync_client::protocol::SigningKey) -> Vec<u8> {
    support::seal_as(
        fongo_sync_client::protocol::ENVELOPE_FORMAT + 1,
        &fongo_sync_client::protocol::encode_batch(&[]),
        peer.credentials.library(),
        0,
        device,
        [9; 24],
    )
}

#[tokio::test]
async fn tables_written_by_layout_three_keep_every_row_through_the_upgrade() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    let id = a.credentials.library_id();
    for key in ["b1", "b2"] {
        b.run(&format!("INSERT INTO settings VALUES ('{key}', 'x')"))
            .await;
        b.sync(&server).await.unwrap();
    }
    // An append read past leaves a passed position; one landing past a stopped pull, a landing.
    a.run("INSERT INTO settings VALUES ('a1', 'x')").await;
    a.sync(&server).await.unwrap();
    server.inject(id, newer_envelope(&b, b.credentials.device()));
    a.run("INSERT INTO settings VALUES ('a2', 'x')").await;
    let stop = a.sync(&server).await.unwrap().newer.unwrap();
    // An append whose answer is lost leaves its envelope recorded.
    a.run("INSERT INTO settings VALUES ('a3', 'x')").await;
    let mut once = true;
    server.lose_if(move |r| r.method == Method::Post && std::mem::take(&mut once));
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    fongo_sync_client::step_past(&mut a.conn, id, stop.seq, stop.digest)
        .await
        .unwrap();

    written_by_layout_three(&mut a).await;
    let before = rows_of_layout_three(&mut a).await;
    for line in ["appended ", "passed "] {
        assert!(before.iter().any(|r| r.starts_with(line)), "{before:#?}");
    }
    for column in [
        "sending_envelope",
        "stopped_seq",
        "passing_seq",
        "anchor",
        "chain",
    ] {
        let set: Vec<String> = a
            .lines(&format!(
                "SELECT CAST({column} IS NOT NULL AS TEXT) FROM fongo_client_state"
            ))
            .await;
        assert_eq!(set, ["1"], "{column} is filled");
    }

    // A failure part-way through the upgrade leaves layout 3 as it was.
    a.run(
        "CREATE TEMP TRIGGER crash BEFORE UPDATE ON fongo_client_state
         BEGIN SELECT RAISE(ABORT, 'crash'); END",
    )
    .await;
    assert!(matches!(a.sync(&server).await, Err(Error::Database(_))));
    a.run("DROP TRIGGER temp.crash").await;
    assert_eq!(layout_of(&mut a).await, ["3"]);
    assert_eq!(rows_of_layout_three(&mut a).await, before);

    // Upgraded without a sync, every row is kept, and the device counts as having skipped.
    let mut dropped = fongo_sync_client::sqlite::FileChanges::default();
    dropped
        .dropped
        .push(fongo_sync_client::protocol::ContentHash([1; 32]));
    fongo_sync_client::note_files(&mut a.conn, id, &dropped, now())
        .await
        .unwrap();
    assert_eq!(layout_of(&mut a).await, ["9"]);
    assert_eq!(rows_of_layout_three(&mut a).await, before);
    assert_eq!(skipped_of(&mut a).await, ["0"]);
    assert_eq!(
        a.lines("SELECT CAST(count(*) AS TEXT) FROM fongo_client_retiring")
            .await,
        ["0"]
    );

    // A sync goes on: it steps past the envelope, finds its recorded envelope in the log and
    // sends nothing twice.
    let length = server.log(id).len();
    a.sync(&server).await.unwrap();
    assert_eq!(server.log(id).len(), length);
    assert_eq!(a.cursor().await, length as u64);
    let stop = b.sync(&server).await.unwrap().newer.unwrap();
    fongo_sync_client::step_past(&mut b.conn, id, stop.seq, stop.digest)
        .await
        .unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(skipped_of(&mut a).await, ["0"]);
    assert_converged(&mut [a, b]).await;
}

#[tokio::test]
async fn a_fault_stored_by_layout_three_is_kept_through_the_upgrade() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.run("INSERT INTO settings VALUES ('a1', 'x')").await;
    a.sync(&server).await.unwrap();
    written_by_layout_three(&mut a).await;
    a.run("UPDATE fongo_client_state SET fault_kind = 2, fault_seq = 1")
        .await;
    assert!(matches!(
        a.sync(&server).await,
        Err(Error::LogFault(LogFault::Rewritten { seq: 1 }))
    ));
    assert_eq!(layout_of(&mut a).await, ["9"]);
    assert_eq!(skipped_of(&mut a).await, ["0"]);
}

/// The columns of each of the client's tables, in order, as `table: column type, ...`.
async fn columns_of(peer: &mut Peer, tables: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    for table in tables {
        let columns = peer
            .lines(&format!(
                "SELECT name || ' ' || type || CASE WHEN \"notnull\" THEN ' NOT NULL' ELSE '' END
                        || coalesce(' DEFAULT ' || dflt_value, '') || CASE WHEN pk > 0
                        THEN ' PK' || pk ELSE '' END
                   FROM pragma_table_info('fongo_client_{table}') ORDER BY cid"
            ))
            .await;
        out.push(format!("{table}: {}", columns.join(", ")));
    }
    out
}

/// Tables of layout 4 are upgraded in place to layout 9: the state gains `rescan`, set, and
/// `fetch_digest`, and the file queues, the contents the state refers to, the conflicts and
/// the refusals no sync has returned, the record of the libraries moved from and the keys of the
/// library's devices are made, as pinned here. A fresh install starts with nothing to walk.
#[tokio::test]
async fn tables_of_layout_four_are_upgraded_in_place_and_walk_the_references() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.lines("SELECT CAST(rescan AS TEXT) FROM fongo_client_state")
            .await,
        ["0"]
    );
    let pinned = [
        "uploads: library BLOB NOT NULL PK1, hash BLOB NOT NULL PK2, size INTEGER NOT NULL PK3, \
         queued_at INTEGER NOT NULL, retry_at INTEGER NOT NULL DEFAULT 0, \
         tries INTEGER NOT NULL DEFAULT 0, refusal INTEGER, added INTEGER NOT NULL DEFAULT 0, \
         lease_owner BLOB, lease_until INTEGER NOT NULL DEFAULT 0, heal INTEGER NOT NULL DEFAULT 0",
        "downloads: library BLOB NOT NULL PK1, hash BLOB NOT NULL PK2, \
         size INTEGER NOT NULL PK3, queued_at INTEGER NOT NULL, \
         retry_at INTEGER NOT NULL DEFAULT 0, tries INTEGER NOT NULL DEFAULT 0, refusal INTEGER, \
         added INTEGER NOT NULL DEFAULT 0, chunks_done INTEGER NOT NULL DEFAULT 0, \
         requested INTEGER NOT NULL DEFAULT 0, lease_owner BLOB, \
         lease_until INTEGER NOT NULL DEFAULT 0, partial BLOB, \
         accepting INTEGER NOT NULL DEFAULT 0",
        "conflicts: id INTEGER PK1, library BLOB NOT NULL, batch INTEGER NOT NULL, \
         collection TEXT NOT NULL, gid BLOB NOT NULL, key TEXT, field TEXT NOT NULL, base BLOB, \
         local BLOB NOT NULL, remote BLOB NOT NULL, remote_won INTEGER NOT NULL",
        "refused: id INTEGER PK1, library BLOB NOT NULL, seq INTEGER NOT NULL, device BLOB, \
         reason INTEGER NOT NULL, more INTEGER NOT NULL DEFAULT 0",
        "named: library BLOB NOT NULL PK1, hash BLOB NOT NULL PK2, size INTEGER NOT NULL PK3, \
         checked_at INTEGER NOT NULL DEFAULT 0",
        "moved: library BLOB NOT NULL PK1, moved_to BLOB NOT NULL",
        "listed: library BLOB NOT NULL PK1, device BLOB NOT NULL PK2, key BLOB NOT NULL PK3, \
         removed INTEGER NOT NULL DEFAULT 0, told INTEGER NOT NULL DEFAULT 1",
    ];
    let tables = [
        "uploads",
        "downloads",
        "conflicts",
        "refused",
        "named",
        "moved",
        "listed",
    ];
    assert_eq!(columns_of(&mut a, &tables).await, pinned);
    let state = columns_of(&mut a, &["state"]).await;
    assert!(
        state[0].ends_with(
            "blobs_seen INTEGER, rescan INTEGER NOT NULL DEFAULT 0, fetch_digest BLOB, \
                 none_named INTEGER NOT NULL DEFAULT 0, unreported_since INTEGER, \
                 exact_at INTEGER, devices_rev INTEGER"
        ),
        "{state:?}"
    );
    as_layout_four(&mut a).await;
    assert_eq!(layout_of(&mut a).await, ["4"]);
    a.sync(&server).await.unwrap();
    assert_eq!(layout_of(&mut a).await, ["9"]);
    assert_eq!(columns_of(&mut a, &tables).await, pinned);
    assert_eq!(
        a.lines("SELECT CAST(rescan AS TEXT) FROM fongo_client_state")
            .await,
        ["1"]
    );
    let indexes = a
        .lines(
            "SELECT name FROM sqlite_master WHERE type = 'index'
               AND name LIKE 'fongo_client_%' ORDER BY name",
        )
        .await;
    assert_eq!(
        indexes,
        [
            "fongo_client_downloads_due",
            "fongo_client_downloads_partials",
            "fongo_client_named_due",
            "fongo_client_uploads_due"
        ]
    );
}

/// Tables of any earlier layout end with the columns, defaults and keys, in order, that a fresh
/// install makes.
#[tokio::test]
async fn tables_of_every_earlier_layout_are_upgraded_to_those_of_a_fresh_install() {
    let server = Server::new();
    let [mut a, mut b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    let tables = [
        "meta",
        "state",
        "appended",
        "passed",
        "unclaimed",
        "retiring",
        "uploads",
        "downloads",
        "conflicts",
        "refused",
        "named",
        "moved",
        "listed",
    ];
    let fresh = columns_of(&mut a, &tables).await;
    for layout in 1..=8 {
        match layout {
            1 => {
                as_layout_four(&mut a).await;
                as_layout_one(&mut a).await;
            }
            2 => as_layout_two(&mut a).await,
            3 => as_layout_three(&mut a).await,
            4 => as_layout_four(&mut a).await,
            _ => as_layout_eight(&mut a.conn).await,
        }
        if layout == 5 {
            a.run("DROP INDEX fongo_client_downloads_partials").await;
            for column in ["partial", "accepting"] {
                a.run(&format!(
                    "ALTER TABLE fongo_client_downloads DROP COLUMN {column}"
                ))
                .await;
            }
        }
        if (5..=6).contains(&layout) {
            a.run("ALTER TABLE fongo_client_uploads DROP COLUMN heal")
                .await;
            a.run("DROP TABLE fongo_client_named").await;
            a.run("DROP TABLE fongo_client_moved").await;
        }
        if (5..=7).contains(&layout) {
            a.run("DROP TABLE fongo_client_refused").await;
            a.run(&format!("UPDATE fongo_client_meta SET layout = {layout}"))
                .await;
        }
        assert_ne!(columns_of(&mut a, &tables).await, fresh, "layout {layout}");
        a.sync(&server).await.unwrap();
        assert_eq!(layout_of(&mut a).await, ["9"], "layout {layout}");
        assert_eq!(columns_of(&mut a, &tables).await, fresh, "layout {layout}");
    }
    // The keys kept on meeting another device's envelope have nothing to report.
    b.run("INSERT INTO settings VALUES ('b1', 'x')").await;
    b.sync(&server).await.unwrap();
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.lines("SELECT DISTINCT removed || ' ' || told FROM fongo_client_listed")
            .await,
        ["0 1"]
    );
}

/// Tables of layout 6 are upgraded in place to layout 9: the uploads gain `heal`, the contents the
/// state refers to and the record of the libraries the database moved from are made, and the state
/// is marked to walk its references into the contents alone, as layout 6 queued every file
/// already; a full walk still pending stays one. Nothing else of the state changes.
#[tokio::test]
async fn tables_of_layout_six_are_upgraded_in_place_and_walk_only_into_the_contents() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    let pinned = columns_of(&mut a, &["uploads", "named", "moved"]).await;
    assert_eq!(
        pinned[2],
        "moved: library BLOB NOT NULL PK1, moved_to BLOB NOT NULL"
    );
    for pending in ["0", "1"] {
        as_layout_eight(&mut a.conn).await;
        for sql in [
            "DROP TABLE fongo_client_named",
            "DROP TABLE fongo_client_moved",
            "DROP TABLE fongo_client_refused",
            "ALTER TABLE fongo_client_uploads DROP COLUMN heal",
            "UPDATE fongo_client_meta SET layout = 6",
        ] {
            a.run(sql).await;
        }
        a.run(&format!("UPDATE fongo_client_state SET rescan = {pending}"))
            .await;
        let state = a
            .lines("SELECT quote(cursor) || ' ' || quote(skipped) FROM fongo_client_state")
            .await;
        a.sync(&server).await.unwrap();
        assert_eq!(layout_of(&mut a).await, ["9"]);
        assert_eq!(
            columns_of(&mut a, &["uploads", "named", "moved"]).await,
            pinned
        );
        assert_eq!(
            a.lines("SELECT quote(cursor) || ' ' || quote(skipped) FROM fongo_client_state")
                .await,
            state
        );
        let walk = if pending == "0" { "2" } else { "1" };
        assert_eq!(
            a.lines("SELECT CAST(rescan AS TEXT) FROM fongo_client_state")
                .await,
            [walk]
        );
    }
}

/// Tables of layout 7 are upgraded in place to layout 9, which adds the refusals no sync has
/// returned: every row stays, and the state is not marked to walk its references again. A failure
/// part-way leaves layout 7 as it was. A build of layout 7 that skipped an envelope and then
/// failed to send left no record of it, so the upgraded device reports none.
#[tokio::test]
async fn tables_of_layout_seven_are_upgraded_in_place_and_then_keep_refusals() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    let id = a.credentials.library_id();
    let pinned = "refused: id INTEGER PK1, library BLOB NOT NULL, seq INTEGER NOT NULL, \
                  device BLOB, reason INTEGER NOT NULL, more INTEGER NOT NULL DEFAULT 0";
    server.inject(id, vec![0; 40]);
    a.run("INSERT INTO settings VALUES ('mine', 'x')").await;
    server.fail_if(|r| r.method == Method::Post);
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    as_layout_eight(&mut a.conn).await;
    a.run("DROP TABLE fongo_client_refused").await;
    a.run("UPDATE fongo_client_meta SET layout = 7").await;
    let rows = "SELECT cursor || ' ' || quote(sending_envelope) || ' ' || skipped || ' ' || rescan
                  || ' ' || quote(chain) FROM fongo_client_state";
    let before = a.lines(rows).await;

    a.run(
        "CREATE TEMP TRIGGER crash BEFORE INSERT ON fongo_client_meta
         BEGIN SELECT RAISE(ABORT, 'crash'); END",
    )
    .await;
    assert!(matches!(a.sync(&server).await, Err(Error::Database(_))));
    a.run("DROP TRIGGER temp.crash").await;
    assert_eq!(layout_of(&mut a).await, ["7"]);
    assert_eq!(columns_of(&mut a, &["refused"]).await, ["refused: "]);
    assert_eq!(a.lines(rows).await, before);

    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    assert_eq!(layout_of(&mut a).await, ["9"]);
    assert_eq!(columns_of(&mut a, &["refused"]).await, [pinned]);
    assert_eq!(a.lines(rows).await, before);
    server.inject(id, vec![0; 41]);
    assert!(matches!(a.sync(&server).await, Err(Error::Transport(_))));
    server.behave();
    let report = a.sync(&server).await.unwrap();
    let seqs: Vec<u64> = report.refused.iter().map(|r| r.seq).collect();
    assert_eq!(seqs, [2], "{report:#?}");
}

/// What a build of layout 8 read from `blobs_seen`: whether the server was seen offering files,
/// whether no file was ever named, and the day it first left a settled report out since its last.
/// Its statements were `coalesce(blobs_seen >= 2, 0)` and `coalesce(blobs_seen >> 2, 0)`, a day of
/// 0 or less counting as none, and for the first, the lowest bit of a value of 2 or more, unset
/// being never seen, and any other value itself.
fn read_by_layout_eight(blobs_seen: Option<i64>) -> (Option<i64>, bool, Option<i64>) {
    let none_named = blobs_seen.is_some_and(|b| b >= 2);
    let offered = match blobs_seen {
        Some(b) if b >= 2 => (b & 1 == 1).then_some(1),
        b => b,
    };
    let day = blobs_seen.map(|b| b >> 2).filter(|day| *day > 0);
    (offered, none_named, day)
}

/// Every value a build of layout 8 could have left in `blobs_seen` says after the upgrade what
/// that build read from it, and a file named afterwards ends what it said for good, as it did
/// there. A value of 0, 1 or NULL, which builds that kept no record of whether a file was named
/// left too, goes on saying that the device cannot tell.
#[tokio::test]
async fn what_layout_eight_packed_reads_the_same_after_the_upgrade() {
    let server = Server::new();
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    let id = a.credentials.library_id();
    let mut random = 0x9e37_79b9_7f4a_7c15_u64;
    let arbitrary = (0..200).map(|n| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        Some(i64::try_from(random >> (1 + n % 60)).unwrap())
    });
    let known = [0, 1, 2, 3, 4, 5, 6, 7, 83262, 83263, i64::MAX].map(Some);
    let mut columns = Vec::new();
    for packed in [None].into_iter().chain(known).chain(arbitrary) {
        as_layout_eight(&mut a.conn).await;
        sqlx::query("UPDATE fongo_client_state SET blobs_seen = ?")
            .bind(packed)
            .execute(&mut a.conn)
            .await
            .unwrap();
        // Asking for a file nothing names upgrades the tables and does nothing else.
        let (nothing, store) = (FileRef::of(b"named by nothing"), MemStore::new());
        fetch(
            &mut a.conn,
            &a.replica,
            &server,
            &a.credentials,
            &store,
            now,
            nothing,
        )
        .await
        .unwrap();
        assert_eq!(layout_of(&mut a).await, ["9"]);
        let facts: (Option<i64>, bool, Option<i64>) = sqlx::query_as(
            "SELECT blobs_seen, none_named, unreported_since FROM fongo_client_state",
        )
        .fetch_one(&mut a.conn)
        .await
        .unwrap();
        assert_eq!(facts, read_by_layout_eight(packed), "{packed:?}");
        columns.push(facts);
        if packed.is_some_and(|b| b % 3 == 0) {
            let file = FileRef::of(b"a cover");
            let mut changes = fongo_sync_client::sqlite::FileChanges::default();
            changes.added.push(file);
            fongo_sync_client::note_files(&mut a.conn, id, &changes, now())
                .await
                .unwrap();
            let named = a
                .lines(
                    "SELECT quote(blobs_seen) || none_named || quote(unreported_since)
                       FROM fongo_client_state",
                )
                .await;
            let offered = facts.0.map_or("NULL".into(), |o| o.to_string());
            assert_eq!(named, [format!("{offered}0NULL")], "{packed:?}");
        }
    }
    assert!(columns.iter().any(|(_, none, day)| *none && day.is_none()));
}

/// Temporary tables named as every table of the kernel and its client, made like them but empty,
/// hide none of theirs: syncs read and write the main database's, and leave the temporary ones
/// as they were.
#[tokio::test]
async fn temporary_tables_named_as_the_kernels_hide_nothing_from_it() {
    let server = Server::new();
    let mut peers = pair(&server).await;
    let mut shadows = Vec::new();
    for peer in &mut peers {
        peer.sync(&server).await.unwrap();
        shadows = peer
            .lines(
                "SELECT name FROM main.sqlite_master WHERE type = 'table'
                  AND name GLOB 'fongo_*' ORDER BY name",
            )
            .await;
        assert!(
            shadows.iter().any(|n| n == "fongo_meta") && shadows.iter().any(|n| n == "fongo_dirty"),
            "{shadows:?}"
        );
        // A scratch table can also hide SQLite's JSON table function.
        peer.run("CREATE TABLE json_each (value TEXT)").await;
        peer.run("CREATE TEMP TABLE json_each (value TEXT)").await;
        for name in &shadows {
            peer.run(&format!(
                "CREATE TEMP TABLE {name} AS SELECT * FROM main.{name} WHERE 0"
            ))
            .await;
        }
    }
    peers[0]
        .run("INSERT INTO books (title, year) VALUES ('Middlemarch', 1871)")
        .await;
    peers[0]
        .run("INSERT INTO settings (key, value) VALUES ('theme', 'dark')")
        .await;
    peers[0].sync(&server).await.unwrap();
    peers[1].sync(&server).await.unwrap();
    peers[1].run("UPDATE books SET year = 1872").await;
    peers[1].sync(&server).await.unwrap();
    peers[0].sync(&server).await.unwrap();
    for peer in &mut peers {
        assert_eq!(
            peer.lines("SELECT title || ' ' || year FROM books").await,
            ["Middlemarch 1872"]
        );
        assert_eq!(
            peer.lines("SELECT key || '=' || value FROM settings").await,
            ["theme=dark"]
        );
        for name in &shadows {
            assert_eq!(
                peer.lines(&format!("SELECT CAST(count(*) AS TEXT) FROM temp.{name}"))
                    .await,
                ["0"],
                "{name}"
            );
        }
    }
}
