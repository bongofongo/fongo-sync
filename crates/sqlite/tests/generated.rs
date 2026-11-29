//! The SQLite adapter over schemas and registries drawn per case, rather than one written by hand.
//! Each case draws a structured spec of tables and collections, which proptest shrinks feature by
//! feature, and renders it as SQL DDL, as a kernel `Registry` and, through
//! `Registry::model_schema`, as the model's schema.
//!
//! - What `Registry::new`, `Schema::check` and `install` refuse is predicted from the spec alone,
//!   and the prediction must be exact; a spec broken in one way must be refused with
//!   `Error::Registry` and leave none of the kernel's tables behind.
//! - One replica runs writes derived from the spec, some before it installs, and collects whole
//!   or in steps; after every collect its registers, groups and rows are the model's, and at the
//!   end it shows exactly the model's view. Every write a constraint refuses is counted by code,
//!   any other error fails the case, and after the last case each kind of write the specs
//!   allowed must have been done often enough.
//! - Two replicas, each on a wall clock of its own (steady, frozen so that many writes share a
//!   millisecond, stepping back, jumping ahead and back, running past the last millisecond a
//!   clock holds) and skewed from the other, write, collect and apply in any order, agree with
//!   the model after every step, and show exactly its view once they have exchanged everything.
//! - In both, once everything is exchanged, every replica's rows must be what the applications
//!   did, by a ledger of their acts that does not consult what was sent (`drawn::ledger`).
//!
//! What these tests do not cover:
//! - conflict reports: `Applied::conflicts` is counted as a path reached, never compared with
//!   what should have been reported;
//! - per-window write rules beyond what reaches the final rows (every new row accounted one to
//!   one, every send attributed to the entity at capture, tombstones and adoptions checked against
//!   their causes, pins predicted), and a mode that runs the ledger without the model checks;
//! - schemas and kernel paths never drawn: unique constraints outside an identity settled by an
//!   application's resolver across replicas, registry upgrades, suspend and resume with pins,
//!   uninstall and reinstall, database copies, backups and restores, databases sharing a node,
//!   WAL journals, more than two replicas, and a replica writing after taking in what a replica
//!   wrote in the last millisecond a clock holds;
//! - the order of two writes that meet in one entity when the ledger's own readings of the clock
//!   put them in one millisecond or across a step back of the clock
//!   (`ledger::ORDER_THE_CLOCK_DOES_NOT_SHOW`);
//! - the order of an act the ledger carries over to a later step, because its row waited, against
//!   the acts of that step: the row is dated when it is collected, and judging it needs the
//!   kernel to say which rows a step left waiting and for what;
//! - what three limits of the harness, not of the kernel, keep out: negative identity values
//!   (`support::bookkeeping` takes them for kernel stand-ins), and one replica's collect merging
//!   rows by an identity no index enforces where the collection has a set written together or
//!   other rows name it (`support::writes` misjudges both sends). The same merges are drawn with
//!   that check off and the ledger on: in the focused shape, and wherever an identity is on a
//!   greatest-value field, whose merges an index does not prevent;
//! - three kernel paths no case reaches: a merge rewriting a row that names a row it removes when
//!   nothing else brought the naming row into the merge, which needs rows naming others with
//!   foreign keys off; an edit of a row held back to the value its group already shows, which
//!   needs a unique constraint outside an identity with two replicas; and two edits of one field
//!   sent to one entity by one collect, which needs a leftover row of a merge still standing
//!   beside the row its group keeps.
//!
//! Every case is a function of one seed. `GEN_SEED` sets it (the default is fixed, so the normal
//! check repeats itself), `GEN_CASES` the number of cases of each test that touches a database,
//! and `GEN_SHRINK` how many times a failing case is shrunk (512 by default). The floors on how
//! often each kind of write and each kernel path is reached hold at the default seed only: they
//! are counts over few cases, and another seed's stream may reach a path in fewer, so another
//! seed fails only on what the replicas and the ledger check.

mod drawn;
mod support;

use std::sync::Mutex;

use drawn::clock::{self, Behaviour, Clocks, Setup};
use drawn::ledger;
use drawn::ops::{self, Op, Write};
use drawn::render;
use drawn::run::Node;
use drawn::spec::{self, Mistake, Profile, Spec, Stage};
use drawn::tally::Tally;
use fongo_sync_sqlite::{Error, Replica};
use proptest::prelude::*;
use support::world::World;

#[test]
fn registry_refuses_exactly_what_the_generator_predicts() {
    let draws = prop_oneof![
        spec::arb_raw().prop_map(|s| (s, None)),
        spec::arb_spec(Profile { replicas: 1 }).prop_map(|s| (s, None)),
        spec::arb_spec(Profile { replicas: 2 }).prop_map(|s| (s, None)),
        spec::arb_refused().prop_map(|(s, m)| (s, Some(m))),
    ];
    let counts = std::sync::Mutex::new([0usize; 4]);
    let outcome = drawn::runner(5_000).run(&draws, |(spec, mistake)| {
        let predicted = spec::refusal(&spec);
        let built = render::registry(&spec);
        let refused_here = predicted
            .as_ref()
            .is_some_and(|r| r.stage == Stage::Registry);
        match (&built, refused_here) {
            (Ok(registry), false) => {
                prop_assert_eq!(registry.model_schema(), render::expected_schema(&spec));
            }
            (Err(Error::Registry(_)), true) => {}
            (Err(e), false) => prop_assert!(false, "refused unpredicted: {e}"),
            (Err(e), true) => prop_assert!(false, "refused with the wrong error: {e:?}"),
            (Ok(_), true) => prop_assert!(false, "taken, though predicted {predicted:?}"),
        }
        if let Some(mistake) = mistake {
            let stage = if mistake.at_install() {
                Stage::Install
            } else {
                Stage::Registry
            };
            prop_assert_eq!(
                predicted.as_ref().map(|r| r.stage),
                Some(stage),
                "{:?}",
                mistake
            );
        }
        let mut counts = counts.lock().unwrap();
        counts[match (&built, &predicted) {
            (Err(_), _) => 0,
            (Ok(_), Some(_)) => 1,
            (Ok(_), None) if mistake.is_none() => 2,
            _ => 3,
        }] += 1;
        Ok(())
    });
    if let Err(e) = outcome {
        panic!("{e}");
    }
    let seen = counts.into_inner().unwrap();
    // Refused by the registry, refused only by install, taken.
    assert!(seen[0] >= 1_000, "{seen:?}");
    assert!(seen[1] >= 100, "{seen:?}");
    assert!(seen[2] >= 1_000, "{seen:?}");
}

#[test]
fn every_valid_spec_installs_and_uninstalls_cleanly() {
    let runtime = drawn::runtime();
    let draws = (1..3usize).prop_flat_map(|replicas| spec::arb_spec(Profile { replicas }));
    let outcome = drawn::runner(drawn::cases(200)).run(&draws, |spec| {
        prop_assert_eq!(spec::refusal(&spec), None);
        let result = runtime.block_on(installs_cleanly(&spec));
        prop_assert!(result.is_ok(), "{}\n{:#?}", result.unwrap_err(), spec);
        Ok(())
    });
    if let Err(e) = outcome {
        panic!("{e}");
    }
}

async fn installs_cleanly(spec: &Spec) -> Result<(), String> {
    let mut conn = drawn::memory().await;
    drawn::execute(&mut conn, &render::ddl(spec)).await?;
    let registry = render::registry(spec).map_err(|e| e.to_string())?;
    let replica = Replica::new(registry);
    replica
        .install(&mut conn)
        .await
        .map_err(|e| e.to_string())?;
    replica
        .install(&mut conn)
        .await
        .map_err(|e| e.to_string())?;
    if drawn::kernel_objects(&mut conn).await.is_empty() {
        return Err("installed, yet no kernel table".into());
    }
    replica
        .uninstall(&mut conn)
        .await
        .map_err(|e| e.to_string())?;
    let left = drawn::kernel_objects(&mut conn).await;
    if !left.is_empty() {
        return Err(format!("uninstalled, yet {left:?} remain"));
    }
    Ok(())
}

#[test]
fn a_spec_broken_in_one_way_is_refused_and_leaves_nothing_behind() {
    let runtime = drawn::runtime();
    let outcome = drawn::runner(drawn::cases(400)).run(&spec::arb_refused(), |(spec, mistake)| {
        let result = runtime.block_on(refused(&spec, mistake));
        prop_assert!(
            result.is_ok(),
            "{:?}: {}\n{:#?}",
            mistake,
            result.unwrap_err(),
            spec
        );
        Ok(())
    });
    if let Err(e) = outcome {
        panic!("{e}");
    }
}

async fn refused(spec: &Spec, mistake: Mistake) -> Result<(), String> {
    let registry = render::registry(spec);
    if !mistake.at_install() {
        return match registry {
            Err(Error::Registry(_)) => Ok(()),
            Err(e) => Err(format!("refused with {e:?}")),
            Ok(_) => Err("the registry took it".into()),
        };
    }
    let registry = registry.map_err(|e| format!("the registry refused it: {e}"))?;
    let mut conn = drawn::memory().await;
    drawn::execute(&mut conn, &render::ddl(spec)).await?;
    match Replica::new(registry).install(&mut conn).await {
        Err(Error::Registry(_)) => {}
        Err(e) => return Err(format!("install refused with {e:?}")),
        Ok(()) => return Err("install took it".into()),
    }
    let left = drawn::kernel_objects(&mut conn).await;
    if !left.is_empty() {
        return Err(format!("a refused install left {left:?}"));
    }
    Ok(())
}

/// Paths only the focused shape reaches, counted over every case: rows of a collection other
/// rows name, found to be one by an identity no index enforces, can be drawn only where the old
/// write check is off (see `UNINDEXED_IDENTITY_ON_REFERENCED`).
const FOCUSED_FLOORS: &[&str] = &[
    "a step moved a reference off a row a merge gave up",
    "a row made and an edit met in one group",
    "two rows made met in one group in a step",
];

/// Each kind of write a spec allows must be done in at least one of this many cases allowing it.
const DONE_PER_CASES: usize = 8;

/// The share of the application's statements that must change a row.
const DONE_SHARE: f64 = 0.4;

#[test]
fn one_replica_over_drawn_schemas_matches_the_model() {
    let runtime = drawn::runtime();
    let total = Mutex::new(Tally::default());
    let draws = (
        spec::arb_spec(Profile { replicas: 1 }),
        any::<u64>(),
        prop::collection::vec(ops::arb_write(), 2..20),
        ops::arb_install(),
        prop::collection::vec(ops::arb_op(1), 0..150),
    );
    let outcome =
        drawn::runner(drawn::cases(24)).run(&draws, |(spec, seed, found, steps, script)| {
            let mut tally = Tally::default();
            let result =
                runtime.block_on(one_replica(&spec, seed, &found, steps, &script, &mut tally));
            prop_assert!(result.is_ok(), "{}", result.unwrap_err());
            total.lock().unwrap().add(&tally);
            Ok(())
        });
    if let Err(e) = outcome {
        panic!("{e}");
    }
    let total = total.into_inner().unwrap();
    println!("{total}");
    if drawn::seed() == drawn::DEFAULT_SEED
        && let Err(e) = total.floors(
            DONE_PER_CASES,
            DONE_SHARE,
            &[
                "a step left more",
                "a transaction committed",
                "a clock ran back",
                "an application edited a row",
                "an application deleted a row",
                "an install in steps left rows to adopt",
                "a deleted entity was made again",
            ],
            &[
                "a collect aliased",
                "a greatest-value field was read across members",
                // Not a floor: several entries for one register, the path two writes in one
                // millisecond lead to in an evaluator, need a registry that changes, never drawn.
            ],
            FOCUSED_FLOORS,
        )
    {
        panic!("{e}");
    }
}

async fn one_replica(
    spec: &Spec,
    seed: u64,
    found: &[Write],
    steps: Option<usize>,
    script: &[Op],
    tally: &mut Tally,
) -> Result<(), String> {
    // The clock moves on one reading in `every` (three in four for 0) and steps back `back`
    // milliseconds one reading in sixteen.
    let every = [0, 1, 3, 8][(seed % 4) as usize];
    let back = [0, 0, 1, 2, 40][((seed >> 2) % 5) as usize];
    let world = World::stepping_back(seed, every, back);
    let mut node = Node::new(world.connect(0).await, spec).await?;
    let moved = world.clone();
    node.later = Some(Box::new(move || moved.later(clock::LATER_MS)));
    node.book.jitter = if back <= 2 { back as i64 } else { 0 };
    node.book.monotone = back == 0;
    tally.case(&ops::possible(spec));
    tally.focused = spec.focused;
    if back > 0 {
        tally.reach("a clock ran back");
    }
    for w in found {
        node.write(spec, w, tally).await?;
    }
    match steps {
        None => node.install().await,
        Some(rows) => node.install_in_steps(rows, tally).await,
    }
    .map_err(|e| format!("installing: {e}"))?;
    let mut hub = Vec::new();
    for (i, op) in script.iter().enumerate() {
        node.op(spec, op, &mut hub, tally)
            .await
            .map_err(|e| format!("op {i}, {op:?}: {e}"))?;
    }
    node.push(&mut hub, None, tally)
        .await
        .map_err(|e| format!("last collect: {e}"))?;
    node.settled().await?;
    if node.writes_check {
        node.writes.kept(node.replica.registry(), &node.taken)?;
    }
    intent(std::slice::from_mut(&mut node), tally).await
}

/// Once everything is exchanged: every replica's rows are what the applications' acts call for.
async fn intent(nodes: &mut [Node], tally: &mut Tally) -> Result<(), String> {
    if let Some(early) = nodes.iter().find_map(|n| n.book.early.clone()) {
        return Err(early);
    }
    let mut entries = Vec::new();
    for node in nodes.iter() {
        entries.extend(node.book.entries.iter().cloned());
        for (what, n) in &node.book.counts {
            *tally.exempted.entry(what).or_default() += n;
        }
        for what in &node.book.reached {
            tally.reach(what);
        }
    }
    let deleted: Vec<_> = entries
        .iter()
        .filter(|e| matches!(e.act, ledger::Act::Deleted(_)))
        .collect();
    if !deleted.is_empty() {
        tally.reach("an application deleted a row");
    }
    let writes = |e: &ledger::Entry| -> Vec<(String, ledger::Cell)> {
        match &e.act {
            ledger::Act::Set(fields) => fields
                .iter()
                .filter_map(|f| e.row.get(f).map(|v| (f.clone(), v.clone())))
                .collect(),
            _ => Vec::new(),
        }
    };
    let same_ms = entries.iter().any(|a| {
        entries.iter().any(|b| {
            a.gid == b.gid
                && a.clock.wall_ms == b.clock.wall_ms
                && a.clock != b.clock
                && writes(a)
                    .iter()
                    .any(|(f, v)| writes(b).iter().any(|(g, w)| f == g && v != w))
        })
    });
    if same_ms {
        tally.reach("two writes to one field of one entity in one millisecond");
    }
    if entries.iter().any(|e| matches!(e.act, ledger::Act::Set(_))) {
        tally.reach("an application edited a row");
    }
    if entries.iter().any(|e| {
        e.act == ledger::Act::Made
            && deleted
                .iter()
                .any(|d| d.collection == e.collection && d.gid == e.gid && d.clock < e.clock)
    }) {
        tally.reach("a deleted entity was made again");
    }
    for (n, node) in nodes.iter_mut().enumerate() {
        let seen = support::seen(&mut node.conn, &node.replica, &node.taken).await;
        let schema = node.replica.registry().model_schema();
        let merge = fongo_sync_sqlite::core::model::merge(&schema, &seen);
        let view = support::read(&mut node.conn, &node.replica).await.view;
        let mut counts = ledger::Counts::new();
        let wrong = ledger::check(&schema, &entries, &merge, &view, &mut counts);
        if !wrong.is_empty() {
            return Err(format!(
                "replica {n} departs from what the applications did:\n{}",
                wrong.join("\n")
            ));
        }
        if n == 0 {
            tally.groups += entries
                .iter()
                .map(|e| {
                    (
                        e.collection.clone(),
                        merge.entities.get(&e.gid).map(|x| x.canonical),
                    )
                })
                .collect::<std::collections::BTreeSet<_>>()
                .len();
            for (what, k) in counts {
                *tally.exempted.entry(what).or_default() += k;
            }
        }
    }
    Ok(())
}

#[test]
fn two_replicas_on_clocks_of_their_own_match_the_model() {
    let runtime = drawn::runtime();
    let total = Mutex::new(Tally::default());
    let draws = (
        spec::arb_spec(Profile { replicas: 2 }),
        any::<u64>(),
        clock::arb_setups(2),
        prop::collection::vec(
            (
                prop::collection::vec(ops::arb_write(), 0..12),
                ops::arb_install(),
            ),
            2,
        ),
        prop::collection::vec((0..2usize, ops::arb_op(2)), 0..120),
    );
    let outcome =
        drawn::runner(drawn::cases(24)).run(&draws, |(spec, seed, setups, starts, script)| {
            let mut tally = Tally::default();
            let result = runtime.block_on(two_replicas(
                &spec, seed, &setups, &starts, &script, &mut tally,
            ));
            prop_assert!(result.is_ok(), "{}", result.unwrap_err());
            total.lock().unwrap().add(&tally);
            Ok(())
        });
    if let Err(e) = outcome {
        panic!("{e}");
    }
    let total = total.into_inner().unwrap();
    println!("{total}");
    if drawn::seed() == drawn::DEFAULT_SEED
        && let Err(e) = total.floors(
            DONE_PER_CASES,
            DONE_SHARE,
            &[
                "an apply removed a row",
                "a clock ran back",
                "a clock passed the last millisecond",
                "an install in steps left rows to adopt",
                "a step left more",
                "an application edited a row",
                "an application deleted a row",
                "a deleted entity was made again",
            ],
            &[
                "a collect aliased",
                "a greatest-value field was read across members",
                // Not a floor: several entries for one register, the path two writes in one
                // millisecond lead to in an evaluator, need a registry that changes, never drawn.
                // Not a floor here: a reference moved off a row a merge gave up, which the
                // one-replica test asks for.
            ],
            &[
                "a greatest-value reference was read across members",
                "a row made and an edit met in one group",
                "two rows made met in one group in a step",
            ],
        )
    {
        panic!("{e}");
    }
}

async fn two_replicas(
    spec: &Spec,
    seed: u64,
    setups: &[Setup],
    starts: &[(Vec<Write>, Option<usize>)],
    script: &[(usize, Op)],
    tally: &mut Tally,
) -> Result<(), String> {
    let clocks = Clocks::new(seed, setups);
    let mut nodes = Vec::new();
    tally.case(&ops::possible(spec));
    tally.focused = spec.focused;
    for (n, (found, steps)) in starts.iter().enumerate() {
        let mut node = Node::new(clocks.connect(n).await, spec).await?;
        node.later = Some(clocks.later(n));
        node.book.jitter = clock::jitter(setups[n].behaviour);
        node.book.monotone = clock::monotone(setups[n].behaviour);
        node.book.node = n;
        for w in found {
            node.write(spec, w, tally).await?;
        }
        match steps {
            None => node.install().await,
            Some(rows) => node.install_in_steps(*rows, tally).await,
        }
        .map_err(|e| format!("installing {n}: {e}"))?;
        nodes.push(node);
    }
    let mut hub = Vec::new();
    let mut taken = vec![false; nodes.len()];
    for (i, (who, op)) in script.iter().enumerate() {
        let writes = matches!(op, Op::Write(_) | Op::Txn(_));
        let beside_the_end = setups
            .iter()
            .enumerate()
            .any(|(n, s)| n != *who && s.behaviour == Behaviour::NearEnd);
        if writes
            && taken[*who]
            && beside_the_end
            && !clock::WRITES_AFTER_TAKING_BESIDE_THE_LAST_MILLISECOND
        {
            continue;
        }
        if matches!(op, Op::Pull(_)) {
            taken[*who] = true;
        }
        nodes[*who]
            .op(spec, op, &mut hub, tally)
            .await
            .map_err(|e| format!("op {i}, replica {who}, {op:?}: {e}"))?;
    }
    exchange(&mut nodes, &mut hub, tally)
        .await
        .map_err(|e| format!("exchanging everything: {e}"))?;
    let mut shown = Vec::new();
    for (n, node) in nodes.iter_mut().enumerate() {
        node.settled()
            .await
            .map_err(|e| format!("replica {n}: {e}"))?;
        if node.writes_check {
            node.writes
                .kept(node.replica.registry(), &hub)
                .map_err(|e| format!("replica {n}: {e}"))?;
        }
        shown.push(format!(
            "{:?}",
            support::read(&mut node.conn, &node.replica).await.view
        ));
    }
    if shown.iter().any(|s| *s != shown[0]) {
        return Err(format!(
            "the replicas show different rows:\n{}",
            shown.join("\n")
        ));
    }
    intent(&mut nodes, tally).await?;
    if setups.iter().any(|s| {
        matches!(
            s.behaviour,
            Behaviour::Backward { .. } | Behaviour::Jump { .. }
        )
    }) {
        tally.reach("a clock ran back");
    }
    if clocks.extremes().0 > 0 {
        tally.reach("a clock passed the last millisecond");
    }
    Ok(())
}

/// Every replica sends and takes everything until a round sends nothing, every replica has
/// taken all that was sent, and none has anything left to send.
async fn exchange(
    nodes: &mut [Node],
    hub: &mut Vec<fongo_sync_sqlite::core::Change>,
    tally: &mut Tally,
) -> Result<(), String> {
    for _ in 0..40 {
        let before = hub.len();
        for (n, node) in nodes.iter_mut().enumerate() {
            node.push(hub, None, tally)
                .await
                .map_err(|e| format!("replica {n}, sending: {e}"))?;
            node.pull(hub, None, tally)
                .await
                .map_err(|e| format!("replica {n}, taking: {e}"))?;
        }
        let mut quiet = hub.len() == before && nodes.iter().all(|n| n.cursor == hub.len());
        for node in nodes.iter_mut() {
            let left = node
                .replica
                .outbox(&mut node.conn, 1)
                .await
                .map_err(|e| e.to_string())?;
            quiet &= left.changes.is_empty();
        }
        if quiet {
            return Ok(());
        }
    }
    Err("the replicas never stopped sending".into())
}

/// Each behaviour reads as drawn, through `unixepoch('subsec')` as the kernel reads it.
#[tokio::test]
async fn each_clock_reads_as_its_behaviour_says() {
    async fn readings(setups: &[Setup], n: usize, count: usize) -> Vec<i64> {
        let clocks = Clocks::new(7, setups);
        let mut conn = clocks.connect(n).await;
        let mut out = Vec::new();
        for _ in 0..count {
            let ms: i64 = sqlx::query_scalar("SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)")
                .fetch_one(&mut conn)
                .await
                .unwrap();
            out.push(ms);
        }
        out
    }
    let one = |behaviour| [Setup { behaviour, skew: 0 }];
    let steps = |r: &[i64]| r.windows(2).map(|w| w[1] - w[0]).collect::<Vec<i64>>();

    let steady = readings(&one(Behaviour::Steady { every: 1 }), 0, 50).await;
    assert!(steps(&steady).iter().all(|&d| d == 1), "{steady:?}");

    let frozen = readings(&one(Behaviour::Frozen { runs: 10 }), 0, 100).await;
    let d = steps(&frozen);
    assert!(d.iter().all(|&d| d == 0 || d == 1), "{frozen:?}");
    assert_eq!(d.iter().filter(|&&d| d == 1).count(), 10, "{frozen:?}");

    let back = readings(
        &one(Behaviour::Backward {
            back: 40,
            one_in: 4,
        }),
        0,
        200,
    )
    .await;
    assert!(steps(&back).contains(&-39), "{back:?}");

    let jump = Behaviour::Jump {
        ahead: 86_400_000,
        readings: 5,
    };
    let jumped = readings(&one(jump), 0, 400).await;
    let d = steps(&jumped);
    assert!(d.contains(&86_400_001), "{jumped:?}");
    assert!(d.contains(&(1 - 86_400_000)), "{jumped:?}");

    let end = readings(&one(Behaviour::NearEnd), 0, 100).await;
    assert_eq!(end[0], clock::WALL_MAX - 9);
    assert!(steps(&end).iter().all(|&d| d == 1), "{end:?}");
    assert!(end.last().copied().unwrap() > clock::WALL_MAX);

    let skewed = [
        Setup {
            behaviour: Behaviour::Steady { every: 1 },
            skew: 0,
        },
        Setup {
            behaviour: Behaviour::Steady { every: 1 },
            skew: 86_400_000,
        },
    ];
    let (a, b) = (readings(&skewed, 0, 1).await, readings(&skewed, 1, 1).await);
    assert_eq!(b[0] - a[0], 86_400_000);
}

fn replacing() -> (Vec<&'static str>, fongo_sync_sqlite::Registry) {
    let registry = fongo_sync_sqlite::Registry::new(vec![
        fongo_sync_sqlite::Collection::minted("t", "t", "id")
            .field("u")
            .field("v"),
    ])
    .unwrap();
    (
        vec!["CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT UNIQUE, v TEXT)"],
        registry,
    )
}

/// Peers whose clocks move one millisecond on every reading, so that every statement falls in a
/// millisecond of its own.
async fn steady(
    n: usize,
    schema: &[&str],
    registry: impl Fn() -> fongo_sync_sqlite::Registry,
) -> Vec<support::peer::Peer> {
    let setups = vec![
        Setup {
            behaviour: Behaviour::Steady { every: 1 },
            skew: 0,
        };
        n
    ];
    let clocks = Clocks::new(1, &setups);
    let mut peers = Vec::new();
    for i in 0..n {
        peers.push(peer_on(&clocks, i, schema, registry()).await);
    }
    peers
}

async fn steady_one(schema: &[&str], registry: fongo_sync_sqlite::Registry) -> support::peer::Peer {
    steady(1, schema, || registry.clone()).await.remove(0)
}

/// Found by `one_replica_over_drawn_schemas_matches_the_model` at the default seed once
/// `INSERT_OR_REPLACE` was drawn. `INSERT OR REPLACE` removes the rows it conflicts with without
/// firing delete triggers, unless `recursive_triggers` is on, so the kernel never learns that the
/// row which held `u = 'a'` is gone: the replica still maps its id, and sends nothing for it.
#[tokio::test]
#[ignore = "known fault: a row INSERT OR REPLACE removes for another's sake is never collected as removed"]
async fn a_row_insert_or_replace_removes_is_collected_as_removed() {
    let (schema, registry) = replacing();
    let mut peer = steady_one(&schema, registry).await;
    peer.run("INSERT INTO t (id, u, v) VALUES (1, 'a', 'x'), (2, 'b', 'y')")
        .await;
    let mut log = Vec::new();
    peer.push(&mut log).await;
    peer.run("INSERT OR REPLACE INTO t (id, u, v) VALUES (2, 'a', 'z')")
        .await;
    peer.push(&mut log).await;
    peer.settled().await;
}

/// The same cause at a row's own key: the replaced row is taken for an edit of the row it
/// replaced, so only its changed fields are sent, where deleting the row and inserting it again
/// sends a tombstone and a new entity with every field. Which of the two a replace at a row's own
/// key should be is not decided; this test states the second.
#[tokio::test]
#[ignore = "open decision: whether a row INSERT OR REPLACE makes at its own key is a new row or an edit of the old one"]
async fn a_row_insert_or_replace_makes_at_its_key_is_a_new_row() {
    let (schema, registry) = replacing();
    let mut peer = steady_one(&schema, registry).await;
    peer.run("INSERT INTO t (id, u, v) VALUES (1, 'a', 'x')")
        .await;
    let mut log = Vec::new();
    peer.push(&mut log).await;
    peer.run("INSERT OR REPLACE INTO t (id, u, v) VALUES (1, 'a', 'z')")
        .await;
    peer.checking = false;
    let sent = peer.push(&mut log).await;
    let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
    assert_eq!(fields, ["$deleted", "$deleted", "u", "v"], "{sent:?}");
}

/// Found by `two_replicas_on_clocks_of_their_own_match_the_model` at the default seed: a row
/// whose reference names the row itself. The replica that takes it holds it back for good, and
/// with it every row that refers to it, while the model shows both.
#[tokio::test]
#[ignore = "known fault: a row whose reference names itself never arrives on another replica"]
async fn a_row_referring_to_itself_arrives_on_another_replica() {
    let schema =
        ["CREATE TABLE t (id INTEGER PRIMARY KEY, r INTEGER REFERENCES t(id) ON DELETE SET NULL)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id").reference("r", "t"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0].run("INSERT INTO t (id, r) VALUES (1, NULL)").await;
    peers[0].run("UPDATE t SET r = 1 WHERE id = 1").await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    support::peer::same_everywhere(&mut peers, "SELECT id = r FROM t").await;
}

/// Found by `one_replica_over_drawn_schemas_matches_the_model` at `GEN_SEED=424242`,
/// `GEN_CASES=2000`: a natural row moved to another key and back. The update trigger that marks
/// the key a row moves into only stamps it (`tables.rs`, the `touch` of the update trigger),
/// where the insert trigger marks a key another row left as a new row there, so the row is
/// collected as an edit of the entity at that key, with no `$deleted 0`: a removal of that entity
/// made elsewhere meanwhile wins over it, and the row the application holds is lost everywhere.
/// Deleting the row and inserting it again instead sends the entity made again, which wins.
#[tokio::test]
#[ignore = "known fault: a natural row moved into a key another row left is collected as an edit, not as the entity made again"]
async fn a_natural_row_moved_into_a_key_another_left_is_made_again() {
    let schema = ["CREATE TABLE t (k INTEGER NOT NULL PRIMARY KEY, a TEXT)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::natural("t", "t", &["k"])
                .field("k")
                .field("a"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO t (k, a) VALUES (1, 'x'), (2, 'y')")
        .await;
    support::peer::settle(&mut peers, &mut hub).await;
    peers[1].run("DELETE FROM t WHERE k = 1").await;
    peers[1].push(&mut hub).await;
    peers[0].run("UPDATE t SET k = 3 WHERE k = 1").await;
    peers[0].run("UPDATE t SET k = 1 WHERE k = 2").await;
    // The write check would stop here, on the fields of row 1 not sent; the rows show the loss.
    peers[0].checking = false;
    peers[0].push(&mut hub).await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || a FROM t ORDER BY k").await;
    assert_eq!(rows, ["1y", "3x"]);
}

/// Found by `two_replicas_on_clocks_of_their_own_match_the_model` at `GEN_SEED=424242`,
/// `GEN_CASES=2000`: a row refers to another, and the two are found to be one entity by their
/// identity, so the reference comes to name its own group. As with a row naming itself, the
/// replica that takes it holds it back for good.
#[tokio::test]
#[ignore = "known fault: a reference that comes to name its own group by an identity merge never arrives on another replica"]
async fn a_row_whose_reference_comes_to_name_its_own_group_arrives_on_another_replica() {
    let schema = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, r INTEGER REFERENCES t(id) ON DELETE SET NULL)",
    ];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field("n")
                .reference("r", "t")
                .identity(&["n"]),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO t (id, n, r) VALUES (1, 0, NULL), (2, 0, 1)")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    support::peer::same_everywhere(&mut peers, "SELECT count(*) FROM t").await;
}

/// Found by `two_replicas_on_clocks_of_their_own_match_the_model` at `GEN_SEED=880055`,
/// `GEN_CASES=2000`: an identity on a column without a declared type, enforced by a unique index.
/// The model tells identities apart by `Value::total_cmp`, so `0` and `-0.0` (or `1` and `1.0`)
/// are two entities; SQLite's index compares them as numbers and holds them equal, so the
/// replica that takes the second can never write its row, and holds it back for good.
#[tokio::test]
#[ignore = "known fault: identity values a unique index holds equal but the model tells apart are held back for ever"]
async fn identity_values_equal_as_numbers_arrive_on_another_replica() {
    let schema = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k)",
        "CREATE UNIQUE INDEX tk ON t (k)",
    ];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field("k")
                .identity(&["k"]),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0].run("INSERT INTO t (k) VALUES (0)").await;
    peers[1].run("INSERT INTO t (k) VALUES (-0.0)").await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    support::peer::same_everywhere(&mut peers, "SELECT count(*) FROM t").await;
}

/// Found by the intent ledger. A greatest-value reference
/// names a row that is then deleted, which sets the reference to NULL, and made again at the
/// same id. Collected in steps, the first step writes the old target's local id back into the
/// referring row, which now names the row made again, and a later step sends that reference,
/// which the application never made. A whole collect, or a last-writer-wins reference, is right.
#[tokio::test]
#[ignore = "known fault: a collect in steps writes a greatest-value reference back to a deleted row's id, now another row"]
async fn a_greatest_value_reference_to_a_row_made_again_stays_null_in_steps() {
    let mut c = fongo_sync_sqlite::Collection::minted("t", "t", "id");
    c.fields.push(fongo_sync_sqlite::Field {
        name: "r".into(),
        kind: fongo_sync_sqlite::Kind::Ref {
            collection: "t".into(),
            owned: false,
        },
        strategy: fongo_sync_sqlite::core::Strategy::Max,
        reports_conflicts: false,
        fetch: Default::default(),
    });
    let registry = fongo_sync_sqlite::Registry::new(vec![c]).unwrap();
    let schema =
        ["CREATE TABLE t (id INTEGER PRIMARY KEY, r INTEGER REFERENCES t(id) ON DELETE SET NULL)"];
    let mut peer = steady_one(&schema, registry).await;
    peer.run("INSERT INTO t (id, r) VALUES (3, NULL), (6, 3)")
        .await;
    let mut log = Vec::new();
    peer.push(&mut log).await;
    peer.run("DELETE FROM t WHERE id = 3").await;
    peer.run("INSERT INTO t (id, r) VALUES (3, NULL)").await;
    loop {
        let step = peer.replica.collect_step(&mut peer.conn, 1).await.unwrap();
        let rows = peer
            .lines("SELECT id || ':' || ifnull(r, 'null') FROM t ORDER BY id")
            .await;
        assert_eq!(rows, ["3:null", "6:null"]);
        if !step.more {
            break;
        }
    }
}

/// Reals as natural keys: each row is found by its own key, and another replica shows the same
/// rows. A trigger records a natural key as SQLite's JSON text of it, which keeps 15 significant
/// digits, so `0.1 + 0.2` and `1.0 / 3` are recorded as keys that name no row, and nothing of
/// those rows is ever sent.
#[tokio::test]
#[ignore = "known fault: a real natural key that 15 significant digits do not hold is never collected"]
async fn real_natural_keys_read_back_as_themselves() {
    let schema = ["CREATE TABLE t (k REAL NOT NULL PRIMARY KEY, v TEXT)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::natural("t", "t", &["k"])
                .field("k")
                .field("v"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO t VALUES (0.1 + 0.2, 'a'), (1.0 / 3, 'b'), (-0.0, 'c'), (1e308, 'd')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[1].run("UPDATE t SET v = v || '!'").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT v FROM t ORDER BY v").await;
    assert_eq!(rows, ["a!", "b!", "c!", "d!"]);
}

/// A blob as a natural key: each row is found by its own key, and another replica shows it. The
/// capture trigger records the key with `json_array`, which refuses most blobs ("JSON cannot hold
/// BLOB values"), so the application's own insert fails, and takes a blob that happens to be
/// valid JSONB, such as `x'00'`, for the JSON value it encodes.
#[tokio::test]
#[ignore = "known fault: a blob natural key fails the application's write or is recorded as the JSON it happens to encode"]
async fn blob_natural_keys_arrive_on_another_replica() {
    let schema = ["CREATE TABLE t (k BLOB NOT NULL PRIMARY KEY, v TEXT)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::natural("t", "t", &["k"])
                .field("k")
                .field("v"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0].run("INSERT INTO t VALUES (x'00', 'a')").await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT hex(k) || v FROM t").await;
    assert_eq!(rows, ["00a"]);
    let refused = sqlx::query("INSERT INTO t VALUES (x'ff', 'b')")
        .execute(&mut peers[0].conn)
        .await;
    assert!(refused.is_ok(), "{refused:?}");
}

fn merging() -> fongo_sync_sqlite::Registry {
    fongo_sync_sqlite::Registry::new(vec![
        fongo_sync_sqlite::Collection::minted("t", "t", "id")
            .field("k")
            .field("v")
            .identity(&["k"]),
    ])
    .unwrap()
}

const MERGING: [&str; 1] = ["CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT)"];

/// Two rows found to be one entity by their identity, edited one after the other between two
/// collects: the later write wins, as a collect records rows in the order they were last written.
#[tokio::test]
async fn the_later_of_two_writes_in_one_collect_wins_when_their_rows_merge() {
    let mut peers = steady(2, &MERGING, merging).await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE t SET k = 0, v = 'first' WHERE id = 2")
        .await;
    peers[0].run("UPDATE t SET v = 'second' WHERE id = 1").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || v FROM t ORDER BY k").await;
    assert_eq!(rows, ["0second"]);
}

async fn peer_on(
    clocks: &Clocks,
    n: usize,
    schema: &[&str],
    registry: fongo_sync_sqlite::Registry,
) -> support::peer::Peer {
    let mut conn = clocks.connect(n).await;
    for sql in schema {
        sqlx::query(sql).execute(&mut conn).await.unwrap();
    }
    let mut peer = support::peer::Peer {
        conn,
        replica: Replica::new(registry),
        cursor: 0,
        taken: Vec::new(),
        checking: true,
        suspended: false,
        writes: Default::default(),
    };
    peer.install().await;
    peer
}

/// Two replicas make rows their identity makes one entity. The second takes the first's row and
/// joins it to its own; the first, not having taken the second's, deletes its row, so the group
/// has a member deleted and a member live. An edit of the live row is the live member's, and
/// every replica shows it.
#[tokio::test]
async fn an_edit_of_a_group_with_a_deleted_member_reaches_every_replica() {
    let mut peers = steady(2, &MERGING, merging).await;
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a')")
        .await;
    peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO t (id, k, v) VALUES (5, 0, 'b')")
        .await;
    peers[1].pull(&hub.clone()).await;
    peers[0].run("DELETE FROM t WHERE id = 1").await;
    peers[0].push(&mut hub).await;
    peers[1].pull(&hub.clone()).await;
    peers[1].run("UPDATE t SET v = 'c' WHERE k = 0").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || v FROM t").await;
    assert_eq!(rows, ["0c"]);
}

/// An edit of an entity's row, then a row made that its identity joins to that entity: the row
/// made, written later, wins.
#[tokio::test]
async fn a_row_made_into_an_entity_after_an_edit_of_it_wins() {
    let mut peers = steady(2, &MERGING, merging).await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (2, 1, 'b')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0].run("UPDATE t SET v = NULL WHERE id = 2").await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (8, 1, 'a')")
        .await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows =
        support::peer::same_everywhere(&mut peers, "SELECT k || ifnull(v, 'null') FROM t").await;
    assert_eq!(rows, ["1a"]);
}

/// A set written together, made and collected, then one field of it edited: the edit is sent
/// with the whole set, and every replica shows both fields.
#[tokio::test]
async fn an_edit_of_one_field_of_a_set_written_together_keeps_the_other() {
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field("a")
                .field("b")
                .together(&["a", "b"]),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO t (id, a, b) VALUES (1, 'x', 'y')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0].run("UPDATE t SET a = 'z' WHERE id = 1").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows =
        support::peer::same_everywhere(&mut peers, "SELECT a || ':' || ifnull(b, 'null') FROM t")
            .await;
    assert_eq!(rows, ["z:y"]);
}

/// One replica: a row joins another's entity by its identity, and the merge takes each field
/// from the member that wrote it last, a combination of a unique index over two fields that a
/// third row already holds. The row is held back and its entity waits until the application
/// settles the clash, as with a clash between two replicas: once the third row moves aside, the
/// merge is written.
#[tokio::test]
async fn a_merge_beside_a_unique_index_over_several_fields_waits() {
    let schema = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, u1 TEXT, u2 TEXT)",
        "CREATE UNIQUE INDEX tu ON t (u1, u2)",
    ];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field("k")
                .field("u1")
                .field("u2")
                .identity(&["k"]),
        ])
        .unwrap()
    };
    let mut peer = steady(1, &schema, registry).await.remove(0);
    peer.checking = false;
    let mut hub = Vec::new();
    peer.run("INSERT INTO t VALUES (1, 0, 'p', 'q')").await;
    peer.push(&mut hub).await;
    peer.run("INSERT INTO t VALUES (2, 1, 'r', 's'), (3, 2, 'p2x', 's')")
        .await;
    peer.push(&mut hub).await;
    peer.run("UPDATE t SET u1 = 'p2x' WHERE id = 1").await;
    peer.push(&mut hub).await;
    peer.run("UPDATE t SET k = 0 WHERE id = 2").await;
    peer.push(&mut hub).await;
    let inspected = peer.replica.inspect(&mut peer.conn).await.unwrap();
    assert_eq!(inspected.held.len(), 1, "{:?}", inspected.held);
    peer.push(&mut hub).await;
    let inspected = peer.replica.inspect(&mut peer.conn).await.unwrap();
    assert_eq!(inspected.held.len(), 1, "{:?}", inspected.held);
    peer.run("UPDATE t SET u1 = 'aside' WHERE id = 3").await;
    peer.push(&mut hub).await;
    let inspected = peer.replica.inspect(&mut peer.conn).await.unwrap();
    assert!(inspected.held.is_empty(), "{:?}", inspected.held);
    let rows = peer.lines("SELECT k || u1 || u2 FROM t ORDER BY k").await;
    assert_eq!(rows, ["0p2xs", "2asides"]);
}

/// One replica: an identity on a greatest-value field that a unique index enforces. A row gives
/// its identity value up by writing NULL, which its entity's greatest value outlasts, and a row
/// made again takes that value and joins the entity; a reference to it written in the same step
/// follows the row the kernel keeps.
#[tokio::test]
async fn a_row_taking_a_greatest_value_identity_another_gave_up_joins_its_entity() {
    let schema = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER UNIQUE)",
        "CREATE TABLE r (id INTEGER PRIMARY KEY, t INTEGER REFERENCES t(id) ON DELETE SET NULL)",
    ];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field_with("k", fongo_sync_sqlite::core::Strategy::Max)
                .identity(&["k"]),
            fongo_sync_sqlite::Collection::minted("r", "r", "id").reference("t", "t"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    // The write check takes the reference to the row given up for one nothing sent.
    peers[0].checking = false;
    let mut hub = Vec::new();
    peers[0].run("INSERT INTO t VALUES (2, 9), (3, NULL)").await;
    peers[0].run("UPDATE t SET k = 1 WHERE id = 3").await;
    peers[0].push(&mut hub).await;
    peers[0].run("DELETE FROM t WHERE id = 2").await;
    peers[0].run("INSERT INTO t VALUES (2, NULL)").await;
    peers[0]
        .run("UPDATE t SET k = NULL WHERE id = 3; UPDATE t SET k = 1 WHERE id = 2")
        .await;
    peers[0].run("INSERT INTO r VALUES (1, 2)").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(
        &mut peers,
        "SELECT 'k' || ifnull(t.k, 'null') FROM r JOIN t ON t.id = r.t",
    )
    .await;
    assert_eq!(rows, ["k1"]);
}

fn plain_field(name: &str, reference: Option<(usize, bool)>) -> spec::FieldSpec {
    spec::FieldSpec {
        name: name.into(),
        affinity: spec::Affinity::Integer,
        reference,
        max: false,
        not_null: false,
        reports_conflicts: false,
        domain: vec![],
        in_table: true,
    }
}

fn minted_collection(
    name: &str,
    fields: Vec<spec::FieldSpec>,
    identities: Vec<spec::IdSpec>,
) -> spec::CollSpec {
    spec::CollSpec {
        name: name.into(),
        table: name.into(),
        key: spec::KeySpec::Minted {
            column: "id".into(),
        },
        without_rowid: false,
        strict: false,
        fields,
        identities,
        together: vec![],
        checks: vec![],
        uniques: vec![],
        partial: vec![],
        local_defaults: vec![],
        dependents: vec![],
        in_table: true,
    }
}

/// Two rows an identity joins, one on each replica; the first replica deletes its row before it
/// takes the other's, so the group has a member deleted and a member live. An edit of the owner
/// field of the live row goes to every member, the deleted one too (`plan::record`), and the
/// ledger takes that for what it is.
#[tokio::test]
async fn an_owner_edit_goes_to_every_member_of_its_group() {
    let spec = Spec {
        collections: vec![
            minted_collection("c0", vec![plain_field("f0", None)], vec![]),
            minted_collection(
                "c1",
                vec![plain_field("f0", Some((0, true))), plain_field("f1", None)],
                vec![spec::IdSpec {
                    fields: vec![1],
                    unique_index: false,
                }],
            ),
        ],
        foreign_keys: true,
        focused: false,
    };
    let setups = [Setup {
        behaviour: Behaviour::Steady { every: 1 },
        skew: 0,
    }; 2];
    let clocks = Clocks::new(1, &setups);
    let mut tally = Tally::default();
    let mut a = Node::new(clocks.connect(0).await, &spec).await.unwrap();
    let mut b = Node::new(clocks.connect(1).await, &spec).await.unwrap();
    b.book.node = 1;
    a.install().await.unwrap();
    b.install().await.unwrap();
    let mut hub = Vec::new();
    a.run("INSERT INTO c0 (id, f0) VALUES (1, 0), (2, 0)").await;
    a.push(&mut hub, None, &mut tally).await.unwrap();
    b.pull(&hub, None, &mut tally).await.unwrap();
    a.run("INSERT INTO c1 (id, f0, f1) VALUES (1, 1, 5)").await;
    a.push(&mut hub, None, &mut tally).await.unwrap();
    b.run("INSERT INTO c1 (id, f0, f1) VALUES (7, 1, 5)").await;
    b.pull(&hub, None, &mut tally).await.unwrap();
    a.run("DELETE FROM c1 WHERE id = 1").await;
    a.push(&mut hub, None, &mut tally).await.unwrap();
    b.pull(&hub, None, &mut tally).await.unwrap();
    b.run("UPDATE c1 SET f0 = 2").await;
    let before = hub.len();
    b.push(&mut hub, None, &mut tally).await.unwrap();
    let members: std::collections::BTreeSet<_> = hub[before..]
        .iter()
        .filter(|c| c.collection == "c1" && c.field == "f0")
        .map(|c| c.gid)
        .collect();
    assert_eq!(members.len(), 2, "{:?}", &hub[before..]);
    let mut nodes = vec![a, b];
    exchange(&mut nodes, &mut hub, &mut tally).await.unwrap();
    intent(&mut nodes, &mut tally).await.unwrap();
}

/// Two rows swap the values of a unique column that refuses NULL. Taken in, the swap cannot be
/// written one row at a time, since neither can be moved aside to NULL first, and the rows wait
/// for the application (`spec::UNIQUE_COLUMNS_REFUSING_NULL`).
#[tokio::test]
#[ignore = "the application's to settle: rows swapping the values of a unique column that refuses NULL wait"]
async fn rows_swapping_values_of_a_unique_column_refusing_null_arrive() {
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT NOT NULL UNIQUE)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id").field("u"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    peers[0]
        .run("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE t SET u = 'x' WHERE id = 1; UPDATE t SET u = 'a' WHERE id = 2; UPDATE t SET u = 'b' WHERE id = 1")
        .await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows =
        support::peer::same_everywhere(&mut peers, "SELECT id || u FROM t ORDER BY id").await;
    assert_eq!(rows, ["1b", "2a"]);
}

/// A reference that does not own its row and refuses NULL names a row another replica deletes.
/// The model shows the reference NULL once its target is gone, which the column refuses, so the
/// row waits for ever (`spec::NOT_NULL_REFERENCES_THAT_DO_NOT_OWN`).
#[tokio::test]
#[ignore = "the application's to settle: a reference refusing NULL to a row deleted elsewhere waits"]
async fn a_reference_refusing_null_to_a_row_deleted_elsewhere_arrives() {
    let schema = [
        "CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)",
        "CREATE TABLE c (id INTEGER PRIMARY KEY, r INTEGER NOT NULL REFERENCES p(id))",
    ];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("p", "p", "id").field("v"),
            fongo_sync_sqlite::Collection::minted("c", "c", "id").reference("r", "p"),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    for p in peers.iter_mut() {
        p.checking = false;
    }
    peers[0].run("INSERT INTO p VALUES (1, 'a')").await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0].run("INSERT INTO c VALUES (1, 1)").await;
    peers[0].push(&mut hub).await;
    peers[1].run("DELETE FROM p WHERE id = 1").await;
    peers[1].push(&mut hub).await;
    support::peer::settle(&mut peers, &mut hub).await;
    let p = &mut peers[0];
    let inspected = p.replica.inspect(&mut p.conn).await.unwrap();
    assert!(inspected.held.is_empty(), "{:?}", inspected.held);
}

/// A greatest-value column under a unique constraint: a row moves aside by writing NULL so that
/// another can take its value, but NULL is the least value and the row's greatest value is
/// written back, which clashes, and the row waits (`spec::UNIQUE_ON_MAX`).
#[tokio::test]
#[ignore = "known fault: a row moving aside by NULL under a unique greatest-value column gets its value back and waits"]
async fn a_row_moving_aside_under_a_unique_greatest_value_column_stays_aside() {
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field_with("u", fongo_sync_sqlite::core::Strategy::Max),
        ])
        .unwrap()
    };
    let mut peer = steady(1, &schema, registry).await.remove(0);
    peer.checking = false;
    let mut hub = Vec::new();
    peer.run("INSERT INTO t VALUES (1, 1), (2, NULL)").await;
    peer.push(&mut hub).await;
    peer.run("UPDATE t SET u = NULL WHERE id = 1; UPDATE t SET u = 1 WHERE id = 2")
        .await;
    peer.push(&mut hub).await;
    let inspected = peer.replica.inspect(&mut peer.conn).await.unwrap();
    assert!(inspected.held.is_empty(), "{:?}", inspected.held);
}

/// A replica whose wall clock reads the epoch edits a row. The capture triggers mark the edit at
/// time 0, which marks a row found at an install, so the edit is taken for a found row and dated
/// by an adoption clock, older than the other replica's write it follows (`clock::BEFORE_EPOCH`,
/// which keeps clocks at or before the epoch out of the drawn cases).
#[tokio::test]
#[ignore = "known fault: a write marked at the epoch is taken for a found row and loses to an older write"]
async fn a_write_on_a_clock_at_the_epoch_wins_over_an_older_one() {
    let setups = [Setup {
        behaviour: Behaviour::Steady { every: 1 },
        skew: 0,
    }; 2];
    let clocks = Clocks::new(1, &setups);
    let mut peers = vec![
        peer_on(&clocks, 0, &MERGING, merging()).await,
        peer_on(&clocks, 1, &MERGING, merging()).await,
    ];
    for p in peers.iter_mut() {
        p.checking = false;
    }
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    clocks.set(1, 0);
    peers[1].run("UPDATE t SET v = 'b' WHERE id = 1").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT v FROM t").await;
    assert_eq!(rows, ["b"]);
}

/// An identity on a greatest-value field that an index enforces, beside a set written together
/// that holds another identity. A row gives the value up by writing NULL, which its entity's
/// greatest value outlasts, and another row takes it and joins the entity: the group shows the
/// joining row's set whole, NULL member included, on every replica.
#[tokio::test]
async fn a_row_joining_by_a_greatest_value_identity_sends_its_set_whole() {
    let schema =
        ["CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT UNIQUE, a INTEGER UNIQUE, b TEXT)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id")
                .field_with("k", fongo_sync_sqlite::core::Strategy::Max)
                .field("a")
                .field("b")
                .identity(&["k"])
                .identity(&["a"])
                .together(&["a", "b"]),
        ])
        .unwrap()
    };
    let mut peers = steady(2, &schema, registry).await;
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO t VALUES (1, 'x', 1, 'p'), (2, NULL, NULL, 'q')")
        .await;
    peers[0].push(&mut hub).await;
    peers[0]
        .run("UPDATE t SET k = NULL WHERE id = 1; UPDATE t SET k = 'x' WHERE id = 2")
        .await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(
        &mut peers,
        "SELECT ifnull(k, 'null') || ':' || ifnull(a, 'null') || ':' || b FROM t",
    )
    .await;
    assert_eq!(rows, ["x:null:q"]);
}

/// Two rows made one after the other that their identity makes one entity: the later-made row's
/// value wins.
#[tokio::test]
async fn the_later_made_of_two_rows_that_merge_wins() {
    let mut peers = steady(2, &MERGING, merging).await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'first')")
        .await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (2, 0, 'second')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || v FROM t").await;
    assert_eq!(rows, ["0second"]);
}

/// A row made into an existing entity by its identity, then an edit of the entity's older row:
/// the edit, written later, wins.
#[tokio::test]
async fn an_edit_after_a_row_made_into_its_entity_wins() {
    let mut peers = steady(2, &MERGING, merging).await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (2, 0, 'first')")
        .await;
    peers[0].run("UPDATE t SET v = 'second' WHERE id = 1").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || v FROM t").await;
    assert_eq!(rows, ["0second"]);
}

/// The two writes of the test above in one millisecond. The capture triggers stamp a row with
/// the millisecond it was written in and nothing finer, so a collect orders rows written in one
/// millisecond by collection and key, and of two that turn out to be one entity the earlier
/// write can win. Telling them apart needs a sequence per write in the capture triggers.
#[tokio::test]
#[ignore = "known fault: of two rows written in one millisecond that turn out to be one entity, the earlier write can win"]
async fn the_later_of_two_writes_in_one_millisecond_wins_when_their_rows_merge() {
    let setups = [Setup {
        behaviour: Behaviour::Frozen { runs: 1_000_000 },
        skew: 0,
    }; 2];
    let clocks = Clocks::new(1, &setups);
    let mut peers = vec![
        peer_on(&clocks, 0, &MERGING, merging()).await,
        peer_on(&clocks, 1, &MERGING, merging()).await,
    ];
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE t SET k = 0, v = 'first' WHERE id = 2; UPDATE t SET v = 'second' WHERE id = 1")
        .await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || v FROM t").await;
    assert_eq!(rows, ["0second"]);
}

/// The two writes of `the_later_of_two_writes_in_one_collect_wins_when_their_rows_merge` with the
/// clock set back between them. The capture triggers stamp the later write with the earlier
/// time, so a collect takes it first, and of two rows that turn out to be one entity the earlier
/// write wins. Telling them apart needs a sequence per write in the capture triggers.
#[tokio::test]
#[ignore = "known fault: of two writes across a step back of the clock whose rows turn out to be one entity, the earlier write can win"]
async fn the_later_of_two_writes_across_a_step_back_wins_when_their_rows_merge() {
    let setups = [Setup {
        behaviour: Behaviour::Steady { every: 1 },
        skew: 0,
    }; 2];
    let clocks = Clocks::new(1, &setups);
    let mut peers = vec![
        peer_on(&clocks, 0, &MERGING, merging()).await,
        peer_on(&clocks, 1, &MERGING, merging()).await,
    ];
    peers[0]
        .run("INSERT INTO t (id, k, v) VALUES (1, 0, 'a'), (2, 1, 'c')")
        .await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE t SET k = 0, v = 'first' WHERE id = 2")
        .await;
    clocks.back(0, 1_000);
    peers[0].run("UPDATE t SET v = 'second' WHERE id = 1").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT k || v FROM t").await;
    assert_eq!(rows, ["0second"]);
}

/// A replica whose clock has reached the last millisecond the text form holds makes a row there.
/// Another replica takes it and deletes it, but its clock does not move past a reading in that
/// millisecond, so the deletion is dated before the row was made and loses to it. This is the
/// documented edge of the clock's range (`Clock::observe`).
#[tokio::test]
#[ignore = "edge of the clock's range: a write in the last millisecond outlasts a later deletion from a replica that saw it"]
async fn a_row_made_in_the_last_millisecond_and_deleted_elsewhere_stays_deleted() {
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"];
    let registry = || {
        fongo_sync_sqlite::Registry::new(vec![
            fongo_sync_sqlite::Collection::minted("t", "t", "id").field("v"),
        ])
        .unwrap()
    };
    let clocks = Clocks::new(
        1,
        &[
            Setup {
                behaviour: Behaviour::NearEnd,
                skew: 0,
            },
            Setup {
                behaviour: Behaviour::Steady { every: 1 },
                skew: 0,
            },
        ],
    );
    let mut peers = vec![
        peer_on(&clocks, 0, &schema, registry()).await,
        peer_on(&clocks, 1, &schema, registry()).await,
    ];
    for _ in 0..20 {
        peers[0].run("SELECT unixepoch('subsec')").await;
    }
    peers[0].run("INSERT INTO t (id, v) VALUES (1, 'a')").await;
    let mut hub = Vec::new();
    support::peer::settle(&mut peers, &mut hub).await;
    assert_eq!(peers[1].lines("SELECT v FROM t").await, ["a"]);
    peers[1].run("DELETE FROM t WHERE id = 1").await;
    support::peer::settle(&mut peers, &mut hub).await;
    let rows = support::peer::same_everywhere(&mut peers, "SELECT v FROM t").await;
    assert!(rows.is_empty(), "{rows:?}");
}
