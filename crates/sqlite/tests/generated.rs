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
//!   did, by a ledger of their acts and the transfers those acts require (`drawn::ledger`).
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
use fongo_sync_sqlite::core::{Change, Gid};
use fongo_sync_sqlite::{Error, Replica};
use proptest::prelude::*;
use support::Counted;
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
    let schema = nodes[0].replica.registry().model_schema();
    entries.extend(ledger::transfers(
        &schema,
        &entries,
        nodes.iter().map(|n| &n.book),
    ));
    for (n, node) in nodes.iter_mut().enumerate() {
        let seen = support::seen(&mut node.conn, &node.replica, &node.taken).await;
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
    hub: &mut Vec<Change>,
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
#[ignore = "a requirement, not met here: with recursive_triggers off, a row INSERT OR REPLACE removes for another's sake is never collected as removed"]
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

/// A minted and a natural collection whose table has a unique index besides its key.
fn replacing_both() -> [(&'static str, Vec<&'static str>, fongo_sync_sqlite::Registry); 2] {
    let (minted, registry) = replacing();
    let natural = fongo_sync_sqlite::Registry::new(vec![
        fongo_sync_sqlite::Collection::natural("t", "t", &["u"])
            .field("u")
            .field("v"),
    ])
    .unwrap();
    [
        ("minted", minted, registry),
        (
            "natural",
            vec!["CREATE TABLE t (id INTEGER PRIMARY KEY, u TEXT NOT NULL UNIQUE, v TEXT)"],
            natural,
        ),
    ]
}

/// What each way of replacing a row at its own key sends, with `PRAGMA recursive_triggers` as
/// given.
async fn replaced_at_own_key(recursive: &str) -> Vec<String> {
    let mut sent_by = Vec::new();
    for (kind, schema, registry) in replacing_both() {
        let mut peer = steady_one(&schema, registry).await;
        peer.run(&format!("PRAGMA recursive_triggers = {recursive}"))
            .await;
        peer.run("INSERT INTO t (id, u, v) VALUES (1, 'a', 'x')")
            .await;
        let mut log = Vec::new();
        peer.push(&mut log).await;
        for replace in [
            "INSERT OR REPLACE INTO t (id, u, v) VALUES (1, 'a', 'z')",
            "REPLACE INTO t (id, u, v) VALUES (1, 'a', 'w')",
        ] {
            peer.run(replace).await;
            let sent = peer.push(&mut log).await;
            let fields: Vec<&str> = sent.iter().map(|c| c.field.as_str()).collect();
            sent_by.push(format!("{kind}, {replace}: {fields:?}"));
        }
    }
    sent_by
}

/// A row `REPLACE` writes at its own key, where SQLite runs no delete trigger for the row it
/// replaces, is an edit of that row: only its changed fields are sent, as for an update, in a
/// minted collection and a natural one. A permanent rule.
#[tokio::test]
async fn a_row_replace_makes_at_its_own_key_is_an_edit_of_the_old_one() {
    for sent in replaced_at_own_key("OFF").await {
        assert!(sent.ends_with(r#": ["v"]"#), "{sent}");
    }
}

/// The same rule where SQLite runs the delete trigger for the row a replace removes, as an
/// application that replaces rows of a table with a unique index must have it do: the kernel
/// then collects a removal and a new record, as for a DELETE and an INSERT.
#[tokio::test]
#[ignore = "known gap: with recursive_triggers on, a REPLACE at a row's own key is collected as a removal and a new record"]
async fn a_row_replace_makes_at_its_own_key_with_recursive_triggers_is_an_edit() {
    for sent in replaced_at_own_key("ON").await {
        assert!(sent.ends_with(r#": ["v"]"#), "{sent}");
    }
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

fn with_greatest_value_reference(table: &str, target: &str) -> fongo_sync_sqlite::Collection {
    let mut c = fongo_sync_sqlite::Collection::minted(table, table, "id").reference("r", target);
    c.fields[0].strategy = fongo_sync_sqlite::core::Strategy::Max;
    c
}

async fn greatest_value_reference() -> support::peer::Peer {
    let c = with_greatest_value_reference("t", "t");
    let registry = fongo_sync_sqlite::Registry::new(vec![c]).unwrap();
    let schema =
        ["CREATE TABLE t (id INTEGER PRIMARY KEY, r INTEGER REFERENCES t(id) ON DELETE SET NULL)"];
    let mut peer = steady_one(&schema, registry).await;
    peer.run("INSERT INTO t (id, r) VALUES (3, NULL), (6, 3)")
        .await;
    peer.push(&mut Vec::new()).await;
    peer
}

#[tokio::test]
async fn a_greatest_value_reference_to_a_live_row_beats_null_in_steps() {
    let mut peer = greatest_value_reference().await;
    peer.run("UPDATE t SET r = NULL WHERE id = 6").await;
    // Leave an unrelated mark after the edit so the first step has a bounded prefix.
    peer.run("INSERT INTO t (id, r) VALUES (9, NULL)").await;
    peer.push_in_steps(&mut Vec::new(), 1).await;
    assert_eq!(peer.int("SELECT r FROM t WHERE id = 6").await, 3);
}

#[tokio::test]
async fn restoring_a_greatest_value_reference_leaves_a_later_target_edit_for_another_step() {
    let mut peer = greatest_value_reference().await;
    peer.run("UPDATE t SET r = NULL WHERE id = 6").await;
    peer.run("INSERT INTO t (id, r) VALUES (9, NULL)").await;
    peer.run("UPDATE t SET r = 9 WHERE id = 3").await;

    let step = peer
        .replica
        .collect_step(&mut peer.conn, 1)
        .await
        .counted()
        .unwrap();
    assert_eq!((step.rows, step.abandoned, step.more), (1, 0, true));
    assert_eq!(peer.int("SELECT r FROM t WHERE id = 6").await, 3);
}

/// Found by the intent ledger. A step used to restore the deleted target's local id,
/// causing a later step to send a reference the application never made.
#[tokio::test]
async fn a_greatest_value_reference_to_a_row_made_again_stays_null_in_steps() {
    let mut peer = greatest_value_reference().await;
    let original = peer.gid("t", 3).await;
    peer.run("DELETE FROM t WHERE id = 3").await;
    peer.run("INSERT INTO t (id, r) VALUES (3, NULL)").await;
    check_replacement(&mut peer, original, "t", "t", &["3:null", "6:null"]).await;
}

#[tokio::test]
async fn a_greatest_value_reference_stays_null_across_unrelated_marks_in_steps() {
    use fongo_sync_sqlite::core::{DELETED, Value};
    use fongo_sync_sqlite::{Collection, Registry};

    let schema = [
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, label TEXT)",
        "CREATE TABLE child (id INTEGER PRIMARY KEY, r INTEGER REFERENCES parent(id) ON DELETE SET NULL)",
    ];
    let registry = Registry::new(vec![
        Collection::minted("parent", "parent", "id").field("label"),
        with_greatest_value_reference("child", "parent"),
    ])
    .unwrap();
    let mut peer = steady_one(&schema, registry).await;
    peer.run("INSERT INTO parent VALUES (3, 'old')").await;
    peer.run("INSERT INTO child VALUES (6, 3)").await;
    peer.push(&mut Vec::new()).await;
    let original = peer.gid("parent", 3).await;

    peer.run("DELETE FROM parent WHERE id = 3").await;
    peer.run("INSERT INTO parent VALUES (7, 'first'), (8, 'second')")
        .await;
    peer.run("INSERT INTO parent VALUES (3, 'new')").await;
    let changes = check_replacement(&mut peer, original, "parent", "child", &["6:null"]).await;
    for id in [7, 8] {
        let gid = peer.gid("parent", id).await;
        assert!(changes.iter().any(|c| c.collection == "parent"
            && c.gid == gid
            && c.field == DELETED
            && c.value == Value::Int(0)));
    }
}

async fn check_replacement(
    peer: &mut support::peer::Peer,
    original: Gid,
    parent: &str,
    child: &str,
    expected: &[&str],
) -> Vec<Change> {
    use fongo_sync_sqlite::core::Value;

    let sql = format!("SELECT id || ':' || ifnull(r, 'null') FROM {child} ORDER BY id");
    let most = support::most_steps(&mut peer.conn).await;
    for n in 1..=most {
        let step = peer
            .replica
            .collect_step(&mut peer.conn, 1)
            .await
            .counted()
            .unwrap();
        assert_eq!(peer.lines(&sql).await, expected);
        if !step.more {
            break;
        }
        assert!(n < most, "collect did not finish in {most} steps");
    }
    let replacement = peer.gid(parent, 3).await;
    assert_ne!(replacement, original);
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    assert!(
        !outbox
            .changes
            .iter()
            .any(|c| c.field == "r" && c.value == Value::Ref(replacement))
    );
    outbox.changes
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
        sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
            .execute(&mut conn)
            .await
            .unwrap();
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

fn owned_members() -> Spec {
    let mut greatest = plain_field("f3", None);
    greatest.max = true;
    Spec {
        collections: vec![
            minted_collection("c0", vec![plain_field("f0", None)], vec![]),
            minted_collection(
                "c1",
                vec![
                    plain_field("f0", Some((0, true))),
                    plain_field("f1", None),
                    plain_field("f2", None),
                    greatest,
                ],
                vec![spec::IdSpec {
                    fields: vec![1],
                    unique_index: true,
                }],
            ),
        ],
        foreign_keys: true,
        focused: false,
    }
}

async fn merged_members() -> (Vec<Node>, Vec<Change>, Vec<Gid>) {
    let spec = owned_members();
    let clocks = Clocks::new(
        1,
        &[0, 1000, 2000].map(|skew| Setup {
            behaviour: Behaviour::Steady { every: 1 },
            skew,
        }),
    );
    let mut tally = Tally::default();
    let mut hub = Vec::new();
    let mut nodes = Vec::new();
    for i in 0..3 {
        let mut n = Node::new(clocks.connect(i).await, &spec).await.unwrap();
        n.book.node = i;
        n.install().await.unwrap();
        if i == 0 {
            n.run("INSERT INTO c0 VALUES (1, 1), (2, 2), (3, 3), (4, 4)")
                .await;
            n.push(&mut hub, None, &mut tally).await.unwrap();
        } else {
            n.pull(&hub, None, &mut tally).await.unwrap();
        }
        nodes.push(n);
    }
    // Each replica makes its own member before learning of the others.
    // Member 1 supplies f2, member 2 the maximum f3 and member 3 the owner.
    let mut members = Vec::new();
    for (i, n) in nodes.iter_mut().enumerate() {
        let fields = ["6, 1", "NULL, 9", "NULL, 3"][i];
        n.run(&format!(
            "INSERT INTO c1 SELECT 1, id, 5, {fields} FROM c0 WHERE f0 = {}",
            i + 1
        ))
        .await;
        let start = hub.len();
        n.push(&mut hub, None, &mut tally).await.unwrap();
        members.push(hub[start].gid);
    }
    exchange(&mut nodes, &mut hub, &mut tally).await.unwrap();
    (nodes, hub, members)
}

/// An edit goes to all three live members at one clock. An older maximum
/// can also reach the survivors in this batch, at its own clock.
#[tokio::test]
async fn the_ledger_distinguishes_a_split_edit_from_a_transferred_maximum() {
    use fongo_sync_sqlite::core::{DELETED, Value};

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Case {
        Valid,
        ValidWithOtherGroup,
        CopyClock,
        CopyValue,
        DeletionClock,
        OtherGroupClock,
        SplitEdit,
    }

    for case in [
        Case::Valid,
        Case::ValidWithOtherGroup,
        Case::SplitEdit,
        Case::CopyClock,
        Case::CopyValue,
        Case::OtherGroupClock,
        Case::DeletionClock,
    ] {
        let (mut nodes, hub, members) = merged_members().await;
        let n = &mut nodes[2];
        let split = case == Case::SplitEdit;
        let (field, value, owner) = if split { ("f2", 8, 1) } else { ("f3", 7, 2) };
        n.run(&format!("UPDATE c1 SET {field} = {value}")).await;
        n.run(&format!("DELETE FROM c0 WHERE f0 = {owner}")).await;
        let other = matches!(case, Case::ValidWithOtherGroup | Case::OtherGroupClock);
        if other {
            n.run("INSERT INTO c1 SELECT 20, id, 17, 13, 6 FROM c0 WHERE f0 = 3")
                .await;
        }
        n.book
            .before(&mut n.conn, &n.replica, &n.taken)
            .await
            .unwrap();
        n.replica.collect_reported(&mut n.conn).await.unwrap();
        let mut out = n
            .replica
            .outbox(&mut n.conn, u32::MAX)
            .await
            .unwrap()
            .changes;
        let edit = out
            .iter()
            .find(|c| c.field == field && c.value == Value::Int(value))
            .unwrap()
            .clone();
        assert!(hub.iter().all(|c| c.clock < edit.clock));
        // The unrelated row adds a creation marker and four fields.
        let expected = if split { 4 } else { 6 };
        assert_eq!(out.len(), expected + if other { 5 } else { 0 });
        // Tamper only with the ledger input. In the split case the ledger
        // selects the survivors' bundle, leaving the dying member's send unclaimed.
        for &gid in &members {
            let expected = Change {
                gid,
                ..edit.clone()
            };
            let ch = out.iter_mut().find(|c| **c == expected).unwrap();
            if split && gid != members[0] {
                ch.clock.counter += 1;
            }
        }
        if !split {
            let source = hub
                .iter()
                .find(|c| c.gid == members[1] && c.field == "f3")
                .unwrap();
            assert_eq!(source.value, Value::Int(9));
            for gid in [members[0], members[2]] {
                let copy = out
                    .iter_mut()
                    .find(|c| c.gid == gid && c.field == "f3" && c.clock == source.clock)
                    .unwrap();
                assert_eq!(copy.value, source.value);
                match case {
                    Case::CopyClock => copy.clock.counter += 1,
                    Case::CopyValue => copy.value = Value::Int(10),
                    _ => {}
                }
            }
            // Neither the owner's deletion nor another group's creation
            // can account for an extra score at that act's clock.
            if matches!(case, Case::DeletionClock | Case::OtherGroupClock) {
                let (collection, marker) = if other { ("c1", 0) } else { ("c0", 1) };
                let unrelated = out
                    .iter()
                    .find(|c| {
                        c.collection == collection
                            && c.field == DELETED
                            && c.value == Value::Int(marker)
                    })
                    .unwrap();
                assert!(!members.contains(&unrelated.gid));
                assert!(unrelated.clock > edit.clock);
                out.push(Change {
                    gid: members[2],
                    clock: unrelated.clock,
                    ..source.clone()
                });
            }
        }
        let verdict = n
            .book
            .sent(&mut n.conn, &n.replica, &n.taken, &out, hub.len())
            .await;
        if matches!(case, Case::Valid | Case::ValidWithOtherGroup) {
            verdict.unwrap();
        } else {
            let err = verdict.err().unwrap_or_else(|| panic!("accepted {case:?}"));
            assert!(err.contains("unattributed write"), "{case:?} {err}");
        }
    }
}

/// Losing the only holder of a maximum requires a copy on each survivor,
/// even if the application edited the score after deleting the owner.
#[tokio::test]
async fn the_ledger_distinguishes_missing_copies_from_an_already_held_maximum() {
    use fongo_sync_sqlite::core::Value;

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Case {
        Complete,
        MissingFirst,
        MissingLast,
        MissingBoth,
        AlreadyHeld,
        HigherEdit,
    }

    for case in [
        Case::Complete,
        Case::MissingFirst,
        Case::MissingLast,
        Case::MissingBoth,
        Case::AlreadyHeld,
        Case::HigherEdit,
    ] {
        let (mut nodes, mut hub, members) = merged_members().await;
        let mut tally = Tally::default();
        nodes[0]
            .run("INSERT INTO c1 SELECT 20, id, 17, 13, 6 FROM c0 WHERE f0 = 3")
            .await;
        nodes[0].push(&mut hub, None, &mut tally).await.unwrap();
        exchange(&mut nodes, &mut hub, &mut tally).await.unwrap();

        let source = hub
            .iter()
            .find(|c| c.gid == members[1] && c.field == "f3")
            .unwrap()
            .clone();
        assert_eq!(source.value, Value::Int(9));
        let copies = [members[0], members[2]].map(|gid| Change {
            gid,
            ..source.clone()
        });
        let n = &mut nodes[2];
        if case == Case::AlreadyHeld {
            // Deliver the winning write to just one survivor before the loss.
            hub.push(copies[0].clone());
            n.pull(&hub, None, &mut tally).await.unwrap();
        }
        let score = if case == Case::HigherEdit { 10 } else { 7 };
        n.run("DELETE FROM c0 WHERE f0 = 2").await;
        n.run(&format!("UPDATE c1 SET f3 = {score} WHERE f1 = 5"))
            .await;
        n.book
            .before(&mut n.conn, &n.replica, &n.taken)
            .await
            .unwrap();
        n.replica.collect_reported(&mut n.conn).await.unwrap();
        let mut out = n
            .replica
            .outbox(&mut n.conn, u32::MAX)
            .await
            .unwrap()
            .changes;
        let due = !matches!(case, Case::AlreadyHeld | Case::HigherEdit);
        assert_eq!(out.len(), if due { 6 } else { 4 }, "{case:?}");
        let edit = out
            .iter()
            .find(|c| c.field == "f3" && c.value == Value::Int(score))
            .unwrap()
            .clone();
        for &gid in &members {
            assert!(out.contains(&Change {
                gid,
                ..edit.clone()
            }));
        }
        for copy in &copies {
            assert_eq!(out.contains(copy), due, "{case:?}");
        }

        // Remove only the specified transfers from the ledger input.
        match case {
            Case::MissingFirst => out.retain(|c| c != &copies[0]),
            Case::MissingLast => out.retain(|c| c != &copies[1]),
            Case::MissingBoth => out.retain(|c| !copies.contains(c)),
            _ => {}
        }
        let verdict = n
            .book
            .sent(&mut n.conn, &n.replica, &n.taken, &out, hub.len())
            .await;
        if matches!(
            case,
            Case::MissingFirst | Case::MissingLast | Case::MissingBoth
        ) {
            let err = verdict.unwrap_err();
            assert!(err.contains("missing copy"), "{case:?} {err}");
        } else {
            verdict.unwrap_or_else(|e| panic!("{case:?} {e}"));
        }
    }
}

/// Two different members hold the winning fields. A step that loses either
/// owner must take the other pending loss into account before copying to any
/// survivor. An edit to the visible row competes with one of those writes.
/// Owner 4 is unrelated and can be collected separately.
#[tokio::test]
async fn bounded_owner_losses_send_only_the_copies_due_at_the_end() {
    use fongo_sync_sqlite::core::{DELETED, Value};

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Edit {
        Absent,
        BeforeLoss,
        AfterLoss,
    }

    // Add a spurious destination to the ledger input alone. The member
    // that just lost its owner must be excluded from a later edit.
    async fn reject_late_send(
        n: &mut Node,
        members: &[Gid],
        dead: Gid,
        sent: &[Change],
        hub_len: usize,
    ) {
        n.run("UPDATE c1 SET f2 = 10").await;
        n.book
            .before(&mut n.conn, &n.replica, &n.taken)
            .await
            .unwrap();
        n.replica.collect_reported(&mut n.conn).await.unwrap();
        let mut out = n
            .replica
            .outbox(&mut n.conn, u32::MAX)
            .await
            .unwrap()
            .changes;
        assert!(out.starts_with(sent));
        let later = &out[sent.len()..];
        assert_eq!(later.len(), 2);
        let clock = later[0].clock;
        assert!(sent.iter().all(|c| c.clock < clock));
        for &gid in members.iter().filter(|&&g| g != dead) {
            assert!(later.contains(&Change {
                collection: "c1".into(),
                gid,
                field: "f2".into(),
                value: Value::Int(10),
                clock,
            }));
        }
        out.push(Change {
            gid: dead,
            ..later[0].clone()
        });
        let err = n
            .book
            .sent(&mut n.conn, &n.replica, &n.taken, &out, hub_len)
            .await
            .unwrap_err();
        assert!(
            err.contains("a member of its group that is not live"),
            "{err}"
        );
    }

    async fn collect(losses: &[usize], edit: Edit, bounded: bool) -> Vec<Change> {
        let editing = edit != Edit::Absent;
        let (mut nodes, hub, members) = merged_members().await;
        // A copy must match its source exactly, except for the destination.
        let mut due = Vec::new();
        for (owner, field) in [(1, "f2"), (2, "f3")] {
            // An edit on the survivors supersedes the old f2, never the maximum f3.
            if !losses.contains(&owner) || (field == "f2" && editing) {
                continue;
            }
            let source = hub
                .iter()
                .find(|c| c.gid == members[owner - 1] && c.field == field)
                .unwrap();
            for (i, &gid) in members.iter().enumerate() {
                if !losses.contains(&(i + 1)) {
                    due.push(Change {
                        gid,
                        ..source.clone()
                    });
                }
            }
        }
        let parents: Vec<_> = losses
            .iter()
            .map(|&owner| {
                hub.iter()
                    .find(|c| {
                        c.collection == "c0"
                            && c.field == "f0"
                            && c.value == Value::Int(owner as i64)
                    })
                    .unwrap()
                    .gid
            })
            .collect();

        let n = &mut nodes[2];
        let related = losses.iter().position(|&owner| owner != 4).unwrap();
        let update = "UPDATE c1 SET f2 = 8";
        for owner in losses {
            if *owner != 4 && edit == Edit::BeforeLoss {
                n.run(update).await;
            }
            n.run(&format!("DELETE FROM c0 WHERE f0 = {owner}")).await;
            if *owner != 4 && edit == Edit::AfterLoss {
                n.run(update).await;
            }
        }
        // Observe the ledger only at the two ends of the loop, as Node::push does.
        n.book
            .before(&mut n.conn, &n.replica, &n.taken)
            .await
            .unwrap();
        let mut taken = 0;
        let mut sent = Vec::new();
        let total = losses.len() + usize::from(editing);
        while taken < total {
            let step = if bounded {
                n.replica.collect_step(&mut n.conn, 1).await.unwrap()
            } else {
                n.replica.collect_reported(&mut n.conn).await.unwrap()
            };
            let out = n
                .replica
                .outbox(&mut n.conn, u32::MAX)
                .await
                .unwrap()
                .changes;
            assert!(step.rows > 0);
            assert_eq!(sent.len() + step.produced, out.len());
            assert!(out.starts_with(&sent));
            if bounded && losses.len() == 2 && taken == 0 && (!editing || related == 1) {
                assert_eq!(step.rows, 1, "control must expose an intermediate outbox");
            }
            taken += step.rows;
            assert_eq!(step.more, taken < total);
            // The edit and the related loss commit together. All members live
            // at the start receive the edit at one fresh clock.
            let edited = editing && taken > related;
            if edited {
                assert!(taken >= related + 2, "{losses:?} split from {edit:?}");
                let change = out.iter().find(|c| c.field == "f2").unwrap();
                assert_eq!(change.collection, "c1");
                assert_eq!(change.value, Value::Int(8));
                assert!(hub.iter().all(|c| c.clock < change.clock));
                for &gid in &members {
                    assert!(out.contains(&Change {
                        gid,
                        ..change.clone()
                    }));
                }
                let loss = out.iter().find(|c| c.gid == parents[related]).unwrap();
                assert!(match edit {
                    Edit::BeforeLoss => change.clock < loss.clock,
                    Edit::AfterLoss => change.clock > loss.clock,
                    Edit::Absent => unreachable!(),
                });
            }
            // In deletion-only histories the two related losses also commit together.
            let prefix = &losses[..taken - usize::from(edited)];
            if losses.len() == 3 {
                assert_eq!(
                    prefix.contains(&1),
                    prefix.contains(&2),
                    "{losses:?} split at {prefix:?}"
                );
            }
            let copies = if prefix == [4] { &[][..] } else { &due[..] };
            assert_eq!(
                out.len(),
                prefix.len() + copies.len() + if edited { members.len() } else { 0 },
                "{losses:?} after {prefix:?}: {out:?}"
            );
            for gid in &parents[..prefix.len()] {
                assert!(out.iter().any(|c| c.collection == "c0"
                    && c.gid == *gid
                    && c.field == DELETED
                    && c.value == Value::Int(1)));
            }
            for ch in copies {
                assert!(
                    out.contains(ch),
                    "{losses:?} after {prefix:?} missing {ch:?}: {out:?}"
                );
            }
            sent = out;
        }
        assert_eq!(taken, total);
        n.book
            .sent(&mut n.conn, &n.replica, &n.taken, &sent, hub.len())
            .await
            .unwrap();
        let schema = n.replica.registry().model_schema();
        let rows: Vec<(i64, i64, i64)> =
            sqlx::query_as("SELECT c0.f0, c1.f2, c1.f3 FROM c1 JOIN c0 ON c0.id = c1.f0")
                .fetch_all(&mut n.conn)
                .await
                .unwrap();
        assert_eq!(rows, [(3, if editing { 8 } else { 6 }, 9)]);
        let acts: Vec<_> = nodes
            .iter()
            .flat_map(|n| n.book.entries.iter().cloned())
            .collect();
        let predicted = ledger::transfers(&schema, &acts, [&nodes[2].book]);
        assert_eq!(
            predicted.iter().map(|e| e.row.len()).sum::<usize>(),
            due.len()
        );
        for ch in &due {
            assert!(
                predicted.iter().any(|e| e.gid == ch.gid
                    && e.clock == ch.clock
                    && e.row.get(&ch.field) == Some(&ledger::Cell::Plain(ch.value.clone()))),
                "{losses:?} ledger missed {ch:?}: {predicted:?}"
            );
        }
        if editing {
            let dead = members[losses[related] - 1];
            reject_late_send(&mut nodes[2], &members, dead, &sent, hub.len()).await;
        }
        sent.sort_by_key(|ch| (ch.gid, ch.field.clone()));
        sent
    }
    // Two controls, then all six orders with both related owners removed.
    for losses in [
        &[1, 4][..],
        &[2, 4],
        &[1, 2, 4],
        &[2, 1, 4],
        &[1, 4, 2],
        &[2, 4, 1],
        &[4, 1, 2],
        &[4, 2, 1],
    ] {
        assert_eq!(
            collect(losses, Edit::Absent, false).await,
            collect(losses, Edit::Absent, true).await,
            "{losses:?}"
        );
    }
    for losses in [&[1, 4], &[2, 4], &[4, 1], &[4, 2]] {
        for edit in [Edit::BeforeLoss, Edit::AfterLoss] {
            assert_eq!(
                collect(losses, edit, false).await,
                collect(losses, edit, true).await,
                "{losses:?} {edit:?}"
            );
        }
    }
}

/// Two rows share an identity. The first is the only one with a value in f2 and holds the
/// greatest f3. The second supplies the owner the merged row shows. Losing the first owner
/// preserves both values on the survivor. A direct deletion first prevents the transfer,
/// but a later deletion cannot retract it, even when the same pull collects the owner loss.
#[tokio::test]
async fn the_ledger_distinguishes_owner_loss_from_deletion_in_a_merged_group() {
    let spec = owned_members();
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Order {
        DirectOnly,
        OwnerOnly,
        OwnerFirst,
        DirectFirst,
        SameBatch,
        PassAgain,
        CollectBeforeApply,
    }
    use Order::*;
    for order in [
        DirectOnly,
        OwnerOnly,
        OwnerFirst,
        DirectFirst,
        SameBatch,
        PassAgain,
        CollectBeforeApply,
    ] {
        let steady = Setup {
            behaviour: Behaviour::Steady { every: 1 },
            skew: 0,
        };
        let clocks = Clocks::new(
            1,
            &[
                steady,
                Setup {
                    skew: 1000,
                    ..steady
                },
            ],
        );
        let mut tally = Tally::default();
        let mut a = Node::new(clocks.connect(0).await, &spec).await.unwrap();
        let mut b = Node::new(clocks.connect(1).await, &spec).await.unwrap();
        b.book.node = 1;
        a.install().await.unwrap();
        b.install().await.unwrap();
        let mut hub = Vec::new();
        a.run("INSERT INTO c0 VALUES (1, 1), (2, 2)").await;
        a.push(&mut hub, None, &mut tally).await.unwrap();
        b.pull(&hub, None, &mut tally).await.unwrap();
        a.run("INSERT INTO c1 VALUES (1, 1, 5, 6, 9)").await;
        a.push(&mut hub, None, &mut tally).await.unwrap();
        b.run("INSERT INTO c1 SELECT 7, id, 5, NULL, 3 FROM c0 WHERE f0 = 2")
            .await;
        b.pull(&hub, None, &mut tally).await.unwrap();
        let mut due: Vec<_> = hub
            .iter()
            .filter(|ch| ch.collection == "c1" && matches!(ch.field.as_str(), "f2" | "f3"))
            .cloned()
            .collect();
        assert_eq!(due.len(), 2);
        b.push(&mut hub, None, &mut tally).await.unwrap();
        let survivor = b
            .book
            .entries
            .iter()
            .find(|e| e.collection == "c1" && e.act == ledger::Act::Made)
            .unwrap()
            .gid;
        let start = hub.len();
        let lends = matches!(
            order,
            OwnerOnly | OwnerFirst | CollectBeforeApply | PassAgain
        );
        // A still knows only its own member. B already sees the merged row.
        if lends {
            b.run("DELETE FROM c0 WHERE f0 = 1").await;
            if order != CollectBeforeApply {
                b.push(&mut hub, None, &mut tally).await.unwrap();
            }
        }
        if order != OwnerOnly {
            a.run("DELETE FROM c1").await;
            if order == SameBatch {
                a.run("DELETE FROM c0 WHERE f0 = 1").await;
            }
            a.push(&mut hub, None, &mut tally).await.unwrap();
            b.pull(&hub, None, &mut tally).await.unwrap();
        }
        if order == DirectFirst {
            b.run("DELETE FROM c0 WHERE f0 = 1").await;
        }
        b.push(&mut hub, None, &mut tally).await.unwrap();
        // Compare every child field after the merge, including its original clock.
        if !lends {
            due.clear();
        }
        for ch in &mut due {
            ch.gid = survivor;
        }
        let mut sent: Vec<_> = hub[start..]
            .iter()
            .filter(|ch| ch.collection == "c1" && ch.field != fongo_sync_sqlite::core::DELETED)
            .cloned()
            .collect();
        due.sort_by_key(|ch| ch.field.clone());
        sent.sort_by_key(|ch| ch.field.clone());
        assert_eq!(sent, due, "{order:?}");
        if order == PassAgain {
            // A makes a third member before seeing the second. It receives the
            // copies on the second, then itself kills the second member's owner.
            // The third member must supply the shown owner, or deleting the
            // second owner would cascade to the application row itself.
            clocks.set(
                0,
                hub.iter().map(|ch| ch.clock.wall_ms).max().unwrap() as i64 + 1,
            );
            a.run("INSERT INTO c0 VALUES (3, 3)").await;
            a.run("INSERT INTO c1 VALUES (3, 3, 5, NULL, 1)").await;
            a.push(&mut hub, None, &mut tally).await.unwrap();
            let third = a
                .book
                .entries
                .iter()
                .rev()
                .find(|e| e.collection == "c1" && e.act == ledger::Act::Made)
                .unwrap()
                .gid;
            a.pull(&hub, None, &mut tally).await.unwrap();
            let start = hub.len();
            a.run("DELETE FROM c0 WHERE f0 = 2").await;
            a.push(&mut hub, None, &mut tally).await.unwrap();

            // Check before B has any opportunity to generate the same copies.
            let schema = a.replica.registry().model_schema();
            let acts = [a.book.entries.clone(), b.book.entries.clone()].concat();
            let copies = ledger::transfers(&schema, &acts, [&a.book, &b.book]);
            for ch in &due {
                assert!(hub[start..].contains(&Change {
                    gid: third,
                    ..ch.clone()
                }));
                assert!(
                    copies.iter().any(|e| e.gid == third
                        && e.clock == ch.clock
                        && e.row.get(&ch.field) == Some(&ledger::Cell::Plain(ch.value.clone()))),
                    "missing {ch:?} on {third:?}: {copies:?}"
                );
            }
        }
        let mut nodes = [a, b];
        exchange(&mut nodes, &mut hub, &mut tally).await.unwrap();
        for n in &mut nodes {
            let got: Vec<(i64, Option<i64>, i64)> =
                sqlx::query_as("SELECT c0.f0, c1.f2, c1.f3 FROM c1 JOIN c0 ON c0.id = c1.f0")
                    .fetch_all(&mut n.conn)
                    .await
                    .unwrap();
            let want = match order {
                PassAgain => (3, Some(6), 9),
                _ if lends => (2, Some(6), 9),
                _ => (2, None, 3),
            };
            assert_eq!(got, [want], "{order:?}");
        }
        intent(&mut nodes, &mut tally).await.unwrap();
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
/// time 0, but with the number of a write, which no found row has, so it is dated as an edit,
/// after the other replica's write it follows (clocks at or before the epoch are still kept out
/// of the drawn cases, `clock::BEFORE_EPOCH`).
#[tokio::test]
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

/// The two writes of the test above in one millisecond: the capture triggers number each write,
/// so a collect dates them in the order written, not by collection and key.
#[tokio::test]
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
/// clock set back between them: the later write is stamped with the earlier time, but numbered
/// after the other, so a collect dates it after.
#[tokio::test]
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

/// A natural key is a reference. Once its parents merge, inserting a new row
/// at the same local key can derive a different gid from the canonical parent.
#[tokio::test]
async fn replacing_a_natural_row_after_its_parents_merge() {
    use fongo_sync_sqlite::core::{DELETED, Value};
    let mut parent = plain_field("f0", Some((0, false)));
    parent.not_null = true;
    let mut child = minted_collection("c1", vec![parent, plain_field("f1", None)], vec![]);
    child.key = spec::KeySpec::Natural(vec![0]);
    let spec = Spec {
        collections: vec![
            minted_collection(
                "c0",
                vec![plain_field("f0", None)],
                vec![spec::IdSpec {
                    fields: vec![0],
                    unique_index: true,
                }],
            ),
            child,
        ],
        foreign_keys: true,
        focused: false,
    };
    let steady = Setup {
        behaviour: Behaviour::Steady { every: 1 },
        skew: 0,
    };
    let mut order = std::collections::BTreeSet::new();
    for known in [false, true] {
        for seed in 1..=4 {
            let clocks = Clocks::new(seed, &[steady, steady]);
            let mut tally = Tally::default();
            let mut hub = Vec::new();
            let mut nodes = Vec::new();
            for i in 0..2 {
                let mut n = Node::new(clocks.connect(i).await, &spec).await.unwrap();
                n.book.node = i;
                n.install().await.unwrap();
                n.run("INSERT INTO c0 VALUES (1, 5)").await;
                n.push(&mut hub, None, &mut tally).await.unwrap();
                nodes.push(n);
            }
            nodes.sort_by_key(|n| n.book.entries[0].gid);
            let [a, b] = nodes.as_mut_slice() else {
                unreachable!()
            };
            b.run("INSERT INTO c1 VALUES (1, 6)").await;
            b.push(&mut hub, None, &mut tally).await.unwrap();
            let old = hub.iter().find(|ch| ch.collection == "c1").unwrap().gid;
            // The smaller parent determines the new key. In one history its
            // child already exists, so the replacement must explicitly clear f1.
            if known {
                a.run("INSERT INTO c1 VALUES (1, 7)").await;
                a.push(&mut hub, None, &mut tally).await.unwrap();
            }
            b.pull(&hub, None, &mut tally).await.unwrap();
            b.run("DELETE FROM c1").await;
            b.run("INSERT INTO c1 SELECT id, NULL FROM c0").await;
            let start = hub.len();
            b.push(&mut hub, None, &mut tally).await.unwrap();
            let sent = &hub[start..];
            let made = sent
                .iter()
                .find(|ch| {
                    ch.collection == "c1" && ch.field == DELETED && ch.value == Value::Int(0)
                })
                .unwrap();
            assert_ne!(made.gid, old, "{sent:?}");
            order.insert((known, made.gid < old));
            assert_eq!(
                sent.iter().any(|ch| ch.gid == made.gid
                    && ch.field == "f1"
                    && ch.value == Value::Null
                    && ch.clock == made.clock),
                known
            );
            assert!(sent.iter().any(|ch| ch.gid == old
                && ch.field == DELETED
                && ch.value == Value::Int(1)
                && ch.clock == made.clock));
            exchange(&mut nodes, &mut hub, &mut tally).await.unwrap();
            for n in &mut nodes {
                let values: Vec<Option<i64>> = sqlx::query_scalar("SELECT f1 FROM c1")
                    .fetch_all(&mut n.conn)
                    .await
                    .unwrap();
                assert_eq!(values, [None]);
            }
            intent(&mut nodes, &mut tally).await.unwrap();
        }
    }
    assert_eq!(
        order.len(),
        4,
        "both canonical members for both new and known keys"
    );
}
