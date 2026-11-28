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
