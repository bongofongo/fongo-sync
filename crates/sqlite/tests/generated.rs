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
//!
//! Every case is a function of one seed. `GEN_SEED` sets it (the default is fixed, so the normal
//! check repeats itself) and `GEN_CASES` the number of cases of each test that touches a
//! database.

mod drawn;
mod support;

use std::sync::Mutex;

use drawn::clock::{self, Behaviour, Clocks, Setup};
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
        prop::collection::vec(ops::arb_write(), 0..12),
        prop::collection::vec(ops::arb_op(1), 0..150),
    );
    let outcome = drawn::runner(drawn::cases(24)).run(&draws, |(spec, seed, found, script)| {
        let mut tally = Tally::default();
        let result = runtime.block_on(one_replica(&spec, seed, &found, &script, &mut tally));
        prop_assert!(result.is_ok(), "{}", result.unwrap_err());
        total.lock().unwrap().add(&tally);
        Ok(())
    });
    if let Err(e) = outcome {
        panic!("{e}");
    }
    let total = total.into_inner().unwrap();
    println!("{total}");
    if let Err(e) = total.floors(
        DONE_PER_CASES,
        DONE_SHARE,
        &[
            "a step left more",
            "a collect aliased",
            "a transaction committed",
            "a greatest-value field was read across members",
        ],
    ) {
        panic!("{e}");
    }
}

async fn one_replica(
    spec: &Spec,
    seed: u64,
    found: &[Write],
    script: &[Op],
    tally: &mut Tally,
) -> Result<(), String> {
    let world = World::new(seed);
    let mut node = Node::new(world.connect(0).await, spec).await?;
    tally.case(&ops::possible(spec));
    for w in found {
        node.write(spec, w, tally).await?;
    }
    node.install()
        .await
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
    node.writes.kept(node.replica.registry(), &node.taken)
}

#[test]
fn two_replicas_on_clocks_of_their_own_match_the_model() {
    let runtime = drawn::runtime();
    let total = Mutex::new(Tally::default());
    let draws = (
        spec::arb_spec(Profile { replicas: 2 }),
        any::<u64>(),
        clock::arb_setups(2),
        prop::collection::vec((0..2usize, ops::arb_op(2)), 0..120),
    );
    let outcome = drawn::runner(drawn::cases(24)).run(&draws, |(spec, seed, setups, script)| {
        let mut tally = Tally::default();
        let result = runtime.block_on(two_replicas(&spec, seed, &setups, &script, &mut tally));
        prop_assert!(result.is_ok(), "{}", result.unwrap_err());
        total.lock().unwrap().add(&tally);
        Ok(())
    });
    if let Err(e) = outcome {
        panic!("{e}");
    }
    let total = total.into_inner().unwrap();
    println!("{total}");
    if let Err(e) = total.floors(
        DONE_PER_CASES,
        DONE_SHARE,
        &[
            "an apply removed a row",
            "a collect aliased",
            "a clock ran back",
            "a clock passed the last millisecond",
            "a greatest-value field was read across members",
        ],
    ) {
        panic!("{e}");
    }
}

async fn two_replicas(
    spec: &Spec,
    seed: u64,
    setups: &[Setup],
    script: &[(usize, Op)],
    tally: &mut Tally,
) -> Result<(), String> {
    let clocks = Clocks::new(seed, setups);
    let mut nodes = Vec::new();
    for n in 0..setups.len() {
        let mut node = Node::new(clocks.connect(n).await, spec).await?;
        node.install()
            .await
            .map_err(|e| format!("installing {n}: {e}"))?;
        nodes.push(node);
    }
    tally.case(&ops::possible(spec));
    let mut hub = Vec::new();
    for (i, (who, op)) in script.iter().enumerate() {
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
        node.writes
            .kept(node.replica.registry(), &hub)
            .map_err(|e| format!("replica {n}: {e}"))?;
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
    assert_eq!(end[0], clock::WALL_MAX - 49);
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
