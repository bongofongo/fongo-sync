//! The SQLite adapter over schemas and registries drawn per case, rather than one written by hand.
//! Each case draws a structured spec of tables and collections, which proptest shrinks feature by
//! feature, and renders it as SQL DDL, as a kernel `Registry` and, through
//! `Registry::model_schema`, as the model's schema.
//!
//! - What `Registry::new`, `Schema::check` and `install` refuse is predicted from the spec alone,
//!   and the prediction must be exact; a spec broken in one way must be refused with
//!   `Error::Registry` and leave none of the kernel's tables behind.
//!
//! Every case is a function of one seed. `GEN_SEED` sets it (the default is fixed, so the normal
//! check repeats itself) and `GEN_CASES` the number of cases of each test that touches a
//! database.

mod drawn;
mod support;

use drawn::render;
use drawn::spec::{self, Mistake, Profile, Spec, Stage};
use fongo_sync_sqlite::{Error, Replica};
use proptest::prelude::*;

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
