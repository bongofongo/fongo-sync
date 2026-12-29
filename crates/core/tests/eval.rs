mod common;

use common::{
    Counting, Rng, arb_case, arb_random_case, dense_changes, gid, mentioned, nested_schema,
    random_schema, same_row,
};
use std::collections::BTreeMap;

use fongo_sync_core::eval::{Evaluator, Limits, Target, Undetermined};
use fongo_sync_core::model::{ALIAS, Collection, Merge as Merged, Schema, View, merge, view};
use fongo_sync_core::source::{Source, Store};
use fongo_sync_core::{Change, DELETED, Gid, Hlc, Strategy as Merge, Value, wins};
use proptest::prelude::*;

fn store(schema: &Schema, changes: &[Change]) -> Store {
    let mut store = Store::default();
    for c in changes {
        store.merge(schema, c);
    }
    store
}

/// `Session::origin`'s `made` and `fields`.
type Origin = (Option<Hlc>, BTreeMap<String, Hlc>);

/// Where the group `canonical` came from, read off the model: the earliest making among its live
/// members, and for each field the clock of the write `model::view` shows.
fn origin(schema: &Schema, merged: &Merged, collection: &str, canonical: Gid) -> Option<Origin> {
    let c = schema.collection(collection)?;
    let live: Vec<_> = merged
        .entities
        .values()
        .filter(|e| e.collection == collection && e.canonical == canonical && e.live)
        .collect();
    if live.is_empty() {
        return None;
    }
    let made: Vec<Option<Hlc>> = live
        .iter()
        .map(|e| match e.registers.get(DELETED) {
            Some((Value::Int(0), k)) => Some(*k),
            _ => None,
        })
        .collect();
    let made = made
        .iter()
        .copied()
        .collect::<Option<Vec<Hlc>>>()
        .and_then(|all| all.into_iter().min());
    let mut fields = BTreeMap::new();
    for f in &c.fields {
        let clock = match c.together.iter().find(|s| s.contains(&f.name)) {
            Some(set) => live
                .iter()
                .flat_map(|e| set.iter().filter_map(|g| e.registers.get(g)))
                .map(|(_, k)| *k)
                .max(),
            None => {
                let mut best: Option<&(Value, Hlc)> = None;
                for e in &live {
                    if let Some(entry) = e.registers.get(&f.name)
                        && wins(f.strategy, best.map(|(v, k)| (v, k)), &entry.0, &entry.1)
                    {
                        best = Some(entry);
                    }
                }
                best.map(|(_, k)| *k)
            }
        };
        if let Some(clock) = clock {
            fields.insert(f.name.clone(), clock);
        }
    }
    Some((made, fields))
}

/// Asks about every mentioned gid in every collection, in one session, and checks each answer
/// against `model::view` and against a fresh session.
fn agrees(schema: &Schema, changes: &[Change]) -> Result<(), TestCaseError> {
    let expected = view(schema, changes);
    let merged = merge(schema, changes);
    let store = store(schema, changes);
    let ev = Evaluator::new(schema).unwrap();
    let mut session = ev.session(&store);
    let mut shown = View::default();
    for c in &schema.collections {
        for g in mentioned(schema, changes) {
            let t = session.target(&c.name, g).expect("within limits");
            prop_assert_eq!(&t, &ev.target(&store, &c.name, g).unwrap());
            if t.members.is_empty() {
                prop_assert_eq!(expected.row(&c.name, g), None);
                continue;
            }
            prop_assert!(t.members.contains(&g));
            prop_assert_eq!(t.canonical, t.members[0]);
            prop_assert_eq!(
                session
                    .origin(&c.name, g)
                    .unwrap()
                    .map(|o| (o.made, o.fields)),
                origin(schema, &merged, &c.name, t.canonical)
            );
            prop_assert!(t.live.iter().all(|m| t.members.contains(m)));
            match &t.row {
                Some(row) => {
                    let want = expected.row(&c.name, t.canonical);
                    prop_assert!(same_row(want, Some(row)), "{:?} != {:?}", want, row);
                    shown.insert(&c.name, t.canonical, row.clone());
                }
                None => prop_assert_eq!(expected.row(&c.name, t.canonical), None),
            }
        }
    }
    prop_assert_eq!(shown, expected);
    Ok(())
}

proptest! {
    #![proptest_config(common::config(3000))]

    #[test]
    fn the_evaluator_shows_what_the_model_shows((schema, changes) in arb_case(0..60)) {
        agrees(&schema, &changes)?;
    }

    #[test]
    fn the_evaluator_shows_what_the_model_shows_over_random_schemas(
        (schema, changes) in arb_random_case(80)
    ) {
        agrees(&schema, &changes)?;
    }

    #[test]
    fn an_answer_does_not_depend_on_what_the_session_was_asked_before(seed in any::<u64>()) {
        let mut rng = Rng(seed | 1);
        let schema = if rng.one_in(2) { nested_schema(&mut rng) } else { random_schema(&mut rng) };
        let n = 300 + rng.below(200);
        let changes = dense_changes(&mut rng, &schema, 2, n);
        let store = store(&schema, &changes);
        let expected = view(&schema, &changes);
        let ev = Evaluator::new(&schema).unwrap();
        let mut questions: Vec<(String, Gid)> = Vec::new();
        for c in &schema.collections {
            for g in mentioned(&schema, &changes) {
                questions.push((c.name.clone(), g));
            }
        }
        for i in (1..questions.len()).rev() {
            questions.swap(i, rng.below(i + 1));
        }
        let mut shared = ev.session(&store);
        for (c, g) in &questions {
            let alone = ev.target(&store, c, *g).expect("within limits");
            prop_assert_eq!(&shared.target(c, *g).expect("within limits"), &alone);
            if alone.canonical == *g {
                let want = expected.row(c, *g);
                prop_assert!(same_row(alone.row.as_ref(), want), "{:?} != {:?}", alone.row, want);
            }
        }
    }

    #[test]
    fn an_answer_under_tight_limits_does_not_depend_on_what_was_asked_before(
        (schema, changes) in arb_case(0..40),
        region in 1usize..12,
        key_combinations in 0usize..3,
        lookups in 0usize..12,
        order in any::<u64>(),
    ) {
        let store = store(&schema, &changes);
        let ev = Evaluator::new(&schema).unwrap().with_limits(Limits { region, key_combinations, lookups });
        let mut questions: Vec<(String, Gid)> = Vec::new();
        for c in &schema.collections {
            for g in mentioned(&schema, &changes) {
                questions.push((c.name.clone(), g));
            }
        }
        let n = questions.len();
        for i in 0..n {
            let j = (order.wrapping_mul(i as u64 + 1) % n as u64) as usize;
            questions.swap(i, j);
        }
        let mut shared = ev.session(&store);
        let full = Evaluator::new(&schema).unwrap();
        for (c, g) in &questions {
            let alone = ev.target(&store, c, *g);
            prop_assert_eq!(&shared.target(c, *g), &alone);
            if let Ok(t) = alone {
                prop_assert_eq!(t, full.target(&store, c, *g).unwrap());
            }
        }
    }
}

fn at(wall_ms: u64) -> Hlc {
    Hlc {
        wall_ms,
        counter: 0,
        node: gid(0),
    }
}

fn change(collection: &str, gid: Gid, field: &str, value: Value, wall_ms: u64) -> Change {
    Change {
        collection: collection.into(),
        gid,
        field: field.into(),
        value,
        clock: at(wall_ms),
    }
}

fn wide(n: u32) -> Gid {
    let mut bytes = [0u8; 16];
    bytes[12..].copy_from_slice(&n.to_be_bytes());
    Gid(bytes)
}

fn things() -> Schema {
    Schema::new(vec![
        Collection::minted("things").plain("name", Merge::Lww),
        Collection::minted("bits")
            .plain("name", Merge::Lww)
            .owner("thing", "things"),
    ])
}

/// Whichever part of two targets differs, they are not equal, or a change to it alone would
/// go unseen.
#[test]
fn targets_are_equal_only_where_every_part_is() {
    let target = Target {
        collection: "things".into(),
        canonical: gid(1),
        members: vec![gid(1), gid(2)],
        live: vec![gid(1)],
        row: Some([("name".to_string(), Value::Int(1))].into()),
    };
    assert_eq!(target, target.clone());
    let differ: [fn(&mut Target); 5] = [
        |t| t.collection = "bits".into(),
        |t| t.canonical = gid(2),
        |t| t.members = vec![gid(1)],
        |t| t.live = vec![gid(2)],
        |t| t.row = None,
    ];
    for (i, change) in differ.into_iter().enumerate() {
        let mut other = target.clone();
        change(&mut other);
        assert_ne!(target, other, "part {i}");
    }
}

/// Only the new edit moves. In particular an unrelated old value on the
/// dead member must not be replayed, even when it beats the survivor's.
#[test]
fn a_late_write_moves_once_only_from_a_member_dead_through_its_owner() {
    let schema = Schema::new(vec![
        Collection::minted("things").plain("name", Merge::Lww),
        Collection::minted("bits")
            .owner("thing", "things")
            .plain("name", Merge::Lww)
            .plain("score", Merge::Max)
            .plain("x", Merge::Lww)
            .plain("y", Merge::Lww)
            .together(&["x", "y"]),
    ]);
    let ev = Evaluator::new(&schema).unwrap();
    let lost = wide(1);
    let kept = wide(2);
    let owner = wide(3);
    let mut before = store(
        &schema,
        &[
            change("things", owner, DELETED, Value::Int(1), 5),
            change("bits", lost, "thing", Value::Ref(owner), 1),
            change("bits", lost, "name", Value::Int(99), 3),
            change("bits", lost, ALIAS, Value::Ref(kept), 2),
            change("bits", kept, "name", Value::Int(1), 1),
            change("bits", kept, "score", Value::Int(10), 2),
        ],
    );
    let edit = |gid| {
        [
            change("bits", gid, "score", Value::Int(20), 4),
            change("bits", gid, "x", Value::Int(7), 6),
            change("bits", gid, "y", Value::Int(8), 6),
        ]
    };
    let incoming = edit(lost);
    assert!(ev.affected(&before, &incoming).unwrap().is_empty());
    assert_eq!(ev.rehomed(&before, &incoming).moved, edit(kept));
    let lower = change("bits", lost, "score", Value::Int(9), 7);
    assert!(ev.rehomed(&before, &[lower]).moved.is_empty());

    let mut deleted = incoming.to_vec();
    deleted.push(change("bits", lost, DELETED, Value::Int(1), 8));
    assert!(ev.rehomed(&before, &deleted).moved.is_empty());
    for c in &incoming {
        before.merge(&schema, c);
    }
    assert!(ev.rehomed(&before, &incoming).moved.is_empty());
}

/// Two databases writing as one node, as a copied file does, give two values one clock. A batch
/// that brings the greater to a member as it loses its owner moves that one, whether or not the
/// lesser was there to move before it.
#[test]
fn of_two_values_at_one_clock_a_dying_member_moves_the_greater() {
    let schema = Schema::new(vec![
        Collection::minted("things").plain("name", Merge::Lww),
        Collection::minted("bits")
            .owner("thing", "things")
            .plain("name", Merge::Lww)
            .plain("x", Merge::Lww)
            .plain("y", Merge::Lww)
            .together(&["x", "y"]),
    ]);
    let ev = Evaluator::new(&schema).unwrap();
    let (owner, lost, kept) = (wide(1), wide(2), wide(3));
    let name = |gid, value| change("bits", gid, "name", Value::Int(value), 5);
    let set = |gid, value| {
        [
            change("bits", gid, "x", Value::Int(value), 5),
            change("bits", gid, "y", Value::Int(-value), 5),
        ]
    };
    for (held, brought) in [(1, 2), (2, 1)] {
        let mut before = store(
            &schema,
            &[
                change("things", owner, DELETED, Value::Int(0), 1),
                change("bits", lost, "thing", Value::Ref(owner), 1),
                change("bits", lost, ALIAS, Value::Ref(kept), 2),
                change("bits", kept, DELETED, Value::Int(0), 1),
                name(lost, held),
            ],
        );
        for c in set(lost, held) {
            before.merge(&schema, &c);
        }
        let mut batch = vec![
            name(lost, brought),
            change("things", owner, DELETED, Value::Int(1), 6),
        ];
        batch.extend(set(lost, brought));
        let moved = ev.rehomed(&before, &batch).moved;
        for c in batch.iter().chain(&moved) {
            before.merge(&schema, c);
        }
        let entries = before.entries("bits", kept);
        for (field, greater) in [("name", 2), ("x", 2), ("y", -1)] {
            let entry = entries.iter().find(|e| e.field == field).unwrap();
            assert_eq!(
                entry.value,
                Value::Int(greater),
                "{field}, {held} then {brought}: {moved:?}"
            );
        }
        assert!(ev.rehomed(&before, &batch).moved.is_empty());
    }
}

fn grouped_bits() -> Schema {
    Schema::new(vec![
        Collection::minted("things").plain("name", Merge::Lww),
        Collection::minted("bits")
            .owner("thing", "things")
            .plain("x", Merge::Lww)
            .plain("y", Merge::Lww)
            .together(&["x", "y"]),
    ])
}

#[test]
fn a_split_edit_survives_every_batching_of_an_alias_and_two_owner_deletions() {
    let schema = grouped_bits();
    let ev = Evaluator::new(&schema).unwrap();
    let (a, b, first, second, kept) = (wide(1), wide(2), wide(3), wide(4), wide(5));
    let initial = [
        change("things", a, DELETED, Value::Int(0), 1),
        change("things", b, DELETED, Value::Int(0), 1),
        change("bits", first, "thing", Value::Ref(a), 1),
        change("bits", second, "thing", Value::Ref(b), 1),
        change("bits", first, ALIAS, Value::Ref(second), 2),
        change("bits", kept, "y", Value::Int(9), 2),
    ];
    let x = |gid| change("bits", gid, "x", Value::Null, 5);
    let y = |gid| change("bits", gid, "y", Value::Int(7), 5);
    for full in [first, second] {
        let events = [
            change("bits", second, ALIAS, Value::Ref(kept), 3),
            x(first),
            x(second),
            y(full),
            change("things", a, DELETED, Value::Int(1), 6),
            change("things", b, DELETED, Value::Int(1), 7),
        ];
        // Assign each event to a round. Skip gaps so every ordered
        // partition is checked once, including all singleton rounds.
        let mut checked = 0;
        let n = events.len();
        for mut code in 0..n.pow(n as u32) {
            let rounds = events.each_ref().map(|_| {
                let round = code % n;
                code /= n;
                round
            });
            let last = *rounds.iter().max().unwrap();
            if (0..last).any(|i| !rounds.contains(&i)) {
                continue;
            }
            checked += 1;
            let mut state = store(&schema, &initial);
            for i in 0..=last {
                let batch: Vec<_> = events
                    .iter()
                    .zip(rounds)
                    .filter(|(_, r)| *r == i)
                    .map(|(c, _)| c.clone())
                    .collect();
                let moved = ev.rehomed(&state, &batch).moved;
                for c in &batch {
                    state.merge(&schema, c);
                }
                for c in &moved {
                    assert!(
                        state.merge(&schema, c),
                        "{full:?} {rounds:?} redundant {c:?}"
                    );
                }
                assert!(
                    ev.rehomed(&state, &batch).moved.is_empty(),
                    "{full:?} {rounds:?} replayed round {i}"
                );
            }
            let entries = state.entries("bits", kept);
            for expected in [x(kept), y(kept)] {
                assert!(
                    entries.iter().any(|e| e.field == expected.field
                        && e.value == expected.value
                        && e.clock == expected.clock),
                    "{full:?} {rounds:?} missing {expected:?}"
                );
            }
            assert!(ev.rehomed(&state, &events).moved.is_empty());
        }
        assert_eq!(checked, 4683);
    }
}

#[test]
fn a_partial_twin_does_not_hide_a_complete_edit_when_both_lose_their_owner() {
    let schema = grouped_bits();
    let ev = Evaluator::new(&schema).unwrap();
    let (owner, first, second, kept) = (wide(1), wide(2), wide(3), wide(4));
    let initial = [
        change("things", owner, DELETED, Value::Int(0), 1),
        change("bits", first, "thing", Value::Ref(owner), 1),
        change("bits", second, "thing", Value::Ref(owner), 1),
        change("bits", first, ALIAS, Value::Ref(kept), 2),
        change("bits", second, ALIAS, Value::Ref(kept), 2),
        change("bits", kept, "y", Value::Int(9), 2),
    ];
    let death = change("things", owner, DELETED, Value::Int(1), 6);
    let x = |gid| change("bits", gid, "x", Value::Null, 5);
    let y = |gid| change("bits", gid, "y", Value::Int(7), 5);
    for full in [first, second] {
        let edit = [x(first), x(second), y(full)];
        for cut in 0..=edit.len() {
            let mut before = store(&schema, &initial);
            for c in &edit[..cut] {
                before.merge(&schema, c);
            }
            let mut batch = vec![death.clone()];
            batch.extend_from_slice(&edit[cut..]);
            let moves = ev.rehomed(&before, &batch).moved;
            assert_eq!(moves.len(), 2, "{full:?} at {cut}: {moves:?}");
            assert!(moves.contains(&x(kept)) && moves.contains(&y(kept)));
        }
    }
    // A disjoint fragment or a different value for the explicit NULL
    // cannot supply the missing y, even at the same clock.
    for extra in [
        vec![y(second)],
        vec![change("bits", second, "x", Value::Int(1), 5), y(second)],
    ] {
        let mut before = store(&schema, &initial);
        before.merge(&schema, &x(first));
        for c in extra {
            before.merge(&schema, &c);
        }
        assert_eq!(
            ev.rehomed(&before, std::slice::from_ref(&death)).moved,
            [x(kept)]
        );
    }
}

#[test]
fn a_late_set_only_completes_matching_partial_copies() {
    let schema = grouped_bits();
    let ev = Evaluator::new(&schema).unwrap();
    let (owner, lost, kept, other) = (wide(1), wide(2), wide(3), wide(4));
    let batch = [
        change("bits", lost, "x", Value::Null, 5),
        change("bits", lost, "y", Value::Int(7), 5),
    ];
    let initial = [
        change("things", owner, DELETED, Value::Int(1), 3),
        change("bits", lost, "thing", Value::Ref(owner), 1),
        change("bits", lost, ALIAS, Value::Ref(kept), 2),
        change("bits", kept, "x", Value::Null, 5),
        change("bits", kept, "y", Value::Int(9), 4),
    ];
    let missing = change("bits", kept, "y", Value::Int(7), 5);
    for existing in [
        change("bits", other, "x", Value::Int(1), 5),
        change("bits", other, "y", Value::Null, 5),
    ] {
        let mut before = store(&schema, &initial);
        before.merge(&schema, &change("bits", other, ALIAS, Value::Ref(kept), 2));
        before.merge(&schema, &existing);
        assert_eq!(
            ev.rehomed(&before, &batch).moved,
            std::slice::from_ref(&missing)
        );
    }
    // When the first survivor has the full set, a matching partial
    // copy on another survivor still needs its missing field.
    for (full, partial) in [(kept, other), (other, kept)] {
        let mut before = store(&schema, &initial);
        for c in [
            change("bits", other, ALIAS, Value::Ref(kept), 2),
            change("bits", other, "x", Value::Null, 5),
            change("bits", full, "y", Value::Int(7), 5),
        ] {
            before.merge(&schema, &c);
        }
        let repair = change("bits", partial, "y", Value::Int(7), 5);
        assert_eq!(ev.rehomed(&before, &batch).moved, [repair]);
    }
    // The first dead member by gid holds a stale partial copy. The
    // matching clock alone must not make it the source of the repair.
    let first = wide(0);
    let mut partial = store(&schema, &initial);
    for c in [
        change("bits", first, "thing", Value::Ref(owner), 1),
        change("bits", first, ALIAS, Value::Ref(kept), 2),
        change("bits", first, "x", Value::Null, 5),
    ] {
        partial.merge(&schema, &c);
    }
    assert_eq!(ev.rehomed(&partial, &batch).moved, [missing]);

    // A newer write on any live member wins for the whole group.
    let mut newer = store(&schema, &initial);
    newer.merge(&schema, &change("bits", other, ALIAS, Value::Ref(kept), 2));
    newer.merge(&schema, &change("bits", other, "x", Value::Null, 6));
    assert!(ev.rehomed(&newer, &batch).moved.is_empty());

    // An explicit NULL at the set's clock is not a missing field.
    let mut complete = store(&schema, &initial);
    complete.merge(&schema, &change("bits", kept, "y", Value::Null, 5));
    assert!(ev.rehomed(&complete, &batch).moved.is_empty());
}

#[test]
fn an_alias_chain_longer_than_the_region_limit_is_undetermined_from_every_end() {
    let schema = things();
    let mut changes = Vec::new();
    for i in 0..50u32 {
        changes.push(change("things", wide(i), "name", Value::Int(i.into()), 1));
        if i > 0 {
            changes.push(change("things", wide(i), ALIAS, Value::Ref(wide(i - 1)), 2));
        }
    }
    changes.push(change("bits", wide(1000), "thing", Value::Ref(wide(49)), 3));
    let store = store(&schema, &changes);
    let tight = Evaluator::new(&schema).unwrap().with_limits(Limits {
        region: 49,
        key_combinations: 1,
        ..Limits::default()
    });
    let mut session = tight.session(&store);
    for i in [0, 25, 49] {
        assert_eq!(session.target("things", wide(i)), Err(Undetermined));
    }
    assert_eq!(session.target("bits", wide(1000)), Err(Undetermined));

    let roomy = Evaluator::new(&schema).unwrap().with_limits(Limits {
        region: 50,
        key_combinations: 1,
        ..Limits::default()
    });
    let t = roomy.target(&store, "things", wide(25)).unwrap();
    assert_eq!(t.members.len(), 50);
    assert_eq!(t.canonical, wide(0));
    assert_eq!(
        roomy
            .target(&store, "bits", wide(1000))
            .unwrap()
            .row
            .unwrap()["thing"],
        Value::Ref(wide(0))
    );
}

/// Two groups of bits: an alias chain longer than the region limit, all on one thing, and two
/// members on things of their own, the later name on the first. One batch deletes the chain's
/// thing and the first member's: the second member takes the later name, though which groups the
/// chain's members are in is undetermined.
#[test]
fn a_group_undetermined_takes_nothing_from_another_dying_in_the_same_batch() {
    let schema = things();
    let mut changes = vec![
        change("things", wide(500), "name", Value::Int(500), 1),
        change("things", wide(600), "name", Value::Int(600), 1),
        change("things", wide(601), "name", Value::Int(601), 1),
        change("bits", wide(100), "thing", Value::Ref(wide(600)), 1),
        change("bits", wide(101), "thing", Value::Ref(wide(601)), 1),
        change("bits", wide(101), ALIAS, Value::Ref(wide(100)), 2),
        change("bits", wide(101), "name", Value::Int(1), 3),
        change("bits", wide(100), "name", Value::Int(2), 4),
    ];
    for i in 0..50u32 {
        changes.push(change("bits", wide(i), "thing", Value::Ref(wide(500)), 1));
        if i > 0 {
            changes.push(change("bits", wide(i), ALIAS, Value::Ref(wide(i - 1)), 2));
        }
    }
    let before = store(&schema, &changes);
    let batch = [
        change("things", wide(500), DELETED, Value::Int(1), 5),
        change("things", wide(600), DELETED, Value::Int(1), 5),
    ];
    let tight = Evaluator::new(&schema).unwrap().with_limits(Limits {
        region: 20,
        key_combinations: 1,
        ..Limits::default()
    });
    assert_eq!(tight.target(&before, "bits", wide(0)), Err(Undetermined));
    assert_eq!(
        tight.rehomed(&before, &batch).moved,
        [change("bits", wide(101), "name", Value::Int(2), 4)]
    );
}

/// Whether a member lives under an owner whose group is over the limit cannot be told. That is
/// said only where the answer turns on it: a group with a live member is live whatever the
/// others are, and a member with a dead owner is dead whatever its other owner is.
#[test]
fn a_member_that_cannot_be_decided_makes_undetermined_only_what_turns_on_it() {
    let schema = Schema::new(vec![
        Collection::minted("things").plain("name", Merge::Lww),
        Collection::minted("bits")
            .owner("thing", "things")
            .owner("other", "things"),
        Collection::minted("links").reference("see", "bits"),
    ]);
    let (big, gone) = (wide(100), wide(200));
    let mut changes = vec![change("things", gone, DELETED, Value::Int(1), 1)];
    for n in 0..6 {
        changes.push(change("things", wide(100 + n), "name", Value::Int(0), 1));
        changes.push(change("things", wide(100 + n), ALIAS, Value::Ref(big), 1));
    }
    let hangs = |n: u32| change("bits", wide(n), "thing", Value::Ref(big), 1);
    let joins = |n: u32, to: u32| change("bits", wide(n), ALIAS, Value::Ref(wide(to)), 1);
    let link = |n: u32, to: u32| change("links", wide(n), "see", Value::Ref(wide(to)), 1);
    changes.extend([
        // 10 with 11, which is deleted; 12 with 13, which lives; 14 and 15 with a dead owner too.
        hangs(10),
        change("bits", wide(11), DELETED, Value::Int(1), 1),
        joins(11, 10),
        link(1, 10),
        hangs(12),
        change("bits", wide(13), DELETED, Value::Int(0), 1),
        joins(13, 12),
        link(2, 12),
        hangs(14),
        change("bits", wide(14), "other", Value::Ref(gone), 1),
        link(3, 14),
        change("bits", wide(15), "thing", Value::Ref(gone), 1),
        change("bits", wide(15), "other", Value::Ref(big), 1),
        link(4, 15),
    ]);
    let ev = Evaluator::new(&schema).unwrap().with_limits(Limits {
        region: 4,
        ..Limits::default()
    });
    let store = store(&schema, &changes);
    let seen = |n: u32| {
        ev.target(&store, "links", wide(n))
            .map(|t| t.row.unwrap()["see"].clone())
    };
    assert_eq!(seen(1), Err(Undetermined));
    assert_eq!(seen(2), Ok(Value::Ref(wide(12))));
    assert_eq!(seen(3), Ok(Value::Null));
    assert_eq!(seen(4), Ok(Value::Null));
}

#[test]
fn a_natural_entity_with_too_many_candidate_keys_is_undetermined_and_so_is_what_it_owns() {
    let schema = Schema::new(vec![
        Collection::natural("tags", &["a", "b"])
            .plain("a", Merge::Lww)
            .plain("b", Merge::Lww),
        Collection::minted("notes").owner("tag", "tags"),
    ]);
    let key = [Value::Int(1), Value::Int(2)];
    let tag = Gid::derive("tags", &key);
    let mut changes = vec![
        change("tags", tag, "a", key[0].clone(), 1),
        change("tags", tag, "b", key[1].clone(), 1),
        change("notes", gid(7), "tag", Value::Ref(tag), 2),
    ];
    for i in 10..15 {
        changes.push(change("tags", tag, "a", Value::Int(i), 3));
        changes.push(change("tags", tag, "b", Value::Int(i), 3));
    }
    let store = store(&schema, &changes);
    let limited = |n| {
        Evaluator::new(&schema).unwrap().with_limits(Limits {
            region: 100,
            key_combinations: n,
            ..Limits::default()
        })
    };
    // Each key field keeps its KEY_ENTRIES earliest writes: four values each, sixteen keys.
    assert_eq!(limited(15).target(&store, "tags", tag), Err(Undetermined));
    assert_eq!(
        limited(15).target(&store, "notes", gid(7)),
        Err(Undetermined)
    );
    assert!(
        limited(16)
            .target(&store, "notes", gid(7))
            .unwrap()
            .row
            .is_some()
    );
    agrees(&schema, &changes).unwrap();
}

#[test]
fn a_huge_group_and_an_owner_with_many_children_are_evaluated_without_quadratic_work() {
    let schema = things();
    let n = 20_000u32;
    let mut changes = Vec::new();
    for i in 0..n {
        changes.push(change("things", wide(i), "name", Value::Int(i.into()), 1));
        changes.push(change(
            "things",
            wide(i),
            ALIAS,
            Value::Ref(wide((i * 7919) % n)),
            2,
        ));
        changes.push(change("things", wide(i), ALIAS, Value::Ref(wide(i / 2)), 2));
        changes.push(change("bits", wide(n + i), "thing", Value::Ref(wide(3)), 3));
    }
    changes.push(change("things", wide(5), DELETED, Value::Int(1), 4));
    let store = store(&schema, &changes);
    let ev = Evaluator::new(&schema).unwrap();
    let started = std::time::Instant::now();
    let mut session = ev.session(&store);
    let t = session.target("things", wide(n - 1)).unwrap();
    assert_eq!(t.members.len(), n as usize);
    assert_eq!(t.live.len(), n as usize - 1);
    for i in 0..n {
        assert!(session.target("bits", wide(n + i)).unwrap().row.is_some());
    }
    assert!(
        started.elapsed().as_secs() < 20,
        "took {:?}",
        started.elapsed()
    );
}

#[test]
fn a_deep_owner_chain_is_followed_to_the_top() {
    let depth = 8;
    let mut collections = vec![Collection::minted("c0").plain("name", Merge::Lww)];
    for d in 1..depth {
        collections.push(
            Collection::minted(&format!("c{d}"))
                .plain("name", Merge::Lww)
                .owner("up", &format!("c{}", d - 1)),
        );
    }
    let schema = Schema::new(collections);
    let mut changes = vec![change("c0", wide(0), "name", Value::Int(0), 1)];
    for d in 1..depth {
        changes.push(change(
            &format!("c{d}"),
            wide(d),
            "up",
            Value::Ref(wide(d - 1)),
            2,
        ));
    }
    agrees(&schema, &changes).unwrap();
    let ev = Evaluator::new(&schema).unwrap();
    let last = format!("c{}", depth - 1);
    assert!(
        ev.target(&store(&schema, &changes), &last, wide(depth - 1))
            .unwrap()
            .row
            .is_some()
    );
    changes.push(change("c0", wide(0), DELETED, Value::Int(1), 3));
    agrees(&schema, &changes).unwrap();
    assert!(
        ev.target(&store(&schema, &changes), &last, wide(depth - 1))
            .unwrap()
            .row
            .is_none()
    );
}

fn tags() -> Schema {
    Schema::new(vec![
        Collection::natural("tags", &["label"])
            .plain("label", Merge::Lww)
            .plain("note", Merge::Lww),
        Collection::minted("notes").owner("tag", "tags"),
    ])
}

fn rewrites(tag: Gid, from: u64, n: i64) -> Vec<Change> {
    (0..n)
        .map(|i| Change {
            clock: Hlc {
                wall_ms: from,
                counter: i as u32,
                node: gid(66),
            },
            ..change("tags", tag, "label", Value::Int(i), 0)
        })
        .collect()
}

#[test]
fn hostile_rewrites_of_a_natural_key_neither_hide_the_entity_nor_grow_the_store() {
    let schema = tags();
    let key = [Value::Text("x".into())];
    let tag = Gid::derive("tags", &key);
    let mut changes = vec![
        change("tags", tag, "label", key[0].clone(), 1),
        change("notes", gid(7), "tag", Value::Ref(tag), 2),
    ];
    changes.extend(rewrites(tag, 5, 1_100));
    assert!(view(&schema, &changes).row("notes", gid(7)).is_some());
    agrees(&schema, &changes).unwrap();
    let mut reversed = changes.clone();
    reversed.reverse();
    let (forward, backward) = (store(&schema, &changes), store(&schema, &reversed));
    let kept = |s: &Store| -> Vec<(Value, Hlc)> {
        s.entries("tags", tag)
            .into_iter()
            .filter(|e| e.field == "label")
            .map(|e| (e.value, e.clock))
            .collect()
    };
    assert_eq!(kept(&forward).len(), fongo_sync_core::model::KEY_ENTRIES);
    assert_eq!(kept(&forward), kept(&backward));
    let ev = Evaluator::new(&schema).unwrap();
    assert!(ev.target(&forward, "notes", gid(7)).unwrap().row.is_some());
    let before = store(&schema, &changes[..2]);
    assert!(ev.affected(&before, &changes[2..]).is_ok());
}

#[test]
fn rewrites_older_than_the_creation_can_hide_an_entity_in_the_model_and_the_evaluator_alike() {
    let schema = tags();
    let key = [Value::Text("x".into())];
    let tag = Gid::derive("tags", &key);
    let mut changes = rewrites(tag, 0, fongo_sync_core::model::KEY_ENTRIES as i64);
    changes.push(change("tags", tag, "label", key[0].clone(), 1));
    assert!(view(&schema, &changes).row("tags", tag).is_none());
    agrees(&schema, &changes).unwrap();
}

#[test]
fn a_together_set_written_by_two_members_at_one_clock_comes_from_the_smaller() {
    let schema = Schema::new(vec![
        Collection::minted("sites")
            .plain("x", Merge::Lww)
            .plain("y", Merge::Lww)
            .together(&["x", "y"]),
    ]);
    let changes = vec![
        change("sites", gid(1), "x", Value::Int(1), 5),
        change("sites", gid(1), "y", Value::Int(1), 5),
        change("sites", gid(2), "x", Value::Int(2), 5),
        change("sites", gid(2), "y", Value::Int(2), 5),
        change("sites", gid(2), ALIAS, Value::Ref(gid(1)), 6),
    ];
    assert_eq!(
        view(&schema, &changes).row("sites", gid(1)).unwrap()["x"],
        Value::Int(1)
    );
    agrees(&schema, &changes).unwrap();
}

/// Natural keys over natural keys. `x` and `y` share a key once `d` joins `a` and `p` joins `q`,
/// and `x` is also found through an older key entry it shares with `z`, after `d` has joined a
/// group that later joins another.
fn nested_groups() -> (Schema, Vec<Change>, Vec<Gid>) {
    let schema = Schema::new(vec![
        Collection::minted("r").plain("name", Merge::Lww),
        Collection::natural("k1", &["up", "name"])
            .owner("up", "r")
            .plain("name", Merge::Lww),
        Collection::natural("k2", &["up", "name"])
            .owner("up", "k1")
            .plain("name", Merge::Lww),
        Collection::natural("k4", &["name", "q"])
            .plain("name", Merge::Lww)
            .owner("q", "k2"),
    ]);
    let mut changes = Vec::new();
    let mut make = |collection: &str, key: [(&str, Value); 2], wall: u64| {
        let values: Vec<Value> = key.iter().map(|(_, v)| v.clone()).collect();
        let g = Gid::derive(collection, &values);
        for (f, v) in key {
            changes.push(change(collection, g, f, v, wall));
        }
        g
    };
    let (r1, r2) = (wide(1), wide(2));
    let a = make("k1", [("up", Value::Ref(r1)), ("name", Value::Int(1))], 22);
    let b = make("k1", [("up", Value::Ref(r1)), ("name", Value::Int(0))], 10);
    let c = make("k1", [("up", Value::Ref(r2)), ("name", Value::Int(1))], 33);
    let d = make("k1", [("up", Value::Ref(r2)), ("name", Value::Int(0))], 22);
    let p = make("k2", [("up", Value::Ref(c)), ("name", Value::Int(0))], 35);
    let q = make("k2", [("up", Value::Ref(a)), ("name", Value::Int(1))], 10);
    let x = make("k4", [("name", Value::Ref(d)), ("q", Value::Ref(p))], 49);
    let y = make("k4", [("name", Value::Ref(a)), ("q", Value::Ref(q))], 36);
    let w = wide(3);
    let z = make("k4", [("name", Value::Ref(d)), ("q", Value::Ref(w))], 47);
    changes.push(change("k4", x, "q", Value::Ref(w), 2));
    changes.push(change("r", r1, ALIAS, Value::Ref(r2), 26));
    changes.push(change("r", r2, "name", Value::Int(2), 41));
    changes.push(change("k1", b, ALIAS, Value::Ref(c), 43));
    changes.push(change("k1", d, ALIAS, Value::Ref(a), 40));
    changes.push(change("k2", p, ALIAS, Value::Ref(q), 25));
    (schema, changes, vec![r1, r2, a, b, c, d, p, q, x, y, w, z])
}

#[test]
fn a_group_that_forms_in_steps_is_the_same_whatever_was_asked_first() {
    let (schema, changes, gids) = nested_groups();
    let store = store(&schema, &changes);
    let expected = view(&schema, &changes);
    let ev = Evaluator::new(&schema).unwrap();
    let mut questions: Vec<(String, Gid)> = Vec::new();
    for c in &schema.collections {
        for g in &gids {
            questions.push((c.name.clone(), *g));
        }
    }
    for first in 0..questions.len() {
        for step in [1, 3, 7] {
            let mut shared = ev.session(&store);
            for k in 0..questions.len() {
                let (c, g) = &questions[(first + k * step) % questions.len()];
                let alone = ev.target(&store, c, *g).unwrap();
                assert_eq!(shared.target(c, *g).unwrap(), alone, "{c} {g:?}");
                if alone.canonical == *g {
                    assert_eq!(alone.row.as_ref(), expected.row(c, *g));
                }
            }
        }
    }
    let x = ev.target(&store, "k4", gids[8]).unwrap();
    assert_eq!(x.members.len(), 2);
}

/// Memberships keyed by team and user, with `n` teams merged into one group and `n` users into
/// another, and one membership: its key could be looked up as n² keys.
fn merged_teams_and_users(n: u32) -> (Schema, Store, Gid) {
    let schema = Schema::new(vec![
        Collection::minted("teams").plain("name", Merge::Lww),
        Collection::minted("users").plain("name", Merge::Lww),
        Collection::natural("members", &["team", "user"])
            .owner("team", "teams")
            .owner("user", "users")
            .plain("role", Merge::Lww),
    ]);
    let (team, user) = (|i: u32| wide(i), |i: u32| wide(1_000_000 + i));
    let mut changes = Vec::new();
    for i in 0..n {
        changes.push(change("teams", team(i), "name", Value::Int(0), 1));
        changes.push(change("users", user(i), "name", Value::Int(0), 1));
        if i > 0 {
            changes.push(change("teams", team(i), ALIAS, Value::Ref(team(i - 1)), 2));
            changes.push(change("users", user(i), ALIAS, Value::Ref(user(i - 1)), 2));
        }
    }
    let key = [Value::Ref(team(n / 2)), Value::Ref(user(n / 2))];
    let member = Gid::derive("members", &key);
    changes.push(change("members", member, "team", key[0].clone(), 3));
    changes.push(change("members", member, "user", key[1].clone(), 3));
    (schema.clone(), store(&schema, &changes), member)
}

#[test]
fn a_key_whose_references_fall_in_large_groups_is_undetermined_before_its_lookups_are_made() {
    let (schema, store, member) = merged_teams_and_users(200);
    let limits = Limits {
        lookups: 1_000,
        ..Limits::default()
    };
    let counting = Counting::new(&store);
    let ev = Evaluator::new(&schema).unwrap().with_limits(limits);
    assert_eq!(ev.target(&counting, "members", member), Err(Undetermined));
    assert!(
        counting.work.get() < 20 * 400 + 2 * limits.lookups,
        "{} units of work",
        counting.work.get()
    );
    let wide_enough = Limits {
        lookups: 200 * 200,
        ..Limits::default()
    };
    let ev = Evaluator::new(&schema).unwrap().with_limits(wide_enough);
    assert_eq!(
        ev.target(&store, "members", member).unwrap().members,
        vec![member]
    );

    let (schema, store, member) = merged_teams_and_users(1_000);
    let counting = Counting::new(&store);
    let ev = Evaluator::new(&schema).unwrap();
    assert_eq!(ev.target(&counting, "members", member), Err(Undetermined));
    let most = Limits::default().lookups;
    assert!(
        counting.work.get() < 20 * 2_000 + 2 * most,
        "{} units of work",
        counting.work.get()
    );
}

/// An alias written in a collection neither gid is kept in joins nothing, so however many name a
/// gid it is decided within the limit.
#[test]
fn an_alias_written_in_another_collection_takes_no_room_in_a_region() {
    let schema = things();
    let mut changes = vec![change("things", wide(0), "name", Value::Int(0), 1)];
    for n in 1..10 {
        changes.push(change("things", wide(n), "name", Value::Int(0), 1));
        changes.push(change("bits", wide(n), ALIAS, Value::Ref(wide(0)), 2));
    }
    let ev = Evaluator::new(&schema).unwrap().with_limits(Limits {
        region: 4,
        ..Limits::default()
    });
    let target = ev.target(&store(&schema, &changes), "things", wide(0));
    assert_eq!(target.map(|t| t.members), Ok(vec![wide(0)]));
}

/// The region of a natural entity takes in the gid each of its keys, read through the groups,
/// derives only where that gid holds the key: one claimed in the key's collection without it
/// joins nothing and leaves the region the size it had, so a question is decided at the same
/// region limits whether or not such a gid exists.
#[test]
fn a_derived_gid_that_does_not_hold_its_key_takes_no_room_in_a_region() {
    let schema = Schema::new(vec![
        Collection::minted("r").plain("p", Merge::Lww),
        Collection::natural("k", &["up", "p0"])
            .reference("up", "r")
            .plain("p0", Merge::Lww)
            .plain("v", Merge::Lww),
    ]);
    let at = |c: &str, g: Gid, f: &str, v: Value, wall_ms: u64| Change {
        collection: c.into(),
        gid: g,
        field: f.into(),
        value: v,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: Gid([9; 16]),
        },
    };
    let (r1, r2) = (Gid([1; 16]), Gid([2; 16]));
    let key = [Value::Ref(r1), Value::Int(1)];
    let e = Gid::derive("k", &key);
    let z = Gid::derive("k", &[Value::Ref(r2), Value::Int(1)]);
    let without = vec![
        at("r", r1, "p", Value::Int(0), 1),
        at("r", r2, "p", Value::Int(0), 1),
        at("r", r2, ALIAS, Value::Ref(r1), 2),
        at("k", e, "up", key[0].clone(), 1),
        at("k", e, "p0", key[1].clone(), 1),
    ];
    let mut with = without.clone();
    with.push(at("k", z, "v", Value::Int(7), 1));
    let decided = |changes: &[Change]| -> Vec<bool> {
        let store = store(&schema, changes);
        (1..=6)
            .map(|region| {
                Evaluator::new(&schema)
                    .unwrap()
                    .with_limits(Limits {
                        region,
                        ..Limits::default()
                    })
                    .target(&store, "k", e)
                    .is_ok()
            })
            .collect()
    };
    assert_eq!(decided(&without), [false, false, true, true, true, true]);
    assert_eq!(decided(&with), [false, false, true, true, true, true]);
    // Nor does one that holds only a part of it.
    with.push(at("k", z, "p0", key[1].clone(), 1));
    assert_eq!(decided(&with), [false, false, true, true, true, true]);
}
