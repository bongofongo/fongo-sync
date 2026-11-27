//! Prints `model::view` for a fixed set of cases, one line per row, `unmerged_identities` for cases
//! with identity keys, which schemas `Schema::check` refuses, and what clocks issue.
//! `lean/Cases.lean` prints the same from the Lean model in the same form, and `make lean-diff`
//! compares the two.

use fongo_sync_core::model::{ALIAS, Collection, FieldKind, Schema, unmerged_identities, view};
use fongo_sync_core::{Change, Clock, DELETED, Gid, Hlc, Strategy, Value};

const WALL_MAX: u64 = 0xFFFF_FFFF_FFFF;

fn gid(n: u128) -> Gid {
    Gid(n.to_be_bytes())
}

fn ch(g: u128, field: &str, value: Value, wall_ms: u64) -> Change {
    Change {
        collection: "things".into(),
        gid: gid(g),
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms,
            counter: 0,
            node: gid(9),
        },
    }
}

fn at(collection: &str, g: Gid, field: &str, value: Value, wall_ms: u64) -> Change {
    Change {
        collection: collection.into(),
        gid: g,
        field: field.into(),
        value,
        clock: reading(wall_ms, 0, 9),
    }
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

fn show(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Int(i) => format!("int:{i}"),
        Value::Text(s) => format!("text:{s}"),
        Value::Ref(g) => format!("ref:{}", u128::from_be_bytes(g.0)),
        Value::Blob(b) => format!(
            "blob:[{}]",
            b.iter()
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        other => panic!("no Lean counterpart for {other:?}"),
    }
}

fn reading(wall_ms: u64, counter: u32, node: u128) -> Hlc {
    Hlc {
        wall_ms,
        counter,
        node: gid(node),
    }
}

fn show_reading(h: &Hlc) -> String {
    format!(
        "{} {} {}",
        h.wall_ms,
        h.counter,
        u128::from_be_bytes(h.node.0)
    )
}

fn schema_cases() -> Vec<(&'static str, Vec<Collection>)> {
    let things = || Collection::minted("things").plain("title", Strategy::Lww);
    let shelves = Collection::minted("shelves").plain("name", Strategy::Lww);
    vec![
        (
            "a set of plain fields",
            vec![
                things()
                    .plain("subtitle", Strategy::Lww)
                    .together(&["title", "subtitle"]),
            ],
        ),
        (
            "a reference in a set",
            vec![
                things()
                    .reference("link", "things")
                    .together(&["title", "link"]),
            ],
        ),
        (
            "an owner in a set",
            vec![
                shelves,
                things()
                    .owner("shelf", "shelves")
                    .together(&["title", "shelf"]),
            ],
        ),
        (
            "a Max field in a set",
            vec![
                things()
                    .plain("high", Strategy::Max)
                    .together(&["title", "high"]),
            ],
        ),
        (
            "a field in two sets",
            vec![
                things()
                    .plain("subtitle", Strategy::Lww)
                    .together(&["title"])
                    .together(&["title", "subtitle"]),
            ],
        ),
        (
            "an undeclared field in a set",
            vec![things().together(&["title", "subtitle"])],
        ),
        ("an empty set", vec![things().together(&[])]),
        (
            "a collection owning its own rows",
            vec![Collection::minted("things").owner("parent", "things")],
        ),
        (
            "a key referring to its own collection",
            vec![Collection::natural("things", &["parent"]).reference("parent", "things")],
        ),
        (
            "keys referring round two collections",
            vec![
                Collection::natural("a", &["b"]).reference("b", "b"),
                Collection::natural("b", &["a"]).reference("a", "a"),
            ],
        ),
        (
            "keys referring round three collections",
            vec![
                Collection::natural("a", &["b"]).reference("b", "b"),
                Collection::natural("b", &["c"]).reference("c", "c"),
                Collection::natural("c", &["a"]).reference("a", "a"),
            ],
        ),
        (
            "an owner in a key leading round",
            vec![
                Collection::natural("a", &["b"]).owner("b", "b"),
                Collection::natural("b", &["a"]).reference("a", "a"),
            ],
        ),
        (
            "a key chain going down",
            vec![
                Collection::natural("a", &["b"]).reference("b", "b"),
                Collection::natural("b", &["c"]).reference("c", "c"),
                Collection::natural("c", &["name"]).plain("name", Strategy::Lww),
            ],
        ),
        (
            "a loop through a minted collection",
            vec![
                Collection::natural("a", &["b"]).reference("b", "b"),
                Collection::minted("b").reference("a", "a"),
            ],
        ),
        (
            "a reference outside the key leading round",
            vec![
                Collection::natural("a", &["name"])
                    .plain("name", Strategy::Lww)
                    .reference("b", "b"),
                Collection::natural("b", &["a"]).reference("a", "a"),
            ],
        ),
        (
            "a collection declared twice",
            vec![
                Collection::minted("shelves").plain("name", Strategy::Lww),
                Collection::minted("shelves").plain("name", Strategy::Lww),
            ],
        ),
        (
            "a field declared twice",
            vec![things().plain("title", Strategy::Lww)],
        ),
        (
            "a reserved field name",
            vec![things().plain("$deleted", Strategy::Lww)],
        ),
        (
            "a reference to an unknown collection",
            vec![things().reference("link", "shelves")],
        ),
        (
            "an owner in an unknown collection",
            vec![things().owner("shelf", "shelves")],
        ),
        (
            "an empty key",
            vec![Collection::natural("things", &[]).plain("title", Strategy::Lww)],
        ),
        (
            "an undeclared key field",
            vec![Collection::natural("things", &["name"]).plain("title", Strategy::Lww)],
        ),
        (
            "owners round two collections",
            vec![
                Collection::minted("a").owner("b", "b"),
                Collection::minted("b").owner("a", "a"),
            ],
        ),
        (
            "owners round three collections",
            vec![
                Collection::minted("a").owner("b", "b"),
                Collection::minted("b").owner("c", "c"),
                Collection::minted("c").owner("a", "a"),
            ],
        ),
        (
            "an owner chain going down",
            vec![
                Collection::minted("a").owner("b", "b"),
                Collection::minted("b").owner("c", "c"),
                Collection::minted("c").plain("name", Strategy::Lww),
            ],
        ),
        (
            "an owner and a reference round two collections",
            vec![
                Collection::minted("a").owner("b", "b"),
                Collection::minted("b").reference("a", "a"),
            ],
        ),
        (
            "identity keys on a reference, an owner and a field in a set",
            vec![
                Collection::minted("shelves").plain("name", Strategy::Lww),
                things()
                    .plain("subtitle", Strategy::Lww)
                    .reference("link", "things")
                    .owner("shelf", "shelves")
                    .together(&["title", "subtitle"])
                    .identity_key(&["link"])
                    .identity_key(&["shelf", "title"])
                    .identity_key(&["subtitle"]),
            ],
        ),
        (
            "an identity key naming a field twice",
            vec![things().identity_key(&["title", "title"])],
        ),
        (
            "an identity key on a natural collection",
            vec![
                Collection::natural("things", &["title"])
                    .plain("title", Strategy::Lww)
                    .identity_key(&["title"]),
            ],
        ),
        ("an empty identity key", vec![things().identity_key(&[])]),
        (
            "an identity key on an undeclared field",
            vec![things().identity_key(&["title"]).identity_key(&["name"])],
        ),
        (
            "an identity key on $deleted",
            vec![things().identity_key(&["$deleted"])],
        ),
        (
            "two identical identity keys",
            vec![things().identity_key(&["title"]).identity_key(&["title"])],
        ),
        (
            "a natural collection with an empty identity key",
            vec![
                Collection::natural("things", &["title"])
                    .plain("title", Strategy::Lww)
                    .identity_key(&[]),
            ],
        ),
        (
            "an identity key on a Max field",
            vec![
                Collection::minted("things")
                    .plain("title", Strategy::Max)
                    .identity_key(&["title"]),
            ],
        ),
        (
            "an identity key naming $alias",
            vec![things().identity_key(&["title", "$alias"])],
        ),
    ]
}

fn author(name: &str) -> Gid {
    Gid::derive("authors", &[text(name)])
}

fn book(a: Gid, title: &str) -> Gid {
    Gid::derive("books", &[Value::Ref(a), text(title)])
}

fn library() -> Schema {
    Schema::new(vec![
        Collection::natural("authors", &["name"])
            .plain("born", Strategy::Lww)
            .plain("name", Strategy::Lww),
        Collection::natural("books", &["author", "title"])
            .reference("author", "authors")
            .plain("pages", Strategy::Max)
            .plain("title", Strategy::Lww),
        Collection::minted("notes")
            .owner("book", "books")
            .plain("page", Strategy::Lww)
            .plain("text", Strategy::Lww)
            .together(&["text", "page"]),
    ])
}

/// Writes `name` to an author's key field at clocks 1, 2, …, then the honest name.
fn rewritten_first(name: &str, others: &[&str]) -> Vec<Change> {
    let a = author(name);
    let mut changes: Vec<Change> = others
        .iter()
        .enumerate()
        .map(|(i, o)| at("authors", a, "name", text(o), i as u64 + 1))
        .collect();
    changes.push(at(
        "authors",
        a,
        "name",
        text(name),
        others.len() as u64 + 1,
    ));
    changes.push(at("authors", a, "born", Value::Int(1900), 50));
    changes
}

fn full_cases() -> Vec<(&'static str, Vec<Change>)> {
    let ann = author("Ann");
    let middlemarch = book(ann, "Middlemarch");
    let bob = author("Bob");
    let persuasion = book(bob, "Persuasion");
    let eve = author("Eve");
    let fay = author("Fay");
    let a_ann = author("A. Ann");
    let a_middlemarch = book(a_ann, "Middlemarch");
    vec![
        (
            "natural keys and a together set",
            vec![
                at("authors", ann, "name", text("Ann"), 1),
                at("authors", ann, "born", Value::Int(1819), 2),
                at("books", middlemarch, "author", Value::Ref(ann), 3),
                at("books", middlemarch, "title", text("Middlemarch"), 3),
                at("books", middlemarch, "pages", Value::Int(880), 4),
                at("notes", gid(100), "book", Value::Ref(middlemarch), 5),
                at("notes", gid(100), "text", text("Dorothea"), 5),
                at("notes", gid(100), "page", Value::Int(12), 5),
                at("notes", gid(100), "text", text("Casaubon"), 6),
                at("notes", gid(101), "book", Value::Ref(gid(7)), 7),
                at("notes", gid(101), "text", text("orphan"), 7),
            ],
        ),
        (
            "key rewritten after it was written",
            std::iter::once(at("authors", ann, "name", text("Ann"), 1))
                .chain((0..6).map(|i| at("authors", ann, "name", text(&format!("X{i}")), i + 2)))
                .collect(),
        ),
        (
            "four rewrites before the key hide it",
            rewritten_first("Bob", &["W1", "W2", "W3", "W4"])
                .into_iter()
                .chain([
                    at("books", persuasion, "author", Value::Ref(bob), 60),
                    at("books", persuasion, "title", text("Persuasion"), 60),
                ])
                .collect(),
        ),
        (
            "three rewrites before the key do not",
            rewritten_first("Cy", &["W1", "W2", "W3"]),
        ),
        (
            "a write counts once however often it arrives",
            std::iter::once(at("authors", author("Dee"), "name", text("W1"), 1))
                .chain(rewritten_first("Dee", &["W1", "W2", "W3"]))
                .collect(),
        ),
        (
            "ties go to the smaller value",
            vec![
                at("authors", eve, "name", text("W1"), 1),
                at("authors", eve, "name", text("W2"), 2),
                at("authors", eve, "name", text("W3"), 3),
                at("authors", eve, "name", text("Zed"), 4),
                at("authors", eve, "name", text("Eve"), 4),
                at("authors", fay, "name", text("W1"), 1),
                at("authors", fay, "name", text("W2"), 2),
                at("authors", fay, "name", text("W3"), 3),
                at("authors", fay, "name", text("Fay"), 4),
                at("authors", fay, "name", text("Abe"), 4),
            ],
        ),
        (
            "keys equal through an alias",
            vec![
                at("authors", ann, "name", text("Ann"), 1),
                at("authors", a_ann, "name", text("A. Ann"), 2),
                at("authors", a_ann, ALIAS, Value::Ref(ann), 3),
                at("books", middlemarch, "author", Value::Ref(ann), 4),
                at("books", middlemarch, "title", text("Middlemarch"), 4),
                at("books", a_middlemarch, "author", Value::Ref(a_ann), 5),
                at("books", a_middlemarch, "title", text("Middlemarch"), 5),
                at("books", a_middlemarch, "pages", Value::Int(900), 6),
            ],
        ),
        (
            "a together set tied at one clock shows each field's greater value",
            vec![
                at("notes", gid(104), "text", text("A"), 5),
                at("notes", gid(104), "page", Value::Int(1), 5),
                at("notes", gid(104), "page", Value::Int(0), 5),
                at("notes", gid(104), "text", text("B"), 5),
            ],
        ),
        (
            "clocks beyond the text form",
            vec![
                at("authors", author("Gus"), "name", text("Gus"), WALL_MAX + 1),
                at("notes", gid(102), "text", text("late"), WALL_MAX + 1),
                at("notes", gid(103), "text", text("edge"), WALL_MAX),
            ],
        ),
    ]
}

/// Collections in name order, as `model::View` lists them.
fn identities() -> Schema {
    Schema::new(vec![
        Collection::minted("aa").plain("name", Strategy::Lww),
        Collection::minted("badges")
            .plain("label", Strategy::Lww)
            .owner("person", "people")
            .identity_key(&["person", "label"]),
        Collection::minted("people")
            .plain("code", Strategy::Max)
            .plain("email", Strategy::Lww)
            .plain("nick", Strategy::Lww)
            .reference("team", "teams")
            .plain("x", Strategy::Lww)
            .plain("y", Strategy::Lww)
            .together(&["x", "y"])
            .identity_key(&["email"])
            .identity_key(&["code", "nick"])
            .identity_key(&["team", "nick"])
            .identity_key(&["x"]),
        Collection::minted("tags")
            .plain("code", Strategy::Lww)
            .plain("tag", Strategy::Lww)
            .identity_key(&["code"])
            .identity_key(&["tag"]),
        Collection::minted("teams")
            .plain("name", Strategy::Lww)
            .identity_key(&["name"]),
    ])
}

fn person(g: u128, field: &str, value: Value, wall_ms: u64) -> Change {
    at("people", gid(g), field, value, wall_ms)
}

fn by_node(g: u128, field: &str, value: Value, wall_ms: u64, counter: u32, node: u128) -> Change {
    Change {
        clock: reading(wall_ms, counter, node),
        ..person(g, field, value, wall_ms)
    }
}

fn joined(a: &[Change], b: &[Change]) -> Vec<Change> {
    a.iter().chain(b).cloned().collect()
}

fn identity_cases() -> Vec<(&'static str, Vec<Change>)> {
    let shared_email = vec![
        person(1, "email", text("a@x"), 1),
        person(2, "email", text("a@x"), 2),
        person(3, "email", text("b@x"), 3),
    ];
    let three_share = vec![
        person(1, "email", text("a"), 1),
        person(2, "email", text("a"), 2),
        person(3, "email", text("a"), 3),
    ];
    let two_teams = vec![
        at("teams", gid(10), "name", text("Red"), 1),
        at("teams", gid(11), "name", text("Rouge"), 2),
        person(1, "team", Value::Ref(gid(10)), 3),
        person(1, "nick", text("n"), 3),
        person(2, "team", Value::Ref(gid(11)), 4),
        person(2, "nick", text("n"), 4),
    ];
    let badge_of_deleted = vec![
        person(1, "email", text("a"), 1),
        person(2, "email", text("b"), 2),
        person(2, DELETED, Value::Int(1), 3),
        at("badges", gid(20), "person", Value::Ref(gid(1)), 4),
        at("badges", gid(20), "label", text("gold"), 4),
        at("badges", gid(22), "person", Value::Ref(gid(2)), 5),
        at("badges", gid(22), "label", text("gold"), 5),
    ];
    let tags_start = vec![
        at("tags", gid(1), "code", text("X"), 1),
        at("tags", gid(1), "tag", text("T"), 1),
        at("tags", gid(2), "code", text("X"), 2),
        at("tags", gid(3), "code", text("Y"), 3),
        at("tags", gid(3), "tag", text("T"), 3),
    ];
    let alias = |collection: &str, from: u128, to: u128, wall_ms: u64| {
        at(collection, gid(from), ALIAS, Value::Ref(gid(to)), wall_ms)
    };
    let several_nodes = vec![
        by_node(1, "email", text("b"), 5, 0, 7),
        by_node(1, "email", text("a"), 5, 2, 3),
        by_node(2, "email", text("a"), 5, 1, 9),
        by_node(2, "email", text("c"), 5, 1, 2),
        by_node(3, "email", text("c"), 5, 1, 8),
        by_node(4, "email", text("a"), 5, 1, 9),
        by_node(4, "email", text("z"), 5, 1, 9),
    ];
    let tags_joined = vec![
        at("tags", gid(1), "code", text("X"), 1),
        at("tags", gid(2), "code", text("X"), 2),
        alias("tags", 2, 1, 3),
    ];
    vec![
        ("two rows share an email", shared_email.clone()),
        (
            "null and missing identity values agree with nothing",
            vec![
                person(1, "email", Value::Null, 1),
                person(2, "email", Value::Null, 2),
                person(3, "nick", text("n"), 3),
                person(4, "nick", text("n"), 4),
            ],
        ),
        (
            "values equal as numbers but of different kinds",
            vec![
                person(1, "email", Value::Int(5), 1),
                person(2, "email", Value::Ref(gid(5)), 2),
                person(3, "email", text("5"), 3),
                person(4, "email", Value::Blob(vec![53]), 4),
                person(5, "email", Value::Int(5), 5),
                person(6, "email", Value::Int(6), 6),
                person(7, "email", Value::Blob(vec![53]), 7),
                person(8, "email", text("5"), 8),
            ],
        ),
        (
            "an alias of the reported pair leaves none",
            joined(&shared_email, &[alias("people", 2, 1, 4)]),
        ),
        ("three rows share an email", three_share.clone()),
        (
            "a merge of two leaves the third reported",
            joined(&three_share, &[alias("people", 2, 1, 4)]),
        ),
        (
            "a merge of two, then of the third",
            joined(
                &three_share,
                &[alias("people", 2, 1, 4), alias("people", 3, 2, 5)],
            ),
        ),
        ("several nodes and counters", several_nodes.clone()),
        (
            "several nodes and counters, then a record",
            joined(
                &several_nodes,
                &[by_node(2, ALIAS, Value::Ref(gid(1)), 6, 3, 4)],
            ),
        ),
        (
            "an alias from the smaller gid to the larger",
            joined(&shared_email, &[alias("people", 1, 2, 4)]),
        ),
        (
            "an alias naming a gid of another collection",
            vec![
                person(1, "email", text("a"), 1),
                at("teams", gid(10), "name", text("Red"), 2),
                alias("people", 1, 10, 3),
                person(2, "email", text("a"), 4),
            ],
        ),
        (
            "an alias to a gid nothing else mentions",
            vec![
                person(1, "email", text("a"), 1),
                person(2, "email", text("a"), 2),
                alias("people", 1, 99, 3),
            ],
        ),
        ("tags joined by an alias", tags_joined.clone()),
        (
            "one gid used in two collections leaves its alias ignored",
            joined(&tags_joined, &[at("aa", gid(2), "name", text("z"), 0)]),
        ),
        ("a key through references to two teams", two_teams.clone()),
        (
            "aliasing the teams makes their people agree",
            joined(&two_teams, &[alias("teams", 11, 10, 5)]),
        ),
        (
            "teams with one name",
            vec![
                at("teams", gid(10), "name", text("Red"), 1),
                at("teams", gid(11), "name", text("Red"), 2),
            ],
        ),
        (
            "a reference to a deleted team reads null",
            vec![
                at("teams", gid(12), "name", text("Gone"), 1),
                at("teams", gid(12), DELETED, Value::Int(1), 2),
                person(1, "team", Value::Ref(gid(12)), 3),
                person(1, "nick", text("n"), 3),
                person(2, "team", Value::Ref(gid(12)), 4),
                person(2, "nick", text("n"), 4),
            ],
        ),
        (
            "a key in a together set",
            vec![
                person(1, "x", text("p"), 1),
                person(1, "y", Value::Int(1), 1),
                person(2, "x", text("p"), 2),
                person(2, "y", Value::Int(2), 3),
                person(3, "x", text("p"), 4),
                person(3, "y", Value::Int(3), 4),
            ],
        ),
        (
            "a Max field in a key",
            vec![
                person(1, "code", Value::Int(3), 1),
                person(1, "code", Value::Int(7), 2),
                person(1, "nick", text("n"), 1),
                person(2, "code", Value::Int(7), 1),
                person(2, "nick", text("n"), 2),
                person(3, "code", Value::Int(9), 1),
                person(3, "code", Value::Int(3), 2),
                person(3, "nick", text("n"), 1),
            ],
        ),
        (
            "badges of one person",
            vec![
                person(1, "email", text("a"), 1),
                at("badges", gid(20), "person", Value::Ref(gid(1)), 2),
                at("badges", gid(20), "label", text("gold"), 2),
                at("badges", gid(21), "person", Value::Ref(gid(1)), 3),
                at("badges", gid(21), "label", text("gold"), 3),
                at("badges", gid(22), "person", Value::Ref(gid(1)), 4),
                at("badges", gid(22), "label", text("silver"), 4),
            ],
        ),
        ("a badge of a deleted person", badge_of_deleted.clone()),
        (
            "merging the people shows the badge and reports it",
            joined(&badge_of_deleted, &[alias("people", 2, 1, 6)]),
        ),
        ("tags reported twice", tags_start.clone()),
        (
            "tags after aliasing 2 to 1",
            joined(&tags_start, &[alias("tags", 2, 1, 10)]),
        ),
        (
            "tags after aliasing 2 to 1, then 3 to 1",
            joined(
                &tags_start,
                &[alias("tags", 2, 1, 10), alias("tags", 3, 1, 11)],
            ),
        ),
        (
            "tags after aliasing 3 to 1 first",
            joined(&tags_start, &[alias("tags", 3, 1, 10)]),
        ),
    ]
}

/// Keys of unusual shapes: one naming a field twice, two sharing a `Max` field, one on an owner,
/// one on a reference into its own collection. Collections in name order.
fn key_shapes() -> Schema {
    Schema::new(vec![
        Collection::minted("boxes")
            .plain("n", Strategy::Lww)
            .identity_key(&["n"]),
        Collection::minted("codes")
            .plain("code", Strategy::Lww)
            .identity_key(&["code", "code"]),
        Collection::minted("items")
            .owner("box", "boxes")
            .identity_key(&["box"]),
        Collection::minted("links")
            .reference("peer", "links")
            .identity_key(&["peer"]),
        Collection::minted("pairs")
            .plain("a", Strategy::Lww)
            .plain("b", Strategy::Max)
            .plain("c", Strategy::Lww)
            .plain("d", Strategy::Lww)
            .together(&["c", "d"])
            .identity_key(&["a", "b"])
            .identity_key(&["b", "c"]),
        Collection::minted("zz").plain("n", Strategy::Lww),
    ])
}

fn key_cases() -> Vec<(&'static str, Vec<Change>)> {
    let a = |c: &str, g: u128, f: &str, v: Value, w: u64| at(c, gid(g), f, v, w);
    let nc = |c: &str, g: u128, f: &str, v: Value, w: u64, k: u32, n: u128| Change {
        clock: reading(w, k, n),
        ..at(c, gid(g), f, v, w)
    };
    let r = |g: u128| Value::Ref(gid(g));
    let i = Value::Int;
    vec![
        (
            "a key naming one field twice",
            vec![
                a("codes", 1, "code", text("k"), 1),
                a("codes", 2, "code", text("k"), 2),
                a("codes", 3, "code", Value::Null, 3),
                a("codes", 4, "code", text("j"), 4),
            ],
        ),
        (
            "two keys sharing a greatest-value field, one left null by its set",
            vec![
                a("pairs", 1, "a", text("x"), 1),
                a("pairs", 1, "b", i(5), 1),
                a("pairs", 2, "a", text("y"), 2),
                a("pairs", 2, "b", i(5), 2),
                a("pairs", 1, "c", text("q"), 3),
                a("pairs", 1, "d", i(1), 3),
                a("pairs", 2, "c", text("q"), 4),
                a("pairs", 2, "d", i(2), 5),
                a("pairs", 3, "b", i(5), 1),
                a("pairs", 3, "c", text("q"), 6),
                a("pairs", 3, "d", i(3), 6),
                a("pairs", 4, "a", text("x"), 1),
                a("pairs", 4, "b", i(2), 1),
                a("pairs", 4, "b", i(5), 9),
            ],
        ),
        (
            "a greatest value is never lowered",
            vec![
                a("pairs", 5, "b", i(9), 1),
                a("pairs", 5, "b", i(1), 2),
                a("pairs", 5, "a", text("m"), 1),
                a("pairs", 6, "a", text("m"), 2),
                a("pairs", 6, "b", i(9), 3),
            ],
        ),
        (
            "an owner key whose owner is deleted",
            vec![
                a("boxes", 50, "n", text("B"), 1),
                a("boxes", 50, DELETED, i(1), 2),
                a("items", 1, "box", r(50), 3),
                a("items", 2, "box", r(50), 4),
            ],
        ),
        (
            "an owner key whose owners are aliased",
            vec![
                a("boxes", 50, "n", text("B"), 1),
                a("boxes", 51, "n", text("C"), 2),
                a("items", 1, "box", r(50), 3),
                a("items", 2, "box", r(51), 4),
                a("boxes", 51, ALIAS, r(50), 5),
            ],
        ),
        (
            "an owner live through another member of its group",
            vec![
                a("boxes", 50, "n", text("B"), 1),
                a("boxes", 50, DELETED, i(1), 2),
                a("boxes", 51, "n", text("B"), 3),
                a("items", 1, "box", r(50), 4),
                a("items", 2, "box", r(51), 5),
                a("boxes", 51, ALIAS, r(50), 6),
            ],
        ),
        (
            "owners with one name, not aliased",
            vec![
                a("boxes", 50, "n", text("B"), 1),
                a("boxes", 50, DELETED, i(1), 2),
                a("boxes", 51, "n", text("B"), 3),
                a("items", 1, "box", r(50), 4),
                a("items", 2, "box", r(51), 5),
            ],
        ),
        (
            "an owner key null or naming nothing",
            vec![
                a("items", 1, "box", Value::Null, 1),
                a("items", 2, "box", Value::Null, 2),
                a("items", 3, "box", r(77), 3),
                a("items", 4, "box", r(77), 4),
            ],
        ),
        (
            "a reference to itself and a chain",
            vec![
                a("links", 1, "peer", r(1), 1),
                a("links", 2, "peer", r(1), 2),
                a("links", 3, "peer", r(2), 3),
                a("links", 4, "peer", r(3), 4),
            ],
        ),
        (
            "a chain of references, aliased",
            vec![
                a("links", 1, "peer", r(1), 1),
                a("links", 2, "peer", r(1), 2),
                a("links", 3, "peer", r(2), 3),
                a("links", 4, "peer", r(3), 4),
                a("links", 3, ALIAS, r(2), 5),
                a("links", 4, ALIAS, r(3), 6),
            ],
        ),
        (
            "an alias cycle and an alias to itself",
            vec![
                a("links", 9, "peer", Value::Null, 1),
                a("links", 1, "peer", r(9), 2),
                a("links", 2, "peer", r(9), 3),
                a("links", 1, ALIAS, r(2), 4),
                a("links", 2, ALIAS, r(1), 5),
                a("links", 9, ALIAS, r(9), 6),
                a("links", 3, "peer", r(9), 7),
            ],
        ),
        (
            "a reference into another collection reads null",
            vec![
                a("boxes", 50, "n", text("B"), 1),
                a("links", 1, "peer", r(50), 2),
                a("links", 2, "peer", r(50), 3),
            ],
        ),
        (
            "an alias to a deleted gid",
            vec![
                a("codes", 1, "code", text("k"), 1),
                a("codes", 2, "code", text("k"), 2),
                a("codes", 2, DELETED, i(1), 3),
                a("codes", 3, "code", text("k"), 4),
                a("codes", 3, ALIAS, r(2), 5),
            ],
        ),
        (
            "unencodable clocks and the largest encodable one",
            vec![
                a("codes", 1, "code", text("k"), 1),
                a("codes", 2, "code", text("k"), 2),
                a("codes", 2, ALIAS, r(1), WALL_MAX + 1),
                a("codes", 3, "code", text("k"), WALL_MAX + 1),
                a("codes", 3, "code", text("j"), 3),
                a("codes", 4, "code", text("j"), WALL_MAX),
            ],
        ),
        (
            "a gid used first in another collection",
            vec![
                a("codes", 7, "code", text("k"), 5),
                a("zz", 7, "n", text("z"), 4),
                a("codes", 8, "code", text("k"), 6),
                a("codes", 8, ALIAS, r(7), 7),
                a("codes", 9, "code", text("k"), 8),
            ],
        ),
        (
            "a gid used in two collections at one clock",
            vec![
                a("codes", 7, "code", text("k"), 5),
                a("zz", 7, "n", text("z"), 5),
                a("codes", 8, "code", text("k"), 6),
            ],
        ),
        (
            "the largest counters and nodes",
            vec![
                nc("codes", 1, "code", text("p"), 5, 0, 1),
                nc("codes", 1, "code", text("q"), 5, 0, 2),
                nc("codes", 2, "code", text("q"), 5, 1, 0),
                nc("codes", 2, "code", text("p"), 5, 0, 3),
                nc("codes", 3, "code", text("p"), 5, 0, 1),
                nc("codes", 3, "code", text("r"), 5, 0, 1),
                nc("codes", 4, "code", text("r"), 5, u32::MAX, 0),
                nc("codes", 5, "code", text("q"), 4, u32::MAX, u128::MAX),
            ],
        ),
        (
            "deleted, restored, and an invalid tombstone",
            vec![
                a("codes", 1, "code", text("k"), 1),
                a("codes", 1, DELETED, i(1), 2),
                a("codes", 1, DELETED, i(0), 3),
                a("codes", 2, "code", text("k"), 4),
                a("codes", 2, DELETED, i(2), 5),
                a("codes", 3, "code", text("k"), 6),
                a("codes", 3, DELETED, i(1), 7),
                a("codes", 3, DELETED, i(0), 7),
            ],
        ),
        (
            "an alias chain with a repeat",
            vec![
                a("codes", 1, "code", text("k"), 1),
                a("codes", 2, "code", text("k"), 2),
                a("codes", 3, "code", text("k"), 3),
                a("codes", 4, "code", text("k"), 4),
                a("codes", 5, "code", text("k"), 5),
                a("codes", 4, ALIAS, r(2), 6),
                a("codes", 5, ALIAS, r(4), 7),
                a("codes", 5, ALIAS, r(4), 8),
            ],
        ),
        (
            "blobs and the largest gid",
            vec![
                a("boxes", u128::MAX, "n", Value::Blob(vec![1, 2]), 1),
                a("boxes", 0, "n", Value::Blob(vec![1, 2]), 2),
                a("boxes", 5, "n", Value::Blob(vec![1]), 3),
                a("boxes", 6, "n", i(-3), 4),
                a("boxes", 7, "n", i(-3), 5),
            ],
        ),
    ]
}

fn print_full(schema: &Schema, changes: &[Change]) {
    for (collection, rows) in &view(schema, changes).collections {
        for (g, row) in rows {
            let fields: Vec<String> = row
                .iter()
                .map(|(f, v)| format!("{f}={}", show(v)))
                .collect();
            println!(
                "{collection} {} {}",
                u128::from_be_bytes(g.0),
                fields.join(" ")
            );
        }
    }
}

enum Event {
    Tick(u64),
    Observe(Hlc),
}

fn clock_cases() -> Vec<(&'static str, Hlc, Vec<Event>)> {
    use Event::{Observe, Tick};
    vec![
        (
            "ticks and observes",
            reading(0, 0, 1),
            vec![
                Tick(1000),
                Tick(900),
                Observe(reading(5000, 3, 2)),
                Tick(10),
                Observe(reading(4000, 0, 2)),
                Tick(5001),
            ],
        ),
        (
            "full counter carries",
            reading(5, u32::MAX, 1),
            vec![Tick(5), Tick(0)],
        ),
        (
            "carries into the last millisecond",
            reading(WALL_MAX - 1, u32::MAX, 1),
            vec![Tick(0), Tick(0)],
        ),
        (
            "the last millisecond is not observed",
            reading(0, 0, 1),
            vec![
                Tick(1000),
                Observe(reading(WALL_MAX, 5, 7)),
                Tick(1000),
                Observe(reading(WALL_MAX, u32::MAX, 7)),
                Tick(1000),
            ],
        ),
        (
            "beyond the text form is not observed",
            reading(WALL_MAX, 5, 1),
            vec![
                Observe(reading(WALL_MAX + 1, 0, 2)),
                Tick(0),
                Observe(reading(u64::MAX, 0, 2)),
                Tick(0),
            ],
        ),
        (
            "a clock that issued every reading repeats the last",
            reading(WALL_MAX, u32::MAX, 1),
            vec![Tick(0), Tick(WALL_MAX), Tick(u64::MAX)],
        ),
    ]
}

fn main() {
    let schema = Schema::new(vec![
        Collection::minted("things")
            .plain("high", Strategy::Max)
            .field("link", FieldKind::Reference("things".into()), Strategy::Lww)
            .plain("title", Strategy::Lww),
    ]);
    schema.check().expect("valid schema");
    let cases: Vec<(&str, Vec<Change>)> = vec![
        (
            "later write wins",
            vec![ch(1, "title", text("a"), 1), ch(1, "title", text("b"), 2)],
        ),
        (
            "greater value wins",
            vec![
                ch(1, "high", Value::Int(3), 2),
                ch(1, "high", Value::Int(9), 1),
            ],
        ),
        (
            "alias joins",
            vec![
                ch(1, "title", text("a"), 1),
                ch(2, "title", text("b"), 2),
                ch(2, ALIAS, Value::Ref(gid(1)), 3),
            ],
        ),
        (
            "deleted",
            vec![
                ch(1, "title", text("a"), 1),
                ch(1, DELETED, Value::Int(1), 2),
            ],
        ),
        (
            "restored",
            vec![
                ch(1, "title", text("a"), 1),
                ch(1, DELETED, Value::Int(1), 2),
                ch(1, DELETED, Value::Int(0), 3),
            ],
        ),
        (
            "deleted member",
            vec![
                ch(1, "title", text("a"), 1),
                ch(2, "title", text("b"), 2),
                ch(2, ALIAS, Value::Ref(gid(1)), 3),
                ch(2, DELETED, Value::Int(1), 4),
            ],
        ),
        (
            "references",
            vec![
                ch(1, "link", Value::Ref(gid(3)), 1),
                ch(2, "title", text("x"), 2),
                ch(3, ALIAS, Value::Ref(gid(2)), 3),
                ch(4, "link", Value::Ref(gid(7)), 4),
                ch(5, "link", Value::Int(1), 5),
            ],
        ),
        (
            "reference to deleted",
            vec![
                ch(1, "link", Value::Ref(gid(2)), 1),
                ch(2, DELETED, Value::Int(1), 2),
            ],
        ),
        (
            "ignored aliases",
            vec![
                ch(1, "title", text("a"), 1),
                ch(1, ALIAS, Value::Ref(gid(1)), 2),
                ch(2, ALIAS, Value::Ref(gid(8)), 3),
                ch(3, ALIAS, Value::Int(1), 4),
            ],
        ),
        (
            "chain",
            vec![
                ch(5, "title", text("e"), 1),
                ch(4, ALIAS, Value::Ref(gid(5)), 2),
                ch(3, ALIAS, Value::Ref(gid(4)), 3),
                ch(3, "high", Value::Int(2), 4),
                ch(4, "high", text("z"), 5),
            ],
        ),
        (
            "tombstones neither 0 nor 1",
            vec![
                ch(1, "title", text("a"), 1),
                ch(1, DELETED, Value::Int(1), 2),
                ch(1, DELETED, Value::Int(2), 3),
                ch(2, "title", text("b"), 4),
                ch(2, DELETED, text("1"), 5),
                ch(3, DELETED, Value::Int(-1), 6),
                ch(4, DELETED, Value::Null, 7),
            ],
        ),
        (
            "an exact tie goes to the greater value",
            vec![
                ch(1, "title", text("b"), 1),
                ch(1, "title", text("a"), 1),
                ch(2, "title", text("a"), 1),
                ch(2, "title", text("b"), 1),
                ch(3, "high", Value::Int(4), 1),
                ch(3, "link", Value::Ref(gid(2)), 1),
                ch(3, "link", Value::Ref(gid(1)), 1),
            ],
        ),
        (
            "a tie between members goes to the greater value",
            vec![
                ch(1, "title", text("a"), 1),
                ch(2, "title", text("b"), 1),
                ch(2, ALIAS, Value::Ref(gid(1)), 2),
            ],
        ),
        (
            "a tombstone tie deletes",
            vec![
                ch(1, "title", text("a"), 1),
                ch(1, DELETED, Value::Int(0), 2),
                ch(1, DELETED, Value::Int(1), 2),
                ch(2, "title", text("b"), 1),
                ch(2, DELETED, Value::Int(1), 2),
                ch(2, DELETED, Value::Int(0), 2),
            ],
        ),
    ];
    for (name, changes) in &cases {
        println!("case {name}");
        for (g, row) in view(&schema, changes).rows("things") {
            let fields: Vec<String> = row
                .iter()
                .map(|(f, v)| format!("{f}={}", show(v)))
                .collect();
            println!("{} {}", u128::from_be_bytes(g.0), fields.join(" "));
        }
    }
    for (name, changes) in &cases {
        println!("full case {name}");
        print_full(&schema, changes);
    }
    let library = library();
    library.check().expect("valid schema");
    for (name, changes) in &full_cases() {
        println!("full case {name}");
        print_full(&library, changes);
    }
    let identities = identities();
    identities.check().expect("valid schema");
    for (name, changes) in &identity_cases() {
        println!("identity case {name}");
        print_full(&identities, changes);
        for (c, a, b) in unmerged_identities(&identities, &view(&identities, changes)) {
            println!(
                "unmerged {c} {} {}",
                u128::from_be_bytes(a.0),
                u128::from_be_bytes(b.0)
            );
        }
    }
    let shapes = key_shapes();
    shapes.check().expect("valid schema");
    for (name, changes) in &key_cases() {
        println!("key case {name}");
        print_full(&shapes, changes);
        for (c, a, b) in unmerged_identities(&shapes, &view(&shapes, changes)) {
            println!(
                "unmerged {c} {} {}",
                u128::from_be_bytes(a.0),
                u128::from_be_bytes(b.0)
            );
        }
    }
    for (name, collections) in schema_cases() {
        let verdict = match Schema::new(collections).check() {
            Ok(()) => "accepted",
            Err(_) => "refused",
        };
        println!("schema {name}: {verdict}");
    }
    for (name, start, events) in clock_cases() {
        println!("clock {name}");
        let mut clock = Clock::resume(start);
        for event in events {
            match event {
                Event::Tick(wall_ms) => {
                    let r = clock.tick(wall_ms);
                    println!("tick {wall_ms}: {}", show_reading(&r));
                }
                Event::Observe(remote) => {
                    clock.observe(&remote);
                    println!(
                        "observe {}: {}",
                        show_reading(&remote),
                        show_reading(&clock.last())
                    );
                }
            }
        }
    }
}
