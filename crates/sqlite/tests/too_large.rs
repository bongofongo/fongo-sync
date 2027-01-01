//! A row whose pending write holds a change too large for any envelope the server takes is held
//! back whole by every collect of a replica that knows the limit, and taken whole once it fits.

mod support;

use fongo_sync_sqlite::core::{Change, DELETED, Gid, Value};
use fongo_sync_sqlite::{Collection, Error, FileRef, Refusal, Registry, Replica, TooLarge};
use sqlx::SqliteConnection;
use support::Counted;
use support::peer::{Peer, later, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, cover BLOB)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
];

const MAX: u64 = 400;

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .file("cover")
            .identity(&["isbn"]),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
    ])
    .unwrap()
}

async fn peer() -> Peer {
    let mut peer = Peer::new(SCHEMA, registry()).await;
    peer.replica = Replica::new(registry()).with_max_envelope(Some(MAX));
    peer.checking = false;
    peer
}

fn long() -> String {
    "x".repeat(500)
}

/// What the outbox holds, acknowledged.
async fn sent(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    outbox.changes
}

fn names(too_large: &[TooLarge]) -> Vec<(&str, &str, &str)> {
    too_large
        .iter()
        .map(|t| (t.collection.as_str(), t.key.as_str(), t.field.as_str()))
        .collect()
}

/// Use the actual outbox for the boundary, including the collection and field names.
fn sealed(change: &Change) -> usize {
    fongo_sync_protocol::sealed_len(
        fongo_sync_protocol::encode_batch(std::slice::from_ref(change)).len(),
    )
}

#[tokio::test]
async fn fixed_width_values_and_removals_wait_until_the_whole_change_fits() {
    let field = "measurement_in_millimetres";
    let schema = ["CREATE TABLE t (id INTEGER PRIMARY KEY, measurement_in_millimetres)"];
    let registry = || Registry::new(vec![Collection::minted("t", "t", "id").field(field)]).unwrap();
    for (sql, name) in [
        ("INSERT INTO t (id) VALUES (1)", DELETED),
        ("UPDATE t SET measurement_in_millimetres = 1", field),
        ("UPDATE t SET measurement_in_millimetres = 1.5", field),
        ("UPDATE t SET measurement_in_millimetres = NULL", field),
        ("DELETE FROM t", DELETED),
    ] {
        let mut peers = [
            Peer::new(&schema, registry()).await,
            Peer::new(&schema, registry()).await,
        ];
        for p in &mut peers {
            if !sql.starts_with("INSERT") {
                p.run("INSERT INTO t VALUES (1, 2)").await;
                p.replica.collect(&mut p.conn).await.unwrap();
                sent(&p.replica, &mut p.conn).await;
            }
            p.run(sql).await;
        }
        let [free, p] = &mut peers;
        free.replica.collect(&mut free.conn).await.unwrap();
        let original = sent(&free.replica, &mut free.conn).await;
        assert_eq!(original.len(), 1);
        let bytes = sealed(&original[0]);
        p.replica
            .record_max_envelope(&mut p.conn, Some(bytes as u64 - 1))
            .await
            .unwrap();
        let held = p.replica.collect_reported(&mut p.conn).await.unwrap();
        assert_eq!(names(&held.too_large), [("t", "[1]", name)], "{sql}");
        assert_eq!(held.too_large[0].bytes, bytes);
        assert!(sent(&p.replica, &mut p.conn).await.is_empty());
        p.replica
            .record_max_envelope(&mut p.conn, Some(bytes as u64))
            .await
            .unwrap();
        let taken = p.replica.collect_reported(&mut p.conn).await.unwrap();
        assert!(taken.too_large.is_empty(), "{sql}");
        let out = sent(&p.replica, &mut p.conn).await;
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].value, original[0].value);
        assert_eq!(sealed(&out[0]), bytes);
    }
}

/// A local reference is an integer, but its change carries a larger gid. A child
/// marked before its parent must not be sent with a gid the parent never takes.
#[tokio::test]
async fn a_reference_too_large_as_a_gid_holds_back_the_rows_naming_its_row() {
    let schema = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES t(id))",
        "CREATE TABLE child (id INTEGER PRIMARY KEY, r INTEGER REFERENCES t(id))",
    ];
    let registry = || {
        Registry::new(vec![
            Collection::minted("t", "t", "id").reference("parent_id", "t"),
            Collection::minted("child", "child", "id").reference("r", "t"),
        ])
        .unwrap()
    };
    let mut free = Peer::new(&schema, registry()).await;
    let mut p = Peer::new(&schema, registry()).await;
    for peer in [&mut free, &mut p] {
        peer.run("INSERT INTO t VALUES (1, NULL), (2, NULL)").await;
        peer.run("INSERT INTO child VALUES (1, 2)").await;
        peer.run("UPDATE t SET parent_id = 1 WHERE id = 2").await;
    }
    free.replica.collect(&mut free.conn).await.unwrap();
    let original = sent(&free.replica, &mut free.conn).await;
    let bytes = sealed(original.iter().find(|c| c.field == "parent_id").unwrap());
    assert!(
        original
            .iter()
            .filter(|c| c.field != "parent_id")
            .all(|c| sealed(c) < bytes)
    );
    p.replica
        .record_max_envelope(&mut p.conn, Some(bytes as u64 - 1))
        .await
        .unwrap();
    let held = p.replica.collect_reported(&mut p.conn).await.unwrap();
    assert_eq!(names(&held.too_large), [("t", "[2]", "parent_id")]);
    assert_eq!(held.too_large[0].bytes, bytes);
    let out = sent(&p.replica, &mut p.conn).await;
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(p.replica.uncollected_rows(&mut p.conn, 5).await.unwrap(), 2);
    p.replica
        .record_max_envelope(&mut p.conn, Some(bytes as u64))
        .await
        .unwrap();
    p.replica.collect(&mut p.conn).await.unwrap();
    let rest = sent(&p.replica, &mut p.conn).await;
    let parent = rest.iter().find(|c| c.field == "parent_id").unwrap();
    assert_eq!(parent.value, Value::Ref(out[0].gid));
    assert_eq!(
        rest.iter().find(|c| c.field == "r").unwrap().value,
        Value::Ref(parent.gid)
    );
    assert_eq!(p.replica.uncollected_rows(&mut p.conn, 5).await.unwrap(), 0);
}

/// Reusing a natural key clears the old values, including a whole set whose
/// fields are all NULL in the new row. No one field need exceed the limit.
#[tokio::test]
async fn recreating_a_row_waits_if_the_implicit_nulls_do_not_fit_together() {
    let schema = ["CREATE TABLE t (k TEXT PRIMARY KEY NOT NULL, a TEXT, b TEXT, c TEXT)"];
    let registry = Registry::new(vec![
        Collection::natural("t", "t", &["k"])
            .field("k")
            .field("a")
            .field("b")
            .field("c")
            .together(&["a", "b", "c"]),
    ])
    .unwrap();
    let mut p = Peer::new(&schema, registry).await;
    for sql in ["INSERT INTO t VALUES ('k', '1', '2', '3')", "DELETE FROM t"] {
        p.run(sql).await;
        p.replica.collect(&mut p.conn).await.unwrap();
        sent(&p.replica, &mut p.conn).await;
    }
    p.replica
        .record_max_envelope(&mut p.conn, Some(250))
        .await
        .unwrap();
    p.run("INSERT INTO t (k) VALUES ('k')").await;
    let held = p.replica.collect_reported(&mut p.conn).await.unwrap();
    assert_eq!(names(&held.too_large), [("t", r#"["k"]"#, "a")]);
    assert!(sent(&p.replica, &mut p.conn).await.is_empty());
    let bytes = held.too_large[0].bytes;
    p.replica
        .record_max_envelope(&mut p.conn, Some(bytes as u64))
        .await
        .unwrap();
    p.replica.collect(&mut p.conn).await.unwrap();
    let resets: Vec<_> = sent(&p.replica, &mut p.conn)
        .await
        .into_iter()
        .filter(|c| c.value == Value::Null)
        .collect();
    assert_eq!(resets.len(), 3);
    assert!(resets.iter().all(|c| sealed(c) < 250));
    assert_eq!(
        fongo_sync_protocol::sealed_len(fongo_sync_protocol::encode_batch(&resets).len()),
        bytes
    );
}

#[tokio::test]
async fn a_collect_holds_the_row_back_whole_until_it_fits() {
    let mut a = peer().await;
    let replica = a.replica.clone();
    let c = &mut a.conn;
    support::peer::later();
    sqlx::query("INSERT INTO books (title, isbn, cover) VALUES (?1, 'a', ?2)")
        .bind(long())
        .bind(FileRef::of(&[1; 3]).encode())
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query("INSERT INTO books (title) VALUES ('Middlemarch')")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert_eq!(names(&collected.too_large), [("books", "[1]", "title")]);
    assert!(collected.too_large[0].bytes as u64 > MAX);
    assert_eq!(collected.too_large[0].max, MAX);
    assert!(collected.files.added.is_empty(), "{:?}", collected.files);
    assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 1);
    let out = sent(&replica, c).await;
    assert!(
        out.iter()
            .all(|ch| ch.value != Value::Text("a".into()) && ch.field != "cover"),
        "{out:?}"
    );
    assert!(replica.files_to_claim(c).await.unwrap().is_empty());
    // Applying nothing collects too, and reports it again.
    let applied = replica.apply(c, &[]).await.unwrap();
    assert_eq!(names(&applied.too_large), [("books", "[1]", "title")]);
    // A replica that knows no limit takes it, as before.
    assert_eq!(Replica::new(registry()).max_envelope(), None);

    sqlx::query("UPDATE books SET title = 'Romola' WHERE id = 1")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert!(collected.too_large.is_empty());
    assert_eq!(collected.files.added, [FileRef::of(&[1; 3])]);
    let out = sent(&replica, c).await;
    let fields: Vec<&str> = out.iter().map(|ch| ch.field.as_str()).collect();
    assert!(
        ["title", "isbn", "cover"]
            .iter()
            .all(|f| fields.contains(f)),
        "{out:?}"
    );
}

/// A row held back takes part in no declaration, either kept or folded, and no merge by
/// identity, and a resend sends nothing of its pending write.
#[tokio::test]
async fn a_row_held_for_its_size_is_neither_declared_nor_resent() {
    let mut a = peer().await;
    let replica = a.replica.clone();
    let c = &mut a.conn;
    for sql in [
        "INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'a')",
        "INSERT INTO books (title) VALUES ('Romola')",
    ] {
        sqlx::query(sql).execute(&mut *c).await.unwrap();
    }
    replica.collect(c).await.unwrap();
    sent(&replica, c).await;
    sqlx::query("INSERT INTO books (title, isbn) VALUES (?1, 'a')")
        .bind(long())
        .execute(&mut *c)
        .await
        .unwrap();
    sqlx::query("UPDATE books SET title = ?1 WHERE id = 2")
        .bind(long())
        .execute(&mut *c)
        .await
        .unwrap();
    // The new row shares an identity with book 1, but is merged with nothing while held.
    let before = dump(c).await;
    for (keep, fold, held) in [
        ("[1]", "[3]", "[3]"),
        ("[3]", "[1]", "[3]"),
        ("[1]", "[2]", "[2]"),
        ("[2]", "[1]", "[2]"),
    ] {
        let refused = replica.declare_same(c, "books", keep, fold).await;
        assert!(
            matches!(&refused, Err(Error::Refused(Refusal::TooLarge { key })) if key == held),
            "{refused:?}"
        );
    }
    assert_eq!(dump(c).await, before);
    assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 2);
    let resent = replica.resend(c).await.unwrap();
    let out = sent(&replica, c).await;
    assert_eq!(out.len(), resent);
    assert!(
        out.iter().all(|ch| ch.value != Value::Text(long())),
        "{out:?}"
    );
    let shown: Vec<String> =
        sqlx::query_scalar("SELECT CAST(length(title) AS TEXT) FROM books ORDER BY id")
            .fetch_all(&mut *c)
            .await
            .unwrap();
    assert_eq!(shown, ["11", "500", "500"]);

    // Shortened, the new row is one with book 1 by its identity, and book 2 can be declared.
    sqlx::query("UPDATE books SET title = 'Felix Holt' WHERE id IN (2, 3)")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert!(collected.too_large.is_empty(), "{collected:?}");
    assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 0);
    // The merge keeps either row, by the order of the two ids.
    let kept: Vec<String> =
        sqlx::query_scalar("SELECT '[' || id || ']' FROM books WHERE isbn = 'a'")
            .fetch_all(&mut *c)
            .await
            .unwrap();
    assert_eq!(kept.len(), 1, "{kept:?}");
    replica
        .declare_same(c, "books", &kept[0], "[2]")
        .await
        .unwrap();
    let titles: Vec<String> = sqlx::query_scalar("SELECT title FROM books ORDER BY id")
        .fetch_all(&mut *c)
        .await
        .unwrap();
    assert_eq!(titles, ["Felix Holt"]);
}

/// Every object in the schema and every row of every table, the kernel's included.
async fn dump(conn: &mut SqliteConnection) -> Vec<String> {
    let mut out: Vec<String> = support::rows(conn, "SELECT * FROM sqlite_master", &[])
        .await
        .into_iter()
        .map(|row| format!("sqlite_master {row:?}"))
        .collect();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY 1",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    for t in tables {
        for row in support::rows(conn, &format!("SELECT * FROM \"{t}\""), &[]).await {
            out.push(format!("{t} {row:?}"));
        }
    }
    out.sort();
    out
}

/// Whether the outbox holds a text longer than the limit allows.
async fn long_in_outbox(replica: &Replica, conn: &mut SqliteConnection) -> bool {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    outbox
        .changes
        .iter()
        .any(|ch| matches!(&ch.value, Value::Text(t) if t.len() > 400))
}

/// The limit a sync records holds for every collect on the database, by a replica that sets
/// none of its own, as the application's is on its next open: an install, an install in steps, a
/// suspend and resume, a declaration, a collect and a step of one.
#[tokio::test]
async fn a_recorded_limit_holds_for_every_replica() {
    for what in [
        "install",
        "install_step",
        "resume",
        "declare",
        "collect",
        "collect_step",
        "apply",
    ] {
        let mut a = Peer::new(SCHEMA, registry()).await;
        a.checking = false;
        let app = Replica::new(registry());
        let c = &mut a.conn;
        assert_eq!(app.recorded_max_envelope(c).await.unwrap(), None);
        assert!(app.record_max_envelope(c, Some(MAX)).await.unwrap());
        assert!(!app.record_max_envelope(c, Some(MAX)).await.unwrap());
        assert_eq!(app.recorded_max_envelope(c).await.unwrap(), Some(MAX));
        for sql in [
            "INSERT INTO books (title) VALUES ('Romola')",
            "INSERT INTO books (title) VALUES ('Felix')",
        ] {
            sqlx::query(sql).execute(&mut *c).await.unwrap();
        }
        app.collect(c).await.unwrap();
        sent(&app, c).await;
        sqlx::query("UPDATE books SET title = ?1 WHERE id = 1")
            .bind(long())
            .execute(&mut *c)
            .await
            .unwrap();
        match what {
            "install" => {
                let installed = app.install_reported(c).await.unwrap();
                assert_eq!(names(&installed.too_large), [("books", "[1]", "title")]);
            }
            "install_step" => while app.install_step(c, 1).await.unwrap().more {},
            "resume" => {
                app.suspend(c).await.unwrap();
                app.resume(c, fongo_sync_sqlite::Resume::Send)
                    .await
                    .unwrap();
            }
            "declare" => {
                app.declare_same(c, "books", "[2]", "[1]")
                    .await
                    .unwrap_err();
                app.declare_same(c, "books", "[1]", "[2]")
                    .await
                    .unwrap_err();
            }
            "collect" => {
                let collected = app.collect_reported(c).await.unwrap();
                assert_eq!(names(&collected.too_large), [("books", "[1]", "title")]);
            }
            "collect_step" => {
                support::collect_in_steps(&app, c, 1).await;
            }
            _ => {
                let applied = app.apply(c, &[]).await.unwrap();
                assert_eq!(names(&applied.too_large), [("books", "[1]", "title")]);
            }
        }
        assert!(!long_in_outbox(&app, c).await, "{what}");
        assert_eq!(app.uncollected_rows(c, 10).await.unwrap(), 1, "{what}");
        // The smaller of the two limits counts; a larger one recorded lets the row go.
        let wider = Replica::new(registry()).with_max_envelope(Some(10_000));
        assert_eq!(wider.collect_reported(c).await.unwrap().too_large.len(), 1);
        assert!(app.record_max_envelope(c, Some(10_000)).await.unwrap());
        let narrower = Replica::new(registry()).with_max_envelope(Some(MAX));
        assert_eq!(
            narrower.collect_reported(c).await.unwrap().too_large.len(),
            1
        );
        assert!(app.record_max_envelope(c, None).await.unwrap());
        assert_eq!(app.recorded_max_envelope(c).await.unwrap(), None);
        assert!(app.collect_reported(c).await.unwrap().too_large.is_empty());
        assert!(long_in_outbox(&app, c).await, "{what}");
    }
}

/// A first install over rows already in the tables holds a long one back by the replica's own
/// limit, whole or in steps. With none, as before any sync has recorded one, the long value is
/// collected into the outbox: the case `ChangeTooLarge` stays for.
#[tokio::test]
async fn a_first_install_over_long_rows() {
    for (limit, steps) in [(Some(MAX), false), (Some(MAX), true), (None, false)] {
        let mut a = Peer::bare(SCHEMA, registry()).await;
        let c = &mut a.conn;
        sqlx::query("INSERT INTO books (title) VALUES (?1), ('short')")
            .bind(long())
            .execute(&mut *c)
            .await
            .unwrap();
        let replica = Replica::new(registry()).with_max_envelope(limit);
        let mut held = Vec::new();
        if steps {
            let mut step = replica.install_step(c, 1).await.unwrap();
            held.extend(step.too_large);
            while step.more {
                step = replica.collect_step(c, 1).await.counted().unwrap();
                held.extend(step.too_large);
            }
        } else {
            held = replica.install_reported(c).await.unwrap().too_large;
        }
        let long = long_in_outbox(&replica, c).await;
        if limit.is_some() {
            assert!(!held.is_empty() && !long, "{held:?}");
            assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 1);
            sqlx::query("UPDATE books SET title = 'fixed' WHERE length(title) > 400")
                .execute(&mut *c)
                .await
                .unwrap();
            assert!(
                replica
                    .collect_reported(c)
                    .await
                    .unwrap()
                    .too_large
                    .is_empty()
            );
            assert_eq!(replica.uncollected_rows(c, 10).await.unwrap(), 0);
        } else {
            assert!(held.is_empty() && long, "{held:?}");
        }
    }
}

const BOOKS: &str =
    "SELECT COALESCE(title, '-') || ' ' || COALESCE(isbn, '-') FROM books ORDER BY 1";

/// Two devices on the same limit, recorded in each database, holding book 1 between them.
async fn pair() -> (Vec<Peer>, Vec<Change>) {
    let mut peers = vec![
        Peer::new(SCHEMA, registry()).await,
        Peer::new(SCHEMA, registry()).await,
    ];
    for p in peers.iter_mut() {
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
    }
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'a')")
        .await;
    settle(&mut peers, &mut hub).await;
    (peers, hub)
}

/// A merge by identity from another device that gives up the local row holding a write back for
/// its size waits, reported as held, and the write is kept; once shortened it reaches every
/// device on the one record. Whichever row the merge keeps, by the order of the two ids, the
/// write survives; the trials see both.
#[tokio::test]
async fn a_merge_by_identity_keeps_a_held_write() {
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..24 {
        let (mut peers, mut hub) = pair().await;
        peers[0]
            .run("INSERT INTO books (title) VALUES ('Romola')")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0]
            .run(&format!(
                "UPDATE books SET title = '{}' WHERE title = 'Romola'",
                long()
            ))
            .await;
        assert!(peers[0].push(&mut hub).await.is_empty());
        later();
        peers[1]
            .run("UPDATE books SET isbn = 'a' WHERE title = 'Romola'")
            .await;
        peers[1].push(&mut hub).await;
        let applied = peers[0].pull(&hub).await;
        assert_eq!(
            peers[0]
                .lines("SELECT CAST(count(*) AS TEXT) FROM books WHERE length(title) = 500")
                .await,
            ["1"]
        );
        seen.insert(applied.held.is_empty());
        settle(&mut peers, &mut hub).await;
        assert!(
            hub.iter()
                .all(|ch| !matches!(&ch.value, Value::Text(t) if t.len() > 400))
        );
        peers[0]
            .run("UPDATE books SET title = 'Felix Holt' WHERE length(title) > 400")
            .await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(same_everywhere(&mut peers, BOOKS).await, ["Felix Holt a"]);
        if seen.len() == 2 {
            return;
        }
    }
    panic!("only one order of the two rows was seen: {seen:?}");
}

/// A write to a row held for its size stays the application's where a change from elsewhere
/// brings the same value: a later change from elsewhere, older than the write, does not replace
/// it, as it does not that of a row never held.
#[tokio::test]
async fn a_held_write_a_change_from_elsewhere_repeats_is_kept() {
    for held in [false, true] {
        let (mut peers, mut hub) = pair().await;
        peers[1].run("UPDATE books SET title = 'Romola'").await;
        peers[1].push(&mut hub).await;
        let first = hub.len();
        later();
        peers[1].run("UPDATE books SET title = 'Felix Holt'").await;
        peers[1].push(&mut hub).await;
        later();
        let isbn = if held { long() } else { "b".to_string() };
        peers[0]
            .run(&format!(
                "UPDATE books SET title = 'Romola', isbn = '{isbn}'"
            ))
            .await;
        peers[0].pull(&hub[..first]).await;
        peers[0].pull(&hub).await;
        peers[0].run("UPDATE books SET isbn = 'a'").await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, BOOKS).await,
            ["Romola a"],
            "held {held}"
        );
    }
}

/// A row the application makes at the key of an entity from elsewhere, held for its size, which
/// an apply then gives the entity, and then deletes or moves to another key, is sent deleted or
/// moved as any row is, collected whole or in steps of one: no collect writes the entity back.
#[tokio::test]
async fn a_row_held_for_its_size_given_an_entity_then_deleted_or_moved_is_sent_so() {
    let schema =
        ["CREATE TABLE w (a INTEGER NOT NULL, b TEXT NOT NULL, v TEXT, PRIMARY KEY (a, b))"];
    let registry = || {
        Registry::new(vec![
            Collection::natural("w", "w", &["a", "b"])
                .field("a")
                .field("b")
                .field("v"),
        ])
        .unwrap()
    };
    let writes: [(&str, &[&str]); 2] = [
        ("DELETE FROM w", &[]),
        ("UPDATE w SET b = 'y', v = 'mine'", &["5 y mine"]),
    ];
    for (write, end) in writes {
        for steps in [false, true] {
            let case = format!("{write}, in steps {steps}");
            let mut peers = vec![
                Peer::new(&schema, registry()).await,
                Peer::new(&schema, registry()).await,
            ];
            for p in peers.iter_mut() {
                p.replica
                    .record_max_envelope(&mut p.conn, Some(MAX))
                    .await
                    .unwrap();
            }
            let mut hub = Vec::new();
            peers[0]
                .run("INSERT INTO w VALUES (5, 'x', 'theirs')")
                .await;
            peers[0].push(&mut hub).await;
            later();
            peers[1]
                .run(&format!("INSERT INTO w VALUES (5, 'x', '{}')", long()))
                .await;
            assert!(peers[1].push(&mut hub).await.is_empty(), "{case}");
            peers[1].pull(&hub).await;
            assert_eq!(
                peers[1]
                    .lines("SELECT CAST(length(v) AS TEXT) FROM w")
                    .await,
                ["500"],
                "{case}"
            );
            later();
            peers[1].run(write).await;
            if steps {
                peers[1].push_in_steps(&mut hub, 1).await;
            } else {
                peers[1].push(&mut hub).await;
            }
            settle(&mut peers, &mut hub).await;
            let rows = "SELECT a || ' ' || b || ' ' || v FROM w ORDER BY 1";
            assert_eq!(same_everywhere(&mut peers, rows).await, end, "{case}");
        }
    }
}

/// The same write, short, and declared: the ordinary path keeps it, and the held one is refused
/// until shortened, after which the declaration keeps it too.
#[tokio::test]
async fn a_declaration_keeps_a_write_once_it_fits() {
    for (keep, fold) in [(2, 3), (3, 2)] {
        for title in ["edited".to_string(), long()] {
            let (mut peers, mut hub) = pair().await;
            peers[0]
                .run("INSERT INTO books (title) VALUES ('Romola'), ('Felix')")
                .await;
            settle(&mut peers, &mut hub).await;
            later();
            peers[0]
                .run(&format!(
                    "UPDATE books SET title = '{title}', isbn = 'held' WHERE id = 2"
                ))
                .await;
            let declared = peers[0].declare("books", keep, fold).await;
            if title.len() > 400 {
                assert!(
                    matches!(&declared, Err(Error::Refused(Refusal::TooLarge { key })) if key == "[2]"),
                    "{declared:?}"
                );
                peers[0]
                    .run("UPDATE books SET title = 'edited' WHERE id = 2")
                    .await;
                peers[0].declare("books", keep, fold).await.unwrap();
            } else {
                declared.unwrap();
            }
            settle(&mut peers, &mut hub).await;
            assert_eq!(
                same_everywhere(&mut peers, BOOKS).await,
                ["Middlemarch a", "edited held"],
                "keep {keep}, fold {fold}, {} long",
                title.len()
            );
        }
    }
}

/// A row held back whose pending write replaces its file: the old file is still referred to and
/// not reported dropped, the new one is neither added nor to be claimed, and the database has
/// something pending, so a device neither settles nor retires as though nothing were unsent.
#[tokio::test]
async fn a_row_held_for_its_size_keeps_its_files_as_they_were_and_is_pending() {
    let mut a = peer().await;
    let replica = a.replica.clone();
    let c = &mut a.conn;
    let (old, new) = (FileRef::of(&[1; 3]), FileRef::of(&[2; 3]));
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)")
        .bind(old.encode())
        .execute(&mut *c)
        .await
        .unwrap();
    replica.collect(c).await.unwrap();
    sent(&replica, c).await;
    assert!(replica.nothing_pending(c).await.unwrap());
    sqlx::query("UPDATE books SET title = ?1, cover = ?2")
        .bind(long())
        .bind(new.encode())
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert_eq!(collected.too_large.len(), 1);
    assert_eq!(collected.files, Default::default());
    let applied = replica.apply(c, &[]).await.unwrap();
    assert_eq!(applied.files, Default::default());
    assert!(!replica.nothing_pending(c).await.unwrap());
    assert_eq!(replica.pending_rows(c).await.unwrap(), 1);
    let settling = replica.settling(c).await.unwrap();
    assert!(
        settling.pending && settling.claim.is_empty(),
        "{settling:?}"
    );
    let refers = replica.refers(c, &[old.hash, new.hash]).await.unwrap();
    assert_eq!(refers, [true, false]);
    assert!(replica.outbox(c, u32::MAX).await.unwrap().files.is_empty());

    sqlx::query("UPDATE books SET title = 'Middlemarch'")
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert_eq!(collected.files.added, [new]);
    assert_eq!(collected.files.dropped, [old.hash]);
    assert_eq!(replica.outbox(c, u32::MAX).await.unwrap().files, [new]);
    assert!(!replica.nothing_pending(c).await.unwrap());
    sent(&replica, c).await;
    assert!(replica.nothing_pending(c).await.unwrap());
}

/// A delete from another device of a row holding a write back for its size waits, reported as
/// held, with the row and its write kept as the application left them; the delete takes the row
/// once the application shortens the value. Its notes, which hold nothing back, go at once.
#[tokio::test]
async fn a_delete_from_elsewhere_of_a_held_row_waits_until_it_fits() {
    let (mut peers, mut hub) = pair().await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'a note')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run(&format!(
            "UPDATE books SET title = '{}' WHERE id = 1",
            long()
        ))
        .await;
    assert!(peers[0].push(&mut hub).await.is_empty());
    later();
    peers[1].run("DELETE FROM books WHERE id = 1").await;
    peers[1].push(&mut hub).await;
    let applied = peers[0].pull(&hub).await;
    assert_eq!(
        applied
            .held
            .iter()
            .map(|h| (h.collection.as_str(), h.key.as_deref()))
            .collect::<Vec<_>>(),
        [("books", Some("[1]"))]
    );
    assert_eq!(names(&applied.too_large), [("books", "[1]", "title")]);
    assert!(applied.touched.iter().all(|t| t.collection == "notes"));
    let row = "SELECT id || ' ' || length(title) FROM books";
    assert_eq!(peers[0].lines(row).await, ["1 500"]);
    assert!(peers[0].lines("SELECT body FROM notes").await.is_empty());
    settle(&mut peers, &mut hub).await;
    assert_eq!(peers[0].lines(row).await, ["1 500"]);

    peers[0]
        .run("UPDATE books SET title = 'Middlemarch, shortened' WHERE id = 1")
        .await;
    settle(&mut peers, &mut hub).await;
    assert!(same_everywhere(&mut peers, BOOKS).await.is_empty());
    assert!(
        hub.iter()
            .all(|ch| !matches!(&ch.value, Value::Text(t) if t.len() > 400))
    );
}

/// The envelope a change of `books.title` to a text of `len` bytes alone seals to.
fn sealed_title(len: usize) -> u64 {
    use fongo_sync_sqlite::core::{Gid, Hlc};
    let change = Change {
        collection: "books".into(),
        gid: Gid([0; 16]),
        field: "title".into(),
        value: Value::Text("x".repeat(len)),
        clock: Hlc::zero(Gid([0; 16])),
    };
    fongo_sync_protocol::sealed_len(fongo_sync_protocol::encode_batch(&[change]).len()) as u64
}

/// A value whose change seals to exactly the limit is sent; one byte longer, it is held.
#[tokio::test]
async fn a_value_is_held_from_the_first_byte_past_the_limit() {
    let fits = (0..MAX as usize)
        .rev()
        .find(|&n| sealed_title(n) <= MAX)
        .unwrap();
    assert_eq!(sealed_title(fits), MAX);
    let mut a = peer().await;
    let replica = a.replica.clone();
    let c = &mut a.conn;
    sqlx::query("INSERT INTO books (title) VALUES (?1)")
        .bind("x".repeat(fits))
        .execute(&mut *c)
        .await
        .unwrap();
    assert!(
        replica
            .collect_reported(c)
            .await
            .unwrap()
            .too_large
            .is_empty()
    );
    let out = sent(&replica, c).await;
    assert!(
        out.iter()
            .any(|ch| ch.value == Value::Text("x".repeat(fits)))
    );
    sqlx::query("UPDATE books SET title = ?1")
        .bind("x".repeat(fits + 1))
        .execute(&mut *c)
        .await
        .unwrap();
    let collected = replica.collect_reported(c).await.unwrap();
    assert_eq!(names(&collected.too_large), [("books", "[1]", "title")]);
    assert_eq!(collected.too_large[0].bytes as u64, MAX + 1);
    assert!(sent(&replica, c).await.is_empty());
}

/// The fields of the changes in the outbox, in order.
async fn waiting(replica: &Replica, conn: &mut SqliteConnection) -> Vec<String> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    outbox.changes.into_iter().map(|c| c.field).collect()
}

/// Acknowledges the changes before the first to `field`, as a sync sends those before one too
/// large.
async fn sent_up_to(replica: &Replica, conn: &mut SqliteConnection, field: &str) {
    while waiting(replica, conn).await[0] != field {
        let first = replica.outbox(conn, 1).await.unwrap();
        replica
            .acknowledge(conn, first.through, &first.changes)
            .await
            .unwrap();
    }
}

/// The front of the outbox gives way once a later write replaced it, with the rest of its write
/// that was replaced, so a set goes whole; and once its row is deleted, where no row made later
/// is that entity. A value still kept stays, and so does one of a deleted row of a natural
/// collection, which making the row again brings back.
#[tokio::test]
async fn the_front_of_the_outbox_gives_way_only_where_no_replica_can_show_it() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("t", "t", "id")
                .field("a")
                .field("b")
                .field("c")
                .together(&["a", "c"]),
            Collection::natural("settings", "settings", &["key"])
                .field("key")
                .field("value"),
        ])
        .unwrap()
    };
    let schema = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT)",
        "CREATE TABLE settings (key TEXT PRIMARY KEY NOT NULL, value TEXT)",
    ];
    let mut p = Peer::new(&schema, registry()).await;
    p.checking = false;
    let replica = Replica::new(registry());
    let long = long();
    async fn after(p: &mut Peer, replica: &Replica, sql: &str) {
        p.run(sql).await;
        replica.collect(&mut p.conn).await.unwrap();
    }

    assert!(!replica.give_way(&mut p.conn).await.unwrap());
    after(
        &mut p,
        &replica,
        &format!("INSERT INTO t VALUES (1, '{long}', 'b', 'c')"),
    )
    .await;
    sent_up_to(&replica, &mut p.conn, "a").await;
    assert!(!replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(waiting(&replica, &mut p.conn).await, ["a", "b", "c"]);
    after(&mut p, &replica, "UPDATE t SET a = 'short'").await;
    assert!(replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(waiting(&replica, &mut p.conn).await, ["b", "a", "c"]);
    assert!(!replica.give_way(&mut p.conn).await.unwrap());

    sent(&replica, &mut p.conn).await;
    after(&mut p, &replica, &format!("UPDATE t SET b = '{long}'")).await;
    after(&mut p, &replica, "DELETE FROM t").await;
    assert!(replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(waiting(&replica, &mut p.conn).await, [DELETED]);
    assert!(!replica.give_way(&mut p.conn).await.unwrap());

    sent(&replica, &mut p.conn).await;
    let theme = format!("INSERT INTO settings VALUES ('theme', '{long}')");
    after(&mut p, &replica, &theme).await;
    sent_up_to(&replica, &mut p.conn, "value").await;
    after(&mut p, &replica, "DELETE FROM settings").await;
    assert!(!replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(waiting(&replica, &mut p.conn).await, ["value", DELETED]);
    after(
        &mut p,
        &replica,
        "INSERT INTO settings VALUES ('theme', 'dark')",
    )
    .await;
    assert!(replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(
        waiting(&replica, &mut p.conn).await,
        [DELETED, DELETED, "key", "value"]
    );
}

/// An edit of a row that is two records is a change to each. Its base goes with the last of them to
/// give way, and until then the edit is compared with changes from elsewhere.
#[tokio::test]
async fn an_edits_base_goes_once_every_change_of_it_gave_way() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("t", "t", "id").field_reporting_conflicts("a"),
        ])
        .unwrap()
    };
    let mut p = Peer::new(
        &["CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)"],
        registry(),
    )
    .await;
    p.checking = false;
    let replica = Replica::new(registry());
    p.run("INSERT INTO t VALUES (1, 'base'), (2, 'base')").await;
    replica
        .declare_same(&mut p.conn, "t", "[1]", "[2]")
        .await
        .unwrap();
    sent(&replica, &mut p.conn).await;
    p.run(&format!("UPDATE t SET a = '{}'", long())).await;
    replica.collect(&mut p.conn).await.unwrap();
    let edit = replica.outbox(&mut p.conn, 10).await.unwrap().changes;
    let members: Vec<Gid> = edit.iter().map(|c| c.gid).collect();
    assert_eq!(members.len(), 2, "{edit:?}");
    let mut clock = edit[0].clock;
    clock.node = Gid([9; 16]);

    for (to, gives_way, met) in [
        (&members[..1], true, 1),
        (&members[1..], true, 1),
        (&members[..], false, 0),
    ] {
        clock.wall_ms += 1;
        let theirs: Vec<Change> = to
            .iter()
            .map(|&gid| Change {
                gid,
                value: Value::Text("theirs".into()),
                clock,
                ..edit[0].clone()
            })
            .collect();
        let applied = replica.apply(&mut p.conn, &theirs).await.unwrap();
        assert_eq!(applied.conflicts.len(), met, "{:?}", applied.conflicts);
        assert_eq!(replica.give_way(&mut p.conn).await.unwrap(), gives_way);
    }
    assert!(waiting(&replica, &mut p.conn).await.is_empty());
}

/// Whether another change of an edit that gives way still waits is asked of its row alone: the work
/// does not grow with what waits of other rows, all of it past what is read at once.
#[tokio::test]
async fn edits_that_give_way_cost_the_same_however_much_waits_behind_them() {
    let registry = || {
        Registry::new(vec![
            Collection::minted("t", "t", "id").field_reporting_conflicts("a"),
        ])
        .unwrap()
    };
    let mut costs = Vec::new();
    for waiting in [2_000, 8_000] {
        let mut p = Peer::new(
            &["CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)"],
            registry(),
        )
        .await;
        p.checking = false;
        let replica = Replica::new(registry());
        p.run(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 20)
             INSERT INTO t SELECT x, 'base' FROM n",
        )
        .await;
        replica.collect(&mut p.conn).await.unwrap();
        sent(&replica, &mut p.conn).await;
        p.run(&format!("UPDATE t SET a = '{}'", long())).await;
        replica.collect(&mut p.conn).await.unwrap();
        replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
        let theirs: Vec<Change> = replica
            .outbox(&mut p.conn, 100)
            .await
            .unwrap()
            .changes
            .into_iter()
            .map(|mut change| {
                change.value = Value::Text("theirs".into());
                change.clock.wall_ms += 1;
                change.clock.node = Gid([9; 16]);
                change
            })
            .collect();
        assert_eq!(theirs.len(), 20);
        let met = replica.apply(&mut p.conn, &theirs).await.unwrap();
        assert_eq!(met.conflicts.len(), 20);
        p.run(&format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < {waiting})
             INSERT INTO t (a) SELECT 'mine' FROM n"
        ))
        .await;
        replica.collect(&mut p.conn).await.unwrap();
        let visits = support::visits::Visits::watch(&mut p.conn).await;
        assert!(replica.give_way(&mut p.conn).await.unwrap());
        let cost = visits.take().total();
        let bases = p
            .int("SELECT count(*) FROM fongo_bases WHERE local LIKE 'xx%'")
            .await;
        assert_eq!(bases, 0);
        eprintln!(
            "{waiting} waiting: {} statements, {} steps, {} rows scanned, {} pages",
            cost.statements, cost.steps, cost.scanned, cost.pages
        );
        costs.push(cost.steps);
    }
    assert!(costs[1] < costs[0] * 11 / 10, "{costs:?}");
}

/// With the front of the outbox go the changes behind it that are too large for the recorded limit
/// and that no replica can show either. One that fits, or is still shown, stays where it was, and
/// nothing goes while the front itself does not give way.
#[tokio::test]
async fn changes_too_large_give_way_with_the_front_of_the_outbox() {
    let mut p = peer().await;
    let replica = Replica::new(registry());
    let long = long();
    p.run(&format!(
        "INSERT INTO books (title) VALUES
             ('{long}'), ('Romola'), ('{long}'), ('{long}'), ('Middlemarch')"
    ))
    .await;
    replica.collect(&mut p.conn).await.unwrap();
    replica
        .record_max_envelope(&mut p.conn, Some(MAX))
        .await
        .unwrap();
    p.run("DELETE FROM books WHERE id IN (2, 3)").await;
    replica.collect(&mut p.conn).await.unwrap();
    async fn titles(p: &mut Peer) -> Vec<String> {
        let sql = "SELECT substr(value, 1, 6) FROM fongo_outbox WHERE field = 'title' ORDER BY seq";
        p.lines(sql).await
    }
    sent_up_to(&replica, &mut p.conn, "title").await;
    let all = ["xxxxxx", "Romola", "xxxxxx", "xxxxxx", "Middle"];
    assert_eq!(titles(&mut p).await, all);
    assert!(!replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(titles(&mut p).await, all);

    p.run("DELETE FROM books WHERE id = 1").await;
    replica.collect(&mut p.conn).await.unwrap();
    assert!(replica.give_way(&mut p.conn).await.unwrap());
    assert_eq!(titles(&mut p).await, ["Romola", "xxxxxx", "Middle"]);
}
