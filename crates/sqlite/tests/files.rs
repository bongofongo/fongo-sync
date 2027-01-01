//! Fields that name files: what a replica collects from one and claims, which files the changes it
//! holds refer to, by the protocol's definition and conservatively beyond it for data its
//! registry cannot interpret, what each apply, collect and purge does to that set, and the
//! clearing of deleted rows' files.

mod support;

use std::collections::BTreeSet;

use fongo_sync_sqlite::core::{ALIAS, Change, DELETED, Gid, Hlc, Strategy, Value};
use fongo_sync_sqlite::{
    Collection, ContentHash, Error, Fetch, Field, FileChanges, FileRef, FilesFrom, Kind, Registry,
    Replica,
};
use sqlx::{AssertSqlSafe, SqliteConnection};
use support::Counted;
use support::world::World;

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        title TEXT,
        isbn TEXT UNIQUE,
        slot INTEGER UNIQUE,
        cover BLOB)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT,
        scan BLOB)",
];

/// Books with a cover, and notes, which name a scan from the second version on.
fn registry(version: u8) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("isbn")
        .field("slot")
        .file("cover")
        .identity(&["isbn"]);
    let notes = Collection::minted("notes", "notes", "id")
        .owner("book_id", "books")
        .field("body");
    match version {
        0 => Registry::new(vec![books]),
        1 => Registry::new(vec![books, notes]),
        _ => Registry::new(vec![books, notes.file("scan")]),
    }
    .unwrap()
}

fn file(n: u8) -> FileRef {
    FileRef::of(&[n; 3])
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

/// Runs `sql` with `?1` bound to the encoded reference of `f`.
async fn with_file(conn: &mut SqliteConnection, sql: &str, f: FileRef) {
    sqlx::query(AssertSqlSafe(sql))
        .bind(f.encode())
        .execute(conn)
        .await
        .unwrap();
}

async fn database(world: &World, n: u64, replica: &Replica) -> SqliteConnection {
    let mut conn = world.connect(n).await;
    for sql in SCHEMA {
        run(&mut conn, sql).await;
    }
    replica.install(&mut conn).await.unwrap();
    conn
}

async fn sent(replica: &Replica, conn: &mut SqliteConnection) -> Vec<Change> {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    outbox.changes
}

/// [`sent`], with the files the batch claims.
async fn sent_claiming(
    replica: &Replica,
    conn: &mut SqliteConnection,
) -> (Vec<Change>, Vec<FileRef>) {
    let outbox = replica.outbox(conn, u32::MAX).await.unwrap();
    replica
        .acknowledge(conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    (outbox.changes, outbox.files)
}

async fn refers(replica: &Replica, conn: &mut SqliteConnection, f: FileRef) -> bool {
    replica.refers(conn, &[f.hash]).await.unwrap()[0]
}

/// The content of the `n`th file.
fn hash(n: u8) -> ContentHash {
    file(n).hash
}

/// Every file `files` lists, paging `limit` at a time, with whether it is declared.
async fn every_file(
    replica: &Replica,
    conn: &mut SqliteConnection,
    limit: usize,
) -> Vec<(FileRef, bool)> {
    let mut out = Vec::new();
    let mut from: Option<FilesFrom> = None;
    loop {
        let page = replica.files(conn, from.as_ref(), limit).await.unwrap();
        assert!(page.files.len() <= limit);
        out.extend(page.files.iter().map(|r| (r.file, r.declared)));
        match page.next {
            Some(next) => from = Some(next),
            None => return out,
        }
    }
}

/// `added` and `dropped`, where every field naming files is fetched automatically.
fn changes(added: &[FileRef], dropped: &[FileRef]) -> FileChanges {
    let mut files = FileChanges::default();
    files.added = added.to_vec();
    files.automatic = added.to_vec();
    files.automatic.sort_by_key(|f| f.encode());
    files.dropped = dropped.iter().map(|f| f.hash).collect();
    files.added.sort_by_key(|f| f.encode());
    files.dropped.sort();
    files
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

#[test]
fn a_file_field_is_a_plain_field_merged_by_clock_outside_keys_and_sets() {
    let books = || Collection::minted("books", "books", "id").field("title");
    assert!(Registry::new(vec![books().file("cover")]).is_ok());
    assert!(Registry::new(vec![books().file("cover").identity(&["cover"])]).is_ok());
    let tags = Collection::natural("tags", "tags", &["tag"])
        .file("tag")
        .field("note");
    assert!(Registry::new(vec![tags]).is_err());
    let tags = Collection::natural("tags", "tags", &["tag"])
        .field("tag")
        .file("note");
    assert!(Registry::new(vec![tags]).is_ok());
    assert!(
        Registry::new(vec![
            books()
                .file("cover")
                .field("source")
                .together(&["cover", "source"])
        ])
        .is_err()
    );
    for (strategy, reports) in [(Strategy::Max, false), (Strategy::Lww, true)] {
        let mut c = books();
        let mut cover = Field::new("cover", Kind::File);
        cover.strategy = strategy;
        cover.reports_conflicts = reports;
        c.fields.push(cover);
        assert!(Registry::new(vec![c]).is_err(), "{strategy:?} {reports}");
    }
    let schema = Registry::new(vec![books().file("cover")])
        .unwrap()
        .model_schema();
    let plain = Registry::new(vec![books().field("cover")])
        .unwrap()
        .model_schema();
    assert_eq!(schema, plain, "to the model a file field is a plain one");
}

/// A local write of anything but a reference or NULL to a file field is data: collected whole,
/// in steps and by the collect an apply begins with, sent, naming no file, and reported with the
/// row, so an application can repair it.
#[tokio::test]
async fn a_local_write_of_something_else_is_sent_as_data_and_reported() {
    let world = World::new(1);
    let replica = Replica::new(registry(1));
    let mut a = database(&world, 0, &replica).await;
    run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    replica.collect(&mut a).await.unwrap();
    sent(&replica, &mut a).await;
    let reported = vec![("books".to_string(), "[1]".to_string(), "cover".to_string())];
    for (n, bad) in ["'cover.jpg'", "x'0102'", "42"].into_iter().enumerate() {
        run(&mut a, &format!("UPDATE books SET cover = {bad}")).await;
        let files = match n {
            0 => replica.collect_reported(&mut a).await.unwrap().files,
            1 => {
                replica
                    .collect_step(&mut a, 10)
                    .await
                    .counted()
                    .unwrap()
                    .files
            }
            _ => replica.apply(&mut a, &[]).await.unwrap().files,
        };
        assert_eq!(files.not_references, reported, "{bad}");
        assert!(files.added.is_empty() && files.dropped.is_empty(), "{bad}");
        let (out, claimed) = sent_claiming(&replica, &mut a).await;
        assert!(out.iter().any(|c| c.field == "cover"), "{bad}: {out:?}");
        assert!(claimed.is_empty(), "{bad}");
        assert!(replica.files_to_claim(&mut a).await.unwrap().is_empty());
    }
    with_file(&mut a, "UPDATE books SET cover = ?1", file(1)).await;
    replica.collect(&mut a).await.unwrap();
    let (_, claimed) = sent_claiming(&replica, &mut a).await;
    assert_eq!(claimed, vec![file(1)]);
    run(&mut a, "UPDATE books SET cover = NULL").await;
    replica.collect(&mut a).await.unwrap();
    let (out, claimed) = sent_claiming(&replica, &mut a).await;
    assert_eq!(out.len(), 1);
    assert!(claimed.is_empty());
}

/// A value from elsewhere that is not a reference is kept and shown, and names no file.
#[tokio::test]
async fn a_value_from_elsewhere_that_is_not_a_reference_is_kept_and_names_nothing() {
    let world = World::new(2);
    let replica = Replica::new(registry(1));
    let mut b = database(&world, 1, &replica).await;
    let gid = Gid([3; 16]);
    let at = |counter| Hlc {
        wall_ms: 1_700_000_000_000,
        counter,
        node: Gid([9; 16]),
    };
    let f = file(1);
    let mut longer = f.encode();
    longer.push(0);
    let batch = [
        (DELETED, Value::Int(0)),
        ("title", Value::Text("Romola".into())),
        ("cover", Value::Blob(longer.clone())),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (field, value))| Change {
        collection: "books".into(),
        gid,
        field: field.into(),
        value,
        clock: at(i as u32),
    })
    .collect::<Vec<_>>();
    let applied = replica.apply(&mut b, &batch).await.unwrap();
    assert_eq!(applied.files, FileChanges::default());
    let shown: Vec<Vec<u8>> = sqlx::query_scalar("SELECT cover FROM books")
        .fetch_all(&mut b)
        .await
        .unwrap();
    assert_eq!(shown, vec![longer]);
    assert!(!refers(&replica, &mut b, f).await);
    // Editing another field of the row sends nothing of the cover.
    run(&mut b, "UPDATE books SET title = 'Romola!'").await;
    replica.collect(&mut b).await.unwrap();
    let (out, claimed) = sent_claiming(&replica, &mut b).await;
    assert!(out.iter().all(|c| c.field != "cover"), "{out:?}");
    assert!(claimed.is_empty());
}

/// What a batch sets is a function of the batch, whenever it is read; what refers follows the
/// winner of each field, a deleted row keeps referring, and each collect and apply reports what
/// it added and dropped.
#[tokio::test]
async fn the_set_follows_each_fields_winner_whatever_the_rows_liveness() {
    let world = World::new(3);
    let replica = Replica::new(registry(1));
    let mut a = database(&world, 0, &replica).await;
    let mut b = database(&world, 1, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Romola', ?1)",
        file(1),
    )
    .await;
    let collected = replica.collect_step(&mut a, 100).await.counted().unwrap();
    assert_eq!(collected.files, changes(&[file(1)], &[]));
    let outbox = replica.outbox(&mut a, u32::MAX).await.unwrap();
    assert_eq!(outbox.files, vec![file(1)]);
    let (first, claimed) = sent_claiming(&replica, &mut a).await;
    assert_eq!(first, outbox.changes);
    assert_eq!(claimed, vec![file(1)]);
    let applied = replica.apply(&mut b, &first).await.unwrap();
    assert_eq!(applied.files, changes(&[file(1)], &[]));
    let applied = replica.apply(&mut b, &first).await.unwrap();
    assert_eq!(
        applied.files,
        FileChanges::default(),
        "again, nothing changes"
    );

    // One book takes another cover: the first is still named by the other book.
    with_file(&mut a, "UPDATE books SET cover = ?1 WHERE id = 1", file(2)).await;
    let collected = replica.collect_step(&mut a, 100).await.counted().unwrap();
    assert_eq!(collected.files, changes(&[file(2)], &[]));
    let second = sent(&replica, &mut a).await;
    let applied = replica.apply(&mut b, &second).await.unwrap();
    assert_eq!(applied.files, changes(&[file(2)], &[]));

    // The other takes it too: the first is named by nothing.
    with_file(&mut a, "UPDATE books SET cover = ?1 WHERE id = 2", file(2)).await;
    let collected = replica.collect_step(&mut a, 100).await.counted().unwrap();
    assert_eq!(collected.files, changes(&[], &[file(1)]));
    let third = sent(&replica, &mut a).await;
    let applied = replica.apply(&mut b, &third).await.unwrap();
    assert_eq!(applied.files, changes(&[], &[file(1)]));
    for conn in [&mut a, &mut b] {
        assert_eq!(
            replica.refers(conn, &[hash(1), hash(2)]).await.unwrap(),
            [false, true]
        );
    }

    // Deleted, both books still refer to their file.
    run(&mut a, "DELETE FROM books").await;
    let collected = replica.collect_step(&mut a, 100).await.counted().unwrap();
    assert_eq!(collected.files, FileChanges::default());
    let fourth = sent(&replica, &mut a).await;
    let applied = replica.apply(&mut b, &fourth).await.unwrap();
    assert_eq!(applied.files, FileChanges::default());
    for conn in [&mut a, &mut b] {
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM books")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(count, 0);
        assert!(refers(&replica, conn, file(2)).await);
        assert_eq!(every_file(&replica, conn, 1).await, [(file(2), true)]);
    }
}

/// A replica whose registry lacks a file field, or the whole collection, that a later version
/// declares never reports a file that field names as unreferred.
#[tokio::test]
async fn an_older_registry_counts_what_it_cannot_interpret() {
    let world = World::new(4);
    let newer = Replica::new(registry(2));
    let mut a = database(&world, 0, &newer).await;
    let (one, zero) = (Replica::new(registry(1)), Replica::new(registry(0)));
    let mut b = database(&world, 1, &one).await;
    let mut c = database(&world, 2, &zero).await;
    run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    with_file(
        &mut a,
        "INSERT INTO notes (book_id, body, scan) VALUES (1, 'slow', ?1)",
        file(7),
    )
    .await;
    newer.collect(&mut a).await.unwrap();
    let (first, claimed) = sent_claiming(&newer, &mut a).await;
    assert_eq!(claimed, vec![file(7)]);
    for (replica, conn) in [(&one, &mut b), (&zero, &mut c)] {
        let applied = replica.apply(conn, &first).await.unwrap();
        assert_eq!(applied.files, FileChanges::default(), "not declared here");
        assert!(refers(replica, conn, file(7)).await);
        assert_eq!(every_file(replica, conn, 10).await, [(file(7), false)]);
    }
    with_file(&mut a, "UPDATE notes SET scan = ?1", file(8)).await;
    newer.collect(&mut a).await.unwrap();
    let second = sent(&newer, &mut a).await;
    // The latest value here is also the greatest. A replica missing the whole collection
    // keeps every change.
    one.apply(&mut b, &second).await.unwrap();
    assert_eq!(
        one.refers(&mut b, &[hash(7), hash(8)]).await.unwrap(),
        [false, true]
    );
    zero.apply(&mut c, &second).await.unwrap();
    assert_eq!(
        zero.refers(&mut c, &[hash(7), hash(8)]).await.unwrap(),
        [true, true]
    );
    assert_eq!(every_file(&zero, &mut c, 1).await, {
        let mut both = vec![(file(7), false), (file(8), false)];
        both.sort_by_key(|(f, _)| f.encode());
        both
    });

    // Upgraded, each replica holds what the newer one does. The changes held for a collection
    // the registry lacked are merged at the install, which reports what they bring; a field
    // newly declared is read with `files`.
    for (conn, expected) in [
        (&mut b, FileChanges::default()),
        (&mut c, changes(&[file(8)], &[file(7)])),
    ] {
        let stepped = newer.install_step(conn, 100).await.unwrap();
        assert_eq!(stepped.files, expected);
        assert_eq!(
            newer.refers(conn, &[hash(7), hash(8)]).await.unwrap(),
            [false, true]
        );
        assert_eq!(every_file(&newer, conn, 10).await, [(file(8), true)]);
    }
}

/// What was received for a collection the registry lacks was never written here, but whoever sent it
/// had a server take it: each row of one is kept, not pending, whatever it has changes of, but not
/// once it is deleted, when it has nothing to write. Once resent it is pending until it is sent.
#[tokio::test]
async fn rows_received_for_a_collection_not_known_here_are_kept_until_deleted() {
    let world = World::new(4);
    let newer = Replica::new(registry(2));
    let older = Replica::new(registry(0));
    let mut a = database(&world, 0, &newer).await;
    let mut b = database(&world, 1, &older).await;
    run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    newer.collect(&mut a).await.unwrap();
    older
        .apply(&mut b, &sent(&newer, &mut a).await)
        .await
        .unwrap();
    assert_eq!(older.kept_rows(&mut b).await.unwrap(), 0);
    for (sql, rows) in [
        (
            "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (1, 'long')",
            2,
        ),
        ("UPDATE notes SET body = 'slower' WHERE id = 1", 2),
        ("DELETE FROM notes WHERE id = 1", 1),
    ] {
        run(&mut a, sql).await;
        newer.collect(&mut a).await.unwrap();
        let changes = sent(&newer, &mut a).await;
        older.apply(&mut b, &changes).await.unwrap();
        assert_eq!(older.kept_rows(&mut b).await.unwrap(), rows, "{sql}");
        assert_eq!(older.pending_rows(&mut b).await.unwrap(), 0, "{sql}");
    }
    // The book and both notes, the deleted one's deletion too.
    older.resend(&mut b).await.unwrap();
    assert_eq!(older.pending_rows(&mut b).await.unwrap(), 3);
    assert_eq!(older.kept_rows(&mut b).await.unwrap(), 3);
    sent(&older, &mut b).await;
    assert_eq!(older.pending_rows(&mut b).await.unwrap(), 0);
    newer.install(&mut b).await.unwrap();
    assert_eq!(newer.kept_rows(&mut b).await.unwrap(), 0);
}

/// A value received for a field the registry does not declare is kept in the same way until its row
/// is deleted. Cleared, it still counts: the registry that declares the field may show the greatest
/// value, not the latest.
#[tokio::test]
async fn rows_with_a_value_of_a_field_not_declared_here_are_kept_until_deleted() {
    let world = World::new(4);
    let newer = Replica::new(registry(2));
    let older = Replica::new(registry(1));
    let mut a = database(&world, 0, &newer).await;
    let mut b = database(&world, 1, &older).await;
    run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    for (sql, rows) in [
        (
            "INSERT INTO notes (book_id, body) VALUES (1, 'slow'), (1, 'long')",
            0,
        ),
        ("UPDATE notes SET scan = x'01'", 2),
        ("UPDATE notes SET scan = NULL WHERE id = 1", 2),
        ("DELETE FROM notes WHERE id = 2", 1),
    ] {
        run(&mut a, sql).await;
        newer.collect(&mut a).await.unwrap();
        let changes = sent(&newer, &mut a).await;
        older.apply(&mut b, &changes).await.unwrap();
        assert_eq!(older.kept_rows(&mut b).await.unwrap(), rows, "{sql}");
        assert_eq!(older.pending_rows(&mut b).await.unwrap(), 0, "{sql}");
    }
}

/// Before the field is declared, either of its two winners could matter. Once declared
/// as a file it merges by clock, and the older reference can be released.
#[tokio::test]
async fn an_undeclared_field_counts_both_winners_until_it_is_declared() {
    let world = World::new(4);
    let narrow = Replica::new(registry(1));
    let wide = Replica::new(registry(2));
    let mut conn = database(&world, 0, &narrow).await;
    let mut files = [file(7), file(8)];
    files.sort_by_key(FileRef::encode);
    let [latest, greatest] = files;
    let batch = [
        change("notes", 4, "scan", Value::Blob(greatest.encode()), 1),
        change("notes", 4, "scan", Value::Blob(latest.encode()), 2),
    ];
    narrow.apply(&mut conn, &batch).await.unwrap();
    assert_eq!(
        every_file(&narrow, &mut conn, 1).await,
        [(latest, false), (greatest, false)]
    );
    narrow.resend(&mut conn).await.unwrap();
    assert_eq!(sent_claiming(&narrow, &mut conn).await.1, files);
    let installed = wide.install_step(&mut conn, 1).await.unwrap();
    assert_eq!(installed.files.dropped, [greatest.hash]);
    assert_eq!(every_file(&wide, &mut conn, 1).await, [(latest, true)]);
    assert!(!refers(&wide, &mut conn, greatest).await);
}

/// A row held back shows the file it held: it refers to it, `files_to_claim` names it, and once
/// the row is written the file drops out.
#[tokio::test]
async fn a_row_held_back_refers_to_the_file_it_shows() {
    let world = World::new(5);
    let replica = Replica::new(registry(1));
    let mut a = database(&world, 0, &replica).await;
    let mut b = database(&world, 1, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, slot, cover) VALUES ('Middlemarch', 1, ?1)",
        file(1),
    )
    .await;
    run(
        &mut a,
        "INSERT INTO books (title, slot) VALUES ('Romola', 2)",
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    replica
        .apply(&mut b, &sent(&replica, &mut a).await)
        .await
        .unwrap();
    // Elsewhere the first book moves to a slot this replica gives its second book meanwhile.
    with_file(
        &mut a,
        "UPDATE books SET slot = 3, cover = ?1 WHERE id = 1",
        file(2),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    run(&mut b, "UPDATE books SET slot = 3 WHERE title = 'Romola'").await;
    replica.collect(&mut b).await.unwrap();
    sent(&replica, &mut b).await;
    let applied = replica
        .apply(&mut b, &sent(&replica, &mut a).await)
        .await
        .unwrap();
    assert_eq!(applied.held.len(), 1, "{applied:?}");
    assert_eq!(replica.pending_rows(&mut b).await.unwrap(), 1);
    assert_eq!(applied.files, changes(&[file(2)], &[]));
    assert_eq!(replica.files_to_claim(&mut b).await.unwrap(), vec![file(1)]);
    assert_eq!(
        replica.refers(&mut b, &[hash(1), hash(2)]).await.unwrap(),
        [true, true]
    );
    assert!(
        every_file(&replica, &mut b, 10)
            .await
            .contains(&(file(1), true))
    );
    run(&mut b, "UPDATE books SET slot = 4 WHERE title = 'Romola'").await;
    let applied = replica.apply(&mut b, &[]).await.unwrap();
    assert!(applied.held.is_empty(), "{applied:?}");
    sent(&replica, &mut b).await;
    assert_eq!(replica.pending_rows(&mut b).await.unwrap(), 0);
    assert_eq!(applied.files, changes(&[], &[file(1)]));
    assert!(replica.files_to_claim(&mut b).await.unwrap().is_empty());
    assert!(!refers(&replica, &mut b, file(1)).await);
}

/// Pages of every size list each file held once, in order, and say which are declared.
#[tokio::test]
async fn pages_list_each_file_once_in_order() {
    let world = World::new(6);
    let newer = Replica::new(registry(2));
    let zero = Replica::new(registry(0));
    let mut a = database(&world, 0, &newer).await;
    let mut c = database(&world, 1, &zero).await;
    for i in 0..12u8 {
        with_file(
            &mut a,
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
            file(i % 9),
        )
        .await;
        with_file(
            &mut a,
            &format!(
                "INSERT INTO notes (book_id, body, scan) VALUES ({}, 'n', ?1)",
                i + 1
            ),
            file(5 + i % 11),
        )
        .await;
    }
    newer.collect(&mut a).await.unwrap();
    zero.apply(&mut c, &sent(&newer, &mut a).await)
        .await
        .unwrap();
    let mut expected: Vec<(FileRef, bool)> = (0..16u8).map(|n| (file(n), n < 9)).collect();
    expected.sort_by_key(|(f, _)| f.encode());
    for limit in [1, 2, 3, 5, 16, 100] {
        assert_eq!(every_file(&zero, &mut c, limit).await, expected, "{limit}");
    }
    let declared: Vec<(FileRef, bool)> = expected.iter().map(|(f, _)| (*f, true)).collect();
    for limit in [1, 4, 100] {
        assert_eq!(every_file(&newer, &mut a, limit).await, declared, "{limit}");
    }
}

/// Runs purge steps of `rows` until none is left, returning every step's report.
async fn purge(
    replica: &Replica,
    conn: &mut SqliteConnection,
    before: u64,
    rows: usize,
) -> Vec<fongo_sync_sqlite::Purged> {
    let mut steps = Vec::new();
    let mut from = None;
    loop {
        let step = replica
            .purge_step(conn, before, from.as_ref(), rows)
            .await
            .unwrap();
        assert!(step.examined <= rows, "{step:?}");
        from = step.next.clone();
        steps.push(step);
        if from.is_none() {
            return steps;
        }
    }
}

/// Clearing the files of rows deleted before a time is a local write like any other: sent,
/// merged elsewhere, and reported as dropping the files nothing else names.
#[tokio::test]
async fn purging_clears_the_files_of_rows_deleted_before_a_time() {
    let world = World::new(7);
    let replica = Replica::new(registry(2));
    let mut a = database(&world, 0, &replica).await;
    let mut b = database(&world, 1, &replica).await;
    for i in 1..=6u8 {
        with_file(
            &mut a,
            &format!("INSERT INTO books (title, cover) VALUES ('book {i}', ?1)"),
            file(i),
        )
        .await;
    }
    // The second shares its cover with the first, which stays.
    with_file(&mut a, "UPDATE books SET cover = ?1 WHERE id = 2", file(1)).await;
    with_file(
        &mut a,
        "INSERT INTO notes (book_id, body, scan) VALUES (3, 'slow', ?1)",
        file(9),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    replica
        .apply(&mut b, &sent(&replica, &mut a).await)
        .await
        .unwrap();
    run(&mut a, "DELETE FROM books WHERE id IN (2, 3, 4)").await;
    replica.collect(&mut a).await.unwrap();
    world.later(60_000);
    let cut = 1_700_000_000_000 + 30_000;
    run(&mut a, "DELETE FROM books WHERE id = 5").await;
    replica.collect(&mut a).await.unwrap();
    replica
        .apply(&mut b, &sent(&replica, &mut a).await)
        .await
        .unwrap();

    // Nothing was deleted before the start of time; nothing is sent.
    let none = purge(&replica, &mut a, 0, 2).await;
    assert!(none.iter().all(|p| p.cleared == 0));
    assert!(sent(&replica, &mut a).await.is_empty());

    let steps = purge(&replica, &mut a, cut, 2).await;
    let examined: usize = steps.iter().map(|p| p.examined).sum();
    // Books 2 to 5 and the note on book 3, deleted with it.
    assert_eq!(examined, 5, "{steps:?}");
    let cleared: usize = steps.iter().map(|p| p.cleared).sum();
    // The second book's cover too, though the first names that file still.
    assert_eq!(cleared, 4, "{steps:?}");
    let mut dropped: Vec<ContentHash> =
        steps.iter().flat_map(|p| p.files.dropped.clone()).collect();
    dropped.sort();
    assert_eq!(dropped, changes(&[], &[file(3), file(4), file(9)]).dropped);
    assert!(steps.iter().all(|p| p.files.added.is_empty()));
    assert_eq!(
        replica
            .refers(&mut a, &[hash(1), hash(3), hash(4), hash(5), hash(9)])
            .await
            .unwrap(),
        [true, false, false, true, false]
    );
    // Once more, nothing is left to clear.
    assert!(
        purge(&replica, &mut a, cut, 2)
            .await
            .iter()
            .all(|p| p.cleared == 0)
    );

    let (out, claimed) = sent_claiming(&replica, &mut a).await;
    assert_eq!(out.len(), 4);
    assert!(out.iter().all(|c| c.value == Value::Null));
    assert!(claimed.is_empty());
    let applied = replica.apply(&mut b, &out).await.unwrap();
    assert_eq!(applied.files, changes(&[], &[file(3), file(4), file(9)]));
    assert_eq!(
        replica
            .refers(&mut b, &[hash(1), hash(3), hash(4), hash(5), hash(9)])
            .await
            .unwrap(),
        [true, false, false, true, false]
    );
}

/// A change made elsewhere, at the `n`th tick of one clock.
fn change(collection: &str, gid: u8, field: &str, value: Value, n: u32) -> Change {
    Change {
        collection: collection.into(),
        gid: Gid([gid; 16]),
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms: 1_600_000_000_000,
            counter: n,
            node: Gid([200; 16]),
        },
    }
}

/// A deleted member of a group that still shows a row, and a row gone only with its owner, keep
/// their files.
#[tokio::test]
async fn purging_spares_a_shown_group_and_a_row_gone_only_with_its_owner() {
    let world = World::new(8);
    let replica = Replica::new(registry(2));
    let mut b = database(&world, 1, &replica).await;
    let blob = |n: u8| Value::Blob(file(n).encode());
    let batch = vec![
        change("books", 1, DELETED, Value::Int(0), 1),
        change("books", 1, "isbn", Value::Text("x".into()), 2),
        change("books", 1, "cover", blob(1), 3),
        change("books", 2, DELETED, Value::Int(0), 4),
        change("books", 2, "isbn", Value::Text("x".into()), 5),
        change("books", 2, "cover", blob(2), 6),
        change("books", 2, ALIAS, Value::Ref(Gid([1; 16])), 7),
        change("books", 2, DELETED, Value::Int(1), 8),
        change("books", 3, DELETED, Value::Int(0), 8),
        change("books", 3, "cover", blob(3), 9),
        change("notes", 4, DELETED, Value::Int(0), 10),
        change("notes", 4, "book_id", Value::Ref(Gid([3; 16])), 11),
        change("notes", 4, "scan", blob(4), 12),
        change("books", 3, DELETED, Value::Int(1), 13),
    ];
    let applied = replica.apply(&mut b, &batch).await.unwrap();
    assert_eq!(
        applied.files,
        changes(&[file(1), file(2), file(3), file(4)], &[])
    );
    let shown: i64 = sqlx::query_scalar("SELECT count(*) FROM books")
        .fetch_one(&mut b)
        .await
        .unwrap();
    assert_eq!(shown, 1, "the two books with one isbn show as one");
    let steps = purge(&replica, &mut b, u64::MAX, 10).await;
    let out = sent(&replica, &mut b).await;
    // Only the third book, deleted itself and alone, is cleared.
    assert_eq!(
        steps.iter().map(|p| p.cleared).sum::<usize>(),
        1,
        "{steps:?}"
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!((out[0].gid, out[0].field.as_str()), (Gid([3; 16]), "cover"));
    assert_eq!(
        replica
            .refers(&mut b, &[hash(1), hash(2), hash(3), hash(4)])
            .await
            .unwrap(),
        [true, true, false, true]
    );
}

/// The device that deleted the row is told of work it lost to the deletion, and clearing its file
/// is not.
#[tokio::test]
async fn a_purge_elsewhere_is_no_work_lost_to_the_delete() {
    let world = World::new(29);
    let replica = Replica::new(registry(2));
    let mut a = database(&world, 1, &replica).await;
    let mut b = database(&world, 2, &replica).await;
    run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
    sqlx::query("UPDATE books SET cover = ?")
        .bind(file(1).encode())
        .execute(&mut a)
        .await
        .unwrap();
    replica.collect(&mut a).await.unwrap();
    let made = sent(&replica, &mut a).await;
    replica.apply(&mut b, &made).await.unwrap();
    run(&mut a, "DELETE FROM books").await;
    replica.collect(&mut a).await.unwrap();
    let deleted = sent(&replica, &mut a).await;
    replica.apply(&mut b, &deleted).await.unwrap();
    let steps = purge(&replica, &mut b, u64::MAX, 10).await;
    assert_eq!(steps.iter().map(|p| p.cleared).sum::<usize>(), 1);
    let cleared = sent(&replica, &mut b).await;
    let applied = replica.apply(&mut a, &cleared).await.unwrap();
    assert_eq!((applied.accepted, applied.conflicts), (1, Vec::new()));
}

/// Two devices that hold a book with a cover, and an edit of `column` one of them has not sent.
/// The other then runs `ends` in turn, each dated after the edit. Returns the work the first says
/// it lost in each apply: of all that at once, or of each statement's changes alone.
async fn lost_to(seed: u64, column: &str, ends: &[&str], at_once: bool) -> Vec<usize> {
    let world = World::new(seed);
    let replica = Replica::new(registry(2));
    let mut a = database(&world, 1, &replica).await;
    let mut b = database(&world, 2, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let made = sent(&replica, &mut a).await;
    replica.apply(&mut b, &made).await.unwrap();
    with_file(&mut b, &format!("UPDATE books SET {column} = ?1"), file(2)).await;
    replica.collect(&mut b).await.unwrap();
    let mut batches = Vec::new();
    for end in ends {
        world.later(1_000);
        if *end == "purge" {
            let steps = purge(&replica, &mut a, u64::MAX, 10).await;
            assert_eq!(steps.iter().map(|p| p.cleared).sum::<usize>(), 1);
        } else {
            run(&mut a, end).await;
            replica.collect(&mut a).await.unwrap();
        }
        batches.push(sent(&replica, &mut a).await);
    }
    if at_once {
        batches = vec![batches.concat()];
    }
    let mut lost = Vec::new();
    for batch in batches {
        let applied = replica.apply(&mut b, &batch).await.unwrap();
        for c in &applied.conflicts {
            assert_eq!((c.field.as_str(), c.remote_won), (DELETED, true), "{c:?}");
        }
        lost.push(applied.conflicts.len());
    }
    lost
}

/// Clearing a file is no work, but what it cleared may be: an edit not sent is lost to the
/// deletion that comes with the clearing, as an edit of any other field is.
#[tokio::test]
async fn an_unsent_file_lost_to_a_delete_that_cleared_the_field_too_is_reported() {
    const DELETE: &str = "DELETE FROM books";
    let mut told = Vec::new();
    for (column, ends) in [
        ("cover", [DELETE, "purge"]),
        ("cover", ["UPDATE books SET cover = NULL", DELETE]),
        ("title", ["UPDATE books SET title = NULL", DELETE]),
    ] {
        let at_once = lost_to(31, column, &ends, true).await;
        told.push((column, ends[0], at_once));
    }
    assert_eq!(
        told,
        [
            ("cover", DELETE, vec![1]),
            ("cover", "UPDATE books SET cover = NULL", vec![1]),
            ("title", "UPDATE books SET title = NULL", vec![1]),
        ]
    );
}

/// In applies of their own, the deletion is told of when it comes first, and the clearing after it
/// adds nothing. An edit cleared in an earlier apply was lost to the clearing, in a field that
/// reports no conflicts, and the deletion after it took nothing: neither apply says anything.
#[tokio::test]
async fn an_unsent_file_cleared_in_an_earlier_apply_is_not_lost_to_the_delete_after_it() {
    const DELETE: &str = "DELETE FROM books";
    let purged = lost_to(32, "cover", &[DELETE, "purge"], false).await;
    assert_eq!(purged, [1, 0]);
    let cleared = lost_to(
        33,
        "cover",
        &["UPDATE books SET cover = NULL", DELETE],
        false,
    )
    .await;
    assert_eq!(cleared, [0, 0]);
    let titled = lost_to(
        34,
        "title",
        &["UPDATE books SET title = NULL", DELETE],
        false,
    )
    .await;
    assert_eq!(titled, [0, 0]);
}

/// A field already cleared, or whose winner a clearing cannot beat, is not written again.
#[tokio::test]
async fn purging_writes_only_where_its_null_wins() {
    let world = World::new(9);
    let replica = Replica::new(registry(1));
    let mut b = database(&world, 1, &replica).await;
    // The last millisecond a clock's text holds, which no replica's clock moves to.
    let far = Hlc {
        wall_ms: 0xFFFF_FFFF_FFFF,
        counter: u32::MAX,
        node: Gid([200; 16]),
    };
    let mut ahead = change("books", 1, "cover", Value::Blob(file(1).encode()), 0);
    ahead.clock = far;
    let batch = vec![
        change("books", 1, DELETED, Value::Int(0), 1),
        ahead,
        change("books", 1, DELETED, Value::Int(1), 2),
    ];
    replica.apply(&mut b, &batch).await.unwrap();
    let steps = purge(&replica, &mut b, u64::MAX, 10).await;
    assert_eq!(
        steps.iter().map(|p| p.cleared).sum::<usize>(),
        0,
        "{steps:?}"
    );
    assert!(sent(&replica, &mut b).await.is_empty());
    assert!(refers(&replica, &mut b, file(1)).await);
}

/// A field kept as this replica's own on resuming names its file in no change, but the row
/// shows it: it counts as referring here, and is among the files to claim.
#[tokio::test]
async fn a_field_kept_as_this_replicas_own_refers_to_its_file() {
    let world = World::new(10);
    let replica = Replica::new(registry(1));
    let mut a = database(&world, 0, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    sent(&replica, &mut a).await;
    replica.suspend(&mut a).await.unwrap();
    with_file(&mut a, "UPDATE books SET cover = ?1", file(2)).await;
    replica
        .resume(&mut a, fongo_sync_sqlite::Resume::Baseline)
        .await
        .unwrap();
    assert_eq!(replica.rescan(&mut a).await.unwrap().produced, 0);
    assert!(sent(&replica, &mut a).await.is_empty());
    assert_eq!(
        replica.refers(&mut a, &[hash(1), hash(2)]).await.unwrap(),
        [true, true]
    );
    let mut both = vec![(file(1), true), (file(2), true)];
    both.sort_by_key(|(f, _)| f.encode());
    assert_eq!(every_file(&replica, &mut a, 1).await, both);
    // A device claims it before it reports that it has settled: other devices may retire it.
    assert_eq!(replica.files_to_claim(&mut a).await.unwrap(), vec![file(2)]);
}

/// A file only a field kept as this replica's own names is reported as dropped by whatever ends
/// that: a write to the field, the row's removal, a change or a deletion merged from another
/// replica, or another value kept in its place. It is not while another field names it.
#[tokio::test]
async fn a_file_only_a_field_kept_as_this_replicas_own_named_is_reported_dropped() {
    let baseline = fongo_sync_sqlite::Resume::Baseline;
    for (n, end) in [
        "cleared",
        "replaced",
        "removed",
        "changed elsewhere",
        "deleted elsewhere",
        "kept otherwise",
        "named elsewhere",
    ]
    .into_iter()
    .enumerate()
    {
        let world = World::new(40 + n as u64);
        let replica = Replica::new(registry(1));
        let mut a = database(&world, 0, &replica).await;
        let mut b = database(&world, 1, &replica).await;
        run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        replica.collect(&mut a).await.unwrap();
        let out = sent(&replica, &mut a).await;
        replica.apply(&mut b, &out).await.unwrap();
        replica.suspend(&mut a).await.unwrap();
        with_file(&mut a, "UPDATE books SET cover = ?1", file(2)).await;
        replica.resume(&mut a, baseline).await.unwrap();
        assert!(refers(&replica, &mut a, file(2)).await);

        let set = "UPDATE books SET cover = ?1";
        let (files, added) = match end {
            "changed elsewhere" | "deleted elsewhere" => {
                let added = end == "changed elsewhere";
                if added {
                    with_file(&mut b, set, file(3)).await;
                } else {
                    run(&mut b, "DELETE FROM books").await;
                }
                replica.collect(&mut b).await.unwrap();
                let out = sent(&replica, &mut b).await;
                (replica.apply(&mut a, &out).await.unwrap().files, added)
            }
            "kept otherwise" => {
                replica.suspend(&mut a).await.unwrap();
                with_file(&mut a, set, file(3)).await;
                let resumed = replica.resume_reported(&mut a, baseline).await.unwrap();
                (resumed.files, false)
            }
            _ => {
                match end {
                    "cleared" => run(&mut a, "UPDATE books SET cover = NULL").await,
                    "removed" => run(&mut a, "DELETE FROM books").await,
                    _ => with_file(&mut a, set, file(3)).await,
                }
                if end == "named elsewhere" {
                    let insert = "INSERT INTO books (title, cover) VALUES ('Romola', ?1)";
                    with_file(&mut a, insert, file(2)).await;
                }
                let collected = replica.collect_reported(&mut a).await.unwrap();
                (
                    collected.files,
                    end == "replaced" || end == "named elsewhere",
                )
            }
        };
        let kept = end == "named elsewhere";
        let dropped = if kept { vec![] } else { vec![hash(2)] };
        assert_eq!(files.dropped, dropped, "{end}");
        assert_eq!(
            files.automatic.contains(&file(3)),
            added,
            "{end}: {files:?}"
        );
        assert_eq!(refers(&replica, &mut a, file(2)).await, kept, "{end}");
    }
}

/// A build of an earlier layout, run under a SQLite that writes fifteen digits of a real and under
/// one that writes them all, may have recorded one row under both texts. The upgrade drops the
/// record under the shorter one, and a file only a field kept under it as this replica's own named
/// is reported as dropped.
#[tokio::test]
async fn a_file_kept_under_a_record_the_upgrade_drops_is_reported_dropped() {
    for named_elsewhere in [false, true] {
        let world = World::new(60 + u64::from(named_elsewhere));
        let mut a = world.connect(0).await;
        let text: String = sqlx::query_scalar("SELECT json_array(0.1 + 0.2)")
            .fetch_one(&mut a)
            .await
            .unwrap();
        // Only a SQLite that writes every digit moves the keys, or takes such a table at all.
        if text != "[0.30000000000000004]" {
            return;
        }
        let points = Collection::natural("points", "points", &["x"]).field("x");
        let replica = Replica::new(Registry::new(vec![points.file("cover")]).unwrap());
        run(
            &mut a,
            "CREATE TABLE points (x REAL PRIMARY KEY NOT NULL, cover BLOB)",
        )
        .await;
        replica.install(&mut a).await.unwrap();
        run(&mut a, "INSERT INTO points (x) VALUES (0.1 + 0.2)").await;
        if named_elsewhere {
            let insert = "INSERT INTO points VALUES (0.5, ?1)";
            with_file(&mut a, insert, file(2)).await;
        }
        replica.collect(&mut a).await.unwrap();
        sent(&replica, &mut a).await;
        replica.suspend(&mut a).await.unwrap();
        let set = "UPDATE points SET cover = ?1 WHERE x < 0.4";
        with_file(&mut a, set, file(2)).await;
        let baseline = fongo_sync_sqlite::Resume::Baseline;
        replica.resume(&mut a, baseline).await.unwrap();
        assert!(refers(&replica, &mut a, file(2)).await);
        run(
            &mut a,
            "INSERT INTO fongo_ids (collection, key, gid, local, image, doomed)
                 SELECT collection, '[0.3]', gid, local, image, doomed FROM fongo_ids
                  WHERE key = '[0.30000000000000004]';
             UPDATE fongo_pins SET key = '[0.3]';
             UPDATE fongo_meta SET value = 6 WHERE key = 'layout'",
        )
        .await;

        let files = replica.install_step(&mut a, 10).await.unwrap().files;
        let pins: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_pins")
            .fetch_one(&mut a)
            .await
            .unwrap();
        assert_eq!(pins, 0);
        let dropped = if named_elsewhere {
            vec![]
        } else {
            vec![hash(2)]
        };
        assert_eq!(files.dropped, dropped);
        assert_eq!(refers(&replica, &mut a, file(2)).await, named_elsewhere);
    }
}

/// A database whose values were written before the indexes of values that may name files
/// existed, at layout 4 or 3: the install that upgrades it indexes them all.
#[tokio::test]
async fn an_upgrade_indexes_the_files_already_held() {
    for layout in [4, 3] {
        let world = World::new(11);
        let newer = Replica::new(registry(2));
        let one = Replica::new(registry(1));
        let mut a = database(&world, 0, &newer).await;
        let mut b = database(&world, 1, &one).await;
        with_file(
            &mut a,
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
            file(1),
        )
        .await;
        with_file(
            &mut a,
            "INSERT INTO notes (book_id, body, scan) VALUES (1, 'slow', ?1)",
            file(2),
        )
        .await;
        newer.collect(&mut a).await.unwrap();
        one.apply(&mut b, &sent(&newer, &mut a).await)
            .await
            .unwrap();
        // A cover kept as this replica's own, which only the row shows.
        one.suspend(&mut b).await.unwrap();
        with_file(&mut b, "UPDATE books SET cover = ?1", file(3)).await;
        one.resume(&mut b, fongo_sync_sqlite::Resume::Baseline)
            .await
            .unwrap();
        let before = every_file(&one, &mut b, 10).await;
        assert_eq!(before.len(), 3);
        let set = format!("UPDATE fongo_meta SET value = {layout} WHERE key = 'layout'");
        let mut downgrade = vec![
            "DROP INDEX fongo_shadow_files",
            "DROP INDEX fongo_foreign_files",
            "DROP INDEX fongo_pins_files",
            "ALTER TABLE fongo_pins DROP COLUMN shown",
            set.as_str(),
        ];
        if layout == 3 {
            downgrade.push("DROP TABLE fongo_found");
        }
        support::unnumbered_marks(&mut b).await;
        for sql in downgrade {
            run(&mut b, sql).await;
        }
        let refused = one.refers(&mut b, &[hash(1)]).await;
        assert!(
            matches!(refused, Err(Error::OlderLayout { found, known: 9 }) if found == layout),
            "{refused:?}"
        );
        one.install(&mut b).await.unwrap();
        assert_eq!(every_file(&one, &mut b, 1).await, before, "layout {layout}");
        assert_eq!(
            one.refers(&mut b, &[hash(1), hash(2), hash(3)])
                .await
                .unwrap(),
            [true, true, true]
        );
        assert_eq!(one.files_to_claim(&mut b).await.unwrap(), vec![file(3)]);
    }
}

/// The state a purge step meets: rows with files, some deleted long ago, and a write not yet
/// collected.
async fn to_purge(world: &World) -> (SqliteConnection, Replica) {
    let replica = Replica::new(registry(2));
    let mut a = database(world, 0, &replica).await;
    for i in 1..=4u8 {
        with_file(
            &mut a,
            &format!("INSERT INTO books (title, cover) VALUES ('book {i}', ?1)"),
            file(i),
        )
        .await;
        with_file(
            &mut a,
            &format!("INSERT INTO notes (book_id, body, scan) VALUES ({i}, 'n', ?1)"),
            file(10 + i),
        )
        .await;
    }
    replica.collect(&mut a).await.unwrap();
    run(&mut a, "DELETE FROM books WHERE id IN (1, 3)").await;
    replica.collect(&mut a).await.unwrap();
    sent(&replica, &mut a).await;
    run(&mut a, "UPDATE books SET title = 'kept' WHERE id = 2").await;
    (a, replica)
}

/// A purge step stopped at any statement leaves the database as it was, and the steps run again
/// to the end clear what they would have cleared.
#[tokio::test]
async fn a_purge_step_stopped_at_any_statement_changes_nothing_and_the_steps_finish() {
    let purge_all = async |replica: &Replica, conn: &mut SqliteConnection| {
        let mut from = None;
        let mut out = Vec::new();
        loop {
            let step = replica.purge_step(conn, u64::MAX, from.as_ref(), 1).await?;
            out.push(step.clone());
            match step.next {
                Some(next) => from = Some(next),
                None => return Ok::<_, Error>(out),
            }
        }
    };
    let (mut conn, replica) = to_purge(&World::new(12)).await;
    let expected_steps = purge_all(&replica, &mut conn).await.unwrap();
    let expected = sent(&replica, &mut conn).await;
    assert_eq!(expected.len(), 4, "{expected:?}");
    let mut n = 1;
    loop {
        let (mut conn, replica) = to_purge(&World::new(12)).await;
        let before = dump(&mut conn).await;
        let statements = support::statements::Statements::watch(&mut conn).await;
        statements.stop_at(n);
        let first = replica.purge_step(&mut conn, u64::MAX, None, 1).await;
        statements.stop_at(0);
        match first {
            Ok(_) => {
                assert!(n > 1);
                eprintln!("purge step: {} statements", n - 1);
                return;
            }
            Err(_) => assert_eq!(dump(&mut conn).await, before, "stopped at {n}"),
        }
        let steps = purge_all(&replica, &mut conn).await.unwrap();
        assert_eq!(steps, expected_steps, "after {n}");
        let out = sent(&replica, &mut conn).await;
        let fields = |out: &[Change]| -> Vec<(Gid, String, Value)> {
            out.iter()
                .map(|c| (c.gid, c.field.clone(), c.value.clone()))
                .collect()
        };
        assert_eq!(fields(&out), fields(&expected), "after {n}");
        n += 1;
    }
}

/// A server names a file by its content hash alone: one content held at two sizes is one file,
/// referred to while any value of that hash is held.
#[tokio::test]
async fn one_content_held_at_two_sizes_is_one_file() {
    let world = World::new(13);
    let replica = Replica::new(registry(1));
    let mut b = database(&world, 1, &replica).await;
    let right = FileRef::of(b"Middlemarch");
    let wrong = FileRef {
        hash: right.hash,
        size: right.size + 1,
    };
    let blob = |f: FileRef| Value::Blob(f.encode());
    replica
        .apply(
            &mut b,
            &[
                change("books", 1, DELETED, Value::Int(0), 1),
                change("books", 1, "cover", blob(right), 2),
                change("books", 2, DELETED, Value::Int(0), 3),
                change("books", 2, "cover", blob(wrong), 4),
            ],
        )
        .await
        .unwrap();
    let applied = replica
        .apply(&mut b, &[change("books", 2, "cover", blob(file(1)), 5)])
        .await
        .unwrap();
    assert!(applied.files.dropped.is_empty(), "{:?}", applied.files);
    assert!(refers(&replica, &mut b, right).await);
    assert!(refers(&replica, &mut b, wrong).await, "the same content");
    let mut listed = vec![(right, true), (file(1), true)];
    listed.sort_by_key(|(f, _)| f.encode());
    assert_eq!(every_file(&replica, &mut b, 1).await, listed);
    // Once the last value of that content goes, it drops, whatever its size.
    let applied = replica
        .apply(&mut b, &[change("books", 1, "cover", Value::Null, 6)])
        .await
        .unwrap();
    assert_eq!(applied.files.dropped, vec![right.hash]);
    // Two sizes of one content held at once are listed next to each other, one answer for both.
    let applied = replica
        .apply(
            &mut b,
            &[
                change("books", 1, "cover", blob(right), 7),
                change("books", 2, "cover", blob(wrong), 8),
            ],
        )
        .await
        .unwrap();
    assert_eq!(applied.files.added, {
        let mut both = vec![right, wrong];
        both.sort_by_key(|f| f.encode());
        both
    });
    assert_eq!(applied.files.dropped, vec![file(1).hash]);
    let mut both = vec![(right, true), (wrong, true)];
    both.sort_by_key(|(f, _)| f.encode());
    assert_eq!(every_file(&replica, &mut b, 1).await, both);
}

/// Rows found by a stepped install under an older registry are adopted as a whole install would
/// adopt them under the current one: a value that is not a reference in a field now naming files
/// is adopted as data, and the references adopted are reported.
#[tokio::test]
async fn rows_found_under_an_older_registry_are_checked_and_reported_under_the_current_one() {
    let older = Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
    ])
    .unwrap();
    for bad in [false, true] {
        let world = World::new(14);
        let mut c = world.connect(0).await;
        run(
            &mut c,
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover)",
        )
        .await;
        for i in 0..6u8 {
            with_file(
                &mut c,
                &format!("INSERT INTO books (title, cover) VALUES ('t{i}', ?1)"),
                file(i),
            )
            .await;
        }
        if bad {
            run(&mut c, "UPDATE books SET cover = 'a path' WHERE id = 6").await;
        }
        assert!(
            Replica::new(older.clone())
                .install_step(&mut c, 1)
                .await
                .unwrap()
                .more
        );
        let newer = Replica::new(
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .file("cover"),
            ])
            .unwrap(),
        );
        // A value that is not a reference is adopted as data, as a whole install adopts it.
        let mut added = newer.install_step(&mut c, 1).await.unwrap().files.added;
        let mut more = true;
        while more {
            let step = newer.collect_step(&mut c, 1).await.counted().unwrap();
            added.extend(step.files.added);
            more = step.more;
        }
        added.sort_by_key(|f| f.encode());
        // The first row was adopted under the older registry, which did not declare `cover`:
        // the install that declares it adopts its value, as of every row adopted before.
        let last = if bad { 5 } else { 6 };
        let mut expected: Vec<FileRef> = (0..last).map(file).collect();
        expected.sort_by_key(|f| f.encode());
        assert_eq!(added, expected);
    }
}

/// A natural key brings the same entity back whenever a row of that key is made again, so a
/// purge leaves natural collections alone: a tag deleted here and made again elsewhere meanwhile
/// keeps the file it was made again with.
#[tokio::test]
async fn purging_leaves_a_natural_row_made_again_elsewhere_its_file() {
    let world = World::new(15);
    let replica = Replica::new(
        Registry::new(vec![
            Collection::natural("tags", "tags", &["name"])
                .field("name")
                .file("icon"),
        ])
        .unwrap(),
    );
    let (mut a, mut b) = (world.connect(0).await, world.connect(1).await);
    for c in [&mut a, &mut b] {
        run(
            c,
            "CREATE TABLE tags (name TEXT NOT NULL PRIMARY KEY, icon BLOB)",
        )
        .await;
        replica.install(c).await.unwrap();
    }
    let (x, y) = (file(1), file(2));
    with_file(
        &mut a,
        "INSERT INTO tags (name, icon) VALUES ('Middlemarch', ?1)",
        x,
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let made = sent(&replica, &mut a).await;
    replica.apply(&mut b, &made).await.unwrap();
    run(&mut a, "DELETE FROM tags").await;
    replica.collect(&mut a).await.unwrap();
    let from_a = sent(&replica, &mut a).await;
    world.later(60_000);
    run(&mut b, "DELETE FROM tags").await;
    with_file(
        &mut b,
        "INSERT INTO tags (name, icon) VALUES ('Middlemarch', ?1)",
        y,
    )
    .await;
    replica.collect(&mut b).await.unwrap();
    let from_b = sent(&replica, &mut b).await;
    world.later(60_000);
    let steps = purge(&replica, &mut a, u64::MAX, 10).await;
    assert!(
        steps.iter().all(|p| p.cleared == 0 && p.examined == 0),
        "{steps:?}"
    );
    let purged = sent(&replica, &mut a).await;
    assert!(purged.is_empty());
    replica.apply(&mut a, &from_b).await.unwrap();
    replica.apply(&mut b, &from_a).await.unwrap();
    for c in [&mut a, &mut b] {
        let icons: Vec<Vec<u8>> = sqlx::query_scalar("SELECT icon FROM tags")
            .fetch_all(&mut *c)
            .await
            .unwrap();
        assert_eq!(icons, vec![y.encode()]);
        assert!(refers(&replica, c, y).await);
    }
}

/// A minted entity whose own deletion wins never shows again, so neither does a clearing of its
/// files: not through a twin made elsewhere with its identity, which is another entity, nor
/// through an edit made elsewhere before the deletion arrived.
#[tokio::test]
async fn a_purged_minted_entity_never_shows_its_clearing() {
    let world = World::new(16);
    let replica = Replica::new(registry(1));
    let mut a = database(&world, 0, &replica).await;
    let mut b = database(&world, 1, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, isbn, cover) VALUES ('Middlemarch', 'x', ?1)",
        file(1),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let made = sent(&replica, &mut a).await;
    replica.apply(&mut b, &made).await.unwrap();
    // Here the book goes; elsewhere, not knowing, it takes another cover, goes too, and a twin
    // with its isbn is made with a cover of its own.
    run(&mut a, "DELETE FROM books").await;
    replica.collect(&mut a).await.unwrap();
    let deleted = sent(&replica, &mut a).await;
    world.later(60_000);
    with_file(&mut b, "UPDATE books SET cover = ?1", file(2)).await;
    replica.collect(&mut b).await.unwrap();
    run(&mut b, "DELETE FROM books").await;
    with_file(
        &mut b,
        "INSERT INTO books (title, isbn, cover) VALUES ('Middlemarch', 'x', ?1)",
        file(3),
    )
    .await;
    replica.collect(&mut b).await.unwrap();
    let elsewhere = sent(&replica, &mut b).await;
    world.later(60_000);
    replica.apply(&mut a, &elsewhere).await.unwrap();
    let steps = purge(&replica, &mut a, u64::MAX, 10).await;
    assert_eq!(
        steps.iter().map(|p| p.cleared).sum::<usize>(),
        1,
        "{steps:?}"
    );
    let purged = sent(&replica, &mut a).await;
    replica.apply(&mut b, &deleted).await.unwrap();
    replica.apply(&mut b, &purged).await.unwrap();
    for c in [&mut a, &mut b] {
        let covers: Vec<Vec<u8>> = sqlx::query_scalar("SELECT cover FROM books")
            .fetch_all(&mut *c)
            .await
            .unwrap();
        assert_eq!(covers, vec![file(3).encode()]);
        assert_eq!(
            replica
                .refers(c, &[hash(1), hash(2), hash(3)])
                .await
                .unwrap(),
            [false, false, true]
        );
    }
}

/// Every operation that can change the files referred to reports it: whole collects, installs
/// and resumes through their reporting forms too.
#[tokio::test]
async fn whole_collects_installs_and_resumes_report_their_files() {
    let world = World::new(17);
    let replica = Replica::new(registry(1));
    let mut a = world.connect(0).await;
    for sql in SCHEMA {
        run(&mut a, sql).await;
    }
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    let installed = replica.install_reported(&mut a).await.unwrap();
    assert_eq!(installed.files, changes(&[file(1)], &[]));
    with_file(&mut a, "UPDATE books SET cover = ?1", file(2)).await;
    let collected = replica.collect_reported(&mut a).await.unwrap();
    assert_eq!(collected.files, changes(&[file(2)], &[file(1)]));
    assert!(!collected.more);
    replica.suspend(&mut a).await.unwrap();
    with_file(&mut a, "UPDATE books SET cover = ?1", file(3)).await;
    let resumed = replica
        .resume_reported(&mut a, fongo_sync_sqlite::Resume::Send)
        .await
        .unwrap();
    assert_eq!(resumed.files, changes(&[file(3)], &[file(2)]));
    with_file(&mut a, "UPDATE books SET cover = ?1", file(4)).await;
    let rescanned = replica.rescan(&mut a).await.unwrap();
    assert_eq!(rescanned.files, changes(&[file(4)], &[file(3)]));
    assert!(!rescanned.more);
}

/// A device retires only while its state is exactly what it has merged: one call says so.
#[tokio::test]
async fn nothing_pending_holds_only_when_the_state_is_what_was_merged() {
    let world = World::new(18);
    let replica = Replica::new(registry(1));
    let mut a = world.connect(0).await;
    for sql in SCHEMA {
        run(&mut a, sql).await;
    }
    run(
        &mut a,
        "INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')",
    )
    .await;
    // A first install in steps that has not adopted every row it found.
    assert!(replica.install_step(&mut a, 1).await.unwrap().more);
    assert!(!replica.nothing_pending(&mut a).await.unwrap());
    assert_eq!(replica.pending_rows(&mut a).await.unwrap(), 2);
    support::collect_in_steps(&replica, &mut a, 1).await;
    // Changes waiting in the outbox.
    assert!(!replica.nothing_pending(&mut a).await.unwrap());
    sent(&replica, &mut a).await;
    assert!(replica.nothing_pending(&mut a).await.unwrap());
    // A row written and not collected.
    run(&mut a, "UPDATE books SET title = 'Felix Holt' WHERE id = 1").await;
    assert!(!replica.nothing_pending(&mut a).await.unwrap());
    assert_eq!(replica.pending_rows(&mut a).await.unwrap(), 1);
    replica.collect(&mut a).await.unwrap();
    // Its change waits, and it is written again: one row all the same. A new row, not collected,
    // has no entity yet, and a deleted one still has.
    for (sql, rows) in [
        ("UPDATE books SET title = 'Silas Marner' WHERE id = 1", 1),
        ("INSERT INTO books (title) VALUES ('Adam Bede')", 2),
        ("DELETE FROM books WHERE id = 2", 3),
    ] {
        run(&mut a, sql).await;
        assert_eq!(replica.pending_rows(&mut a).await.unwrap(), rows, "{sql}");
    }
    replica.collect(&mut a).await.unwrap();
    assert_eq!(replica.pending_rows(&mut a).await.unwrap(), 3);
    sent(&replica, &mut a).await;
    assert!(replica.nothing_pending(&mut a).await.unwrap());
    assert_eq!(replica.pending_rows(&mut a).await.unwrap(), 0);
    // Capture suspended: what is written meanwhile is not known.
    replica.suspend(&mut a).await.unwrap();
    assert!(!replica.nothing_pending(&mut a).await.unwrap());
    assert!(replica.pending_rows(&mut a).await.is_err());
    replica
        .resume(&mut a, fongo_sync_sqlite::Resume::Send)
        .await
        .unwrap();
    assert!(replica.nothing_pending(&mut a).await.unwrap());
}

/// Rows already there when they are adopted are adopted as data whatever their file fields
/// hold, by a whole install and by one in steps alike: a value that is not a reference names no
/// file. A write of the same kind the application makes afterwards is collected and reported.
#[tokio::test]
async fn found_rows_are_adopted_whatever_their_file_fields_hold() {
    for stepped in [false, true] {
        let world = World::new(19);
        let mut c = world.connect(0).await;
        run(
            &mut c,
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
        )
        .await;
        let replica = Replica::new(
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .file("cover"),
            ])
            .unwrap(),
        );
        for i in 0..6u8 {
            with_file(
                &mut c,
                "INSERT INTO books (title, cover) VALUES ('t', ?1)",
                file(i),
            )
            .await;
        }
        run(&mut c, "UPDATE books SET cover = X'0102' WHERE id = 5").await;
        if stepped {
            assert!(replica.install_step(&mut c, 1).await.unwrap().more);
            support::collect_in_steps(&replica, &mut c, 1).await;
        } else {
            replica.install(&mut c).await.unwrap();
        }
        let out = sent(&replica, &mut c).await;
        assert!(
            out.iter()
                .any(|ch| ch.field == "cover" && ch.value == Value::Blob(vec![1, 2])),
            "stepped {stepped}: {out:?}"
        );
        assert!(
            !refers(&replica, &mut c, file(4)).await,
            "row 5 no longer holds it"
        );
        // The application's own write of the same kind is collected and reported.
        run(&mut c, "UPDATE books SET cover = X'0103' WHERE id = 4").await;
        let files = replica.collect_reported(&mut c).await.unwrap().files;
        assert_eq!(
            files.not_references,
            [("books".to_string(), "[4]".to_string(), "cover".to_string())]
        );
        assert!(!replica.nothing_pending(&mut c).await.unwrap());
    }
}

/// Books whose `thumb` is a plain field, beside a cover that names files.
const LOOKALIKES: &str = "CREATE TABLE books (
    id INTEGER PRIMARY KEY,
    title TEXT,
    slot INTEGER UNIQUE,
    thumb BLOB,
    cover BLOB)";

fn lookalikes() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("slot")
            .field("thumb")
            .file("cover"),
    ])
    .unwrap()
}

/// Runs `sql` with `?1` bound to `bytes`.
async fn with_blob(conn: &mut SqliteConnection, sql: &str, bytes: Vec<u8>) {
    sqlx::query(AssertSqlSafe(sql))
        .bind(bytes)
        .execute(conn)
        .await
        .unwrap();
}

/// Pages through `files` `limit` at a time, requiring every page's cursor to move on and the
/// listing to end within `most` pages: the references listed, then the run of rows held back.
async fn paged(
    replica: &Replica,
    conn: &mut SqliteConnection,
    limit: usize,
    most: usize,
) -> (Vec<FileRef>, Vec<FileRef>) {
    let (mut values, mut held) = (Vec::new(), Vec::new());
    let mut from: Option<FilesFrom> = None;
    for _ in 0..most {
        let page = replica.files(conn, from.as_ref(), limit).await.unwrap();
        assert!(page.files.len() <= limit, "a page of {limit}");
        let run = if page.held_back {
            &mut held
        } else {
            assert!(held.is_empty(), "values listed after rows held back");
            &mut values
        };
        run.extend(page.files.iter().map(|r| r.file));
        let Some(next) = page.next else {
            return (values, held);
        };
        if let Some(from) = &from {
            assert!(next > *from, "pages of {limit}: the cursor did not move on");
        }
        from = Some(next);
    }
    panic!("pages of {limit}: no end within {most} pages");
}

/// Fields kept as this replica's own whose field names no file, showing values that begin as
/// references do, neither list nor stop a page.
#[tokio::test]
async fn pins_of_a_plain_field_never_stall_the_listing() {
    for (pins, limit) in [(1u8, 1usize), (3, 3), (3, 2), (2, 3), (4, 1)] {
        let world = World::new(30);
        let replica = Replica::new(lookalikes());
        let mut a = world.connect(0).await;
        run(&mut a, LOOKALIKES).await;
        for i in 0..4 {
            with_file(
                &mut a,
                "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
                file(i),
            )
            .await;
        }
        replica.install(&mut a).await.unwrap();
        sent(&replica, &mut a).await;
        replica.suspend(&mut a).await.unwrap();
        for i in 0..pins {
            with_blob(
                &mut a,
                &format!("UPDATE books SET thumb = ?1 WHERE id = {}", i + 1),
                vec![1, 0, i],
            )
            .await;
        }
        replica
            .resume(&mut a, fongo_sync_sqlite::Resume::Baseline)
            .await
            .unwrap();
        let inspection = replica.inspect(&mut a).await.unwrap();
        assert_eq!(inspection.pinned.len(), usize::from(pins));
        let (values, held) = paged(&replica, &mut a, limit, 20).await;
        let mut expected: Vec<FileRef> = (0..4).map(file).collect();
        expected.sort_by_key(|f| f.encode());
        assert_eq!(
            (values, held),
            (expected, vec![]),
            "{pins} pins, pages of {limit}"
        );
    }
}

/// Every kind of value that begins as a reference does without naming a file, in every source a
/// page reads (values kept, changes to a collection the registry lacks, fields kept as this
/// replica's own, rows held back), at several page sizes: every page moves on, the listing ends
/// within the pages its sources bound, lists nothing twice, and names exactly the contents
/// `refers` says are referred to.
#[tokio::test]
async fn every_page_moves_on_whatever_the_sources_hold() {
    let world = World::new(31);
    let replica = Replica::new(lookalikes());
    let mut b = world.connect(1).await;
    run(&mut b, LOOKALIKES).await;
    replica.install(&mut b).await.unwrap();
    let blob = |f: FileRef| Value::Blob(f.encode());
    let longer = |n: u8| {
        let mut b = file(n).encode();
        b.push(0);
        Value::Blob(b)
    };
    let sizeless = |n: u8| {
        let mut b = vec![1];
        b.extend_from_slice(&hash(n).0);
        Value::Blob(b)
    };
    let mut tick = 0;
    let mut at = |collection: &str, gid: u8, field: &str, value: Value| {
        tick += 1;
        change(collection, gid, field, value, tick)
    };
    let mut first = Vec::new();
    // Entities that will be held back, showing their first cover.
    for i in 1..=3u8 {
        first.push(at("books", i, DELETED, Value::Int(0)));
        first.push(at("books", i, "slot", Value::Int(i.into())));
        first.push(at("books", i, "cover", blob(file(90 + i))));
    }
    for i in 0..6u8 {
        let g = 10 + i;
        first.push(at("books", g, DELETED, Value::Int(0)));
        let (cover, thumb, junk) = match i % 3 {
            0 => (
                blob(file(20 + i)),
                Value::Blob(vec![1, i]),
                sizeless(40 + i),
            ),
            1 => (longer(20 + i), blob(file(30 + i)), blob(file(40 + i))),
            _ => (Value::Null, sizeless(30 + i), longer(40 + i)),
        };
        first.push(at("books", g, "cover", cover));
        first.push(at("books", g, "thumb", thumb));
        first.push(at("books", g, "junk", junk));
        first.push(at(
            "books",
            g,
            "title",
            Value::Text("\u{1}Middlemarch".into()),
        ));
        let elsewhere = match i % 3 {
            0 => blob(file(50 + i)),
            1 => longer(50 + i),
            _ => sizeless(50 + i),
        };
        first.push(at("annexes", 60 + i, DELETED, Value::Int(0)));
        first.push(at("annexes", 60 + i, "scan", elsewhere));
        first.push(at("annexes", 60 + i, "note", Value::Blob(vec![1])));
    }
    replica.apply(&mut b, &first).await.unwrap();
    // Rows of this replica's take the slots the held entities move to.
    for i in 1..=3u8 {
        run(
            &mut b,
            &format!(
                "INSERT INTO books (title, slot) VALUES ('Romola', {})",
                100 + i
            ),
        )
        .await;
    }
    replica.collect(&mut b).await.unwrap();
    sent(&replica, &mut b).await;
    let mut moved = Vec::new();
    for i in 1..=3u8 {
        moved.push(at("books", i, "slot", Value::Int((100 + i).into())));
        moved.push(at("books", i, "cover", blob(file(95 + i))));
    }
    let applied = replica.apply(&mut b, &moved).await.unwrap();
    assert_eq!(applied.held.len(), 3, "{applied:?}");
    // Fields kept as this replica's own: plain ones showing lookalikes and references, covers
    // showing references and NULL.
    replica.suspend(&mut b).await.unwrap();
    let mut pinned = Vec::new();
    for (gid, field, value) in [
        (10, "thumb", Some(vec![1, 7])),
        (11, "thumb", Some(vec![1])),
        (12, "thumb", Some(file(70).encode())),
        (13, "thumb", Some(file(71).encode())),
        (14, "cover", Some(file(80).encode())),
        (15, "cover", Some(file(81).encode())),
        (10, "cover", None),
    ] {
        let id = replica
            .key_for_gid(&mut b, "books", Gid([gid; 16]))
            .await
            .unwrap()
            .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE books SET {field} = ?1 WHERE json_array(id) = '{id}'"
        )))
        .bind(value.clone())
        .execute(&mut b)
        .await
        .unwrap();
        pinned.push(value);
    }
    replica
        .resume(&mut b, fongo_sync_sqlite::Resume::Baseline)
        .await
        .unwrap();
    assert_eq!(replica.inspect(&mut b).await.unwrap().pinned.len(), 7);

    let mut referred: Vec<u8> = Vec::new();
    for i in 0..6u8 {
        match i % 3 {
            0 => referred.extend([20 + i, 50 + i]),
            1 => referred.extend([30 + i, 40 + i]),
            _ => {}
        }
    }
    referred.extend([80, 81, 91, 92, 93, 96, 97, 98]);
    let mut asked: Vec<ContentHash> = (0..=100).map(hash).collect();
    asked.push(FileRef::of(b"held by nobody").hash);
    let answers = replica.refers(&mut b, &asked).await.unwrap();
    let says: BTreeSet<ContentHash> = asked
        .iter()
        .zip(answers)
        .filter(|(_, r)| *r)
        .map(|(h, _)| *h)
        .collect();
    let expected: BTreeSet<ContentHash> = referred.iter().map(|n| hash(*n)).collect();
    assert_eq!(says, expected);

    // Every value the sources may index begins with byte 1; each is one entry at most.
    let begins = |v: &Value| matches!(v, Value::Blob(b) if b.first() == Some(&1));
    let entries = first
        .iter()
        .chain(&moved)
        .filter(|c| begins(&c.value))
        .count()
        + pinned
            .iter()
            .flatten()
            .filter(|b| b.first() == Some(&1))
            .count();
    for limit in [1, 2, 3, 7] {
        let most = entries / limit + 3 / limit + 2;
        let (values, held) = paged(&replica, &mut b, limit, most).await;
        let encoded: Vec<Vec<u8>> = values.iter().map(FileRef::encode).collect();
        assert!(
            encoded.windows(2).all(|w| w[0] < w[1]),
            "pages of {limit}: values listed out of order or twice"
        );
        let distinct: BTreeSet<Vec<u8>> = held.iter().map(FileRef::encode).collect();
        assert_eq!(
            distinct.len(),
            held.len(),
            "pages of {limit}: held listed twice"
        );
        let listed: BTreeSet<ContentHash> = values.iter().chain(&held).map(|f| f.hash).collect();
        assert_eq!(listed, says, "pages of {limit}");
    }
}

/// Two values of a field at one clock, which only two databases writing as one node or a crafted
/// change give: a replica that lacks the collection keeps the greater, as one that has it shows
/// the greater, so a reference replaced by a greater value of any kind is referred to by
/// neither, and whatever the replica that has it refers to, the one that lacks it does too.
#[tokio::test]
async fn a_foreign_value_replaced_at_one_clock_refers_as_the_field_would() {
    let at = |value: Value| change("notes", 4, "scan", value, 7);
    let blob = |n: u8| Value::Blob(file(n).encode());
    // Pairs at one clock, each applied in both orders.
    let pairs = [
        (blob(1), Value::Blob(vec![2])),
        (blob(1), blob(2)),
        (blob(1), Value::Text("a path".into())),
        (Value::Int(5), blob(3)),
    ];
    let world = World::new(32);
    let mut n = 0;
    for (one, other) in pairs {
        for (first, second) in [(&one, &other), (&other, &one)] {
            let batch = |v: &Value| {
                vec![
                    change("notes", 4, DELETED, Value::Int(0), 1),
                    change("notes", 4, "book_id", Value::Ref(Gid([3; 16])), 2),
                    at(v.clone()),
                ]
            };
            let lacks = Replica::new(registry(0));
            let has = Replica::new(registry(2));
            let mut c = database(&world, n, &lacks).await;
            let mut b = database(&world, n + 1, &has).await;
            n += 2;
            for (replica, conn) in [(&lacks, &mut c), (&has, &mut b)] {
                replica.apply(conn, &batch(first)).await.unwrap();
                replica.apply(conn, &batch(second)).await.unwrap();
            }
            let asked: Vec<ContentHash> = (0..=4).map(hash).collect();
            let theirs = has.refers(&mut b, &asked).await.unwrap();
            let ours = lacks.refers(&mut c, &asked).await.unwrap();
            let greater = if first.total_cmp(second).is_gt() {
                first
            } else {
                second
            };
            let expected: Vec<bool> = (0..=4).map(|i| *greater == blob(i)).collect();
            assert_eq!(theirs, expected, "{first:?} then {second:?}");
            assert_eq!(ours, expected, "{first:?} then {second:?}");
            // Upgraded, the replica that lacked it holds what the other does.
            has.install(&mut c).await.unwrap();
            assert_eq!(has.refers(&mut c, &asked).await.unwrap(), expected);
        }
    }
}

/// Books whose cover is declared as a plain field, as naming files, or not at all.
fn cover(how: Option<bool>) -> Replica {
    let books = Collection::minted("books", "books", "id").field("title");
    Replica::new(
        Registry::new(vec![match how {
            None => books,
            Some(false) => books.field("cover"),
            Some(true) => books.file("cover"),
        }])
        .unwrap(),
    )
}

/// Books with no cover, its column retired.
fn cover_retired() -> Replica {
    Replica::new(
        Registry::new(vec![
            Collection::minted("books", "books", "id").field("title"),
        ])
        .unwrap()
        .retire("books", "cover")
        .unwrap(),
    )
}

/// Requires `replica`'s install and stepped install to be refused as lacking `books.cover`,
/// changing nothing.
async fn newer_registry(replica: &Replica, c: &mut SqliteConnection) {
    let before = dump(c).await;
    for outcome in [
        replica.install(c).await,
        replica.install_step(c, 1).await.map(drop),
    ] {
        match outcome {
            Err(Error::NewerRegistry { collection, field }) => {
                assert_eq!((collection.as_str(), field.as_str()), ("books", "cover"));
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(dump(c).await, before);
}

/// Requires `outcome` to be the refusal of `books.cover` as naming files or not.
fn refused<T: std::fmt::Debug>(outcome: Result<T, Error>, names_files: bool) {
    match outcome {
        Err(Error::FileKind {
            collection,
            field,
            names_files: asked,
        }) => assert_eq!(
            (collection.as_str(), field.as_str(), asked),
            ("books", "cover", names_files)
        ),
        other => panic!("{other:?}"),
    }
}

/// A field a registry this database was installed under declared as plain is never marked as
/// naming files, nor is a field one marked declared otherwise: install, a stepped install and
/// resume refuse, leaving the database as it was, and the registry before still installs. A
/// registry that leaves the field out is refused as well, as one of an older version. A field no
/// registry declared may be marked.
#[tokio::test]
async fn a_field_never_becomes_or_stops_being_one_that_names_files() {
    let world = World::new(33);
    let fresh = async |n: u64| {
        let mut c = world.connect(n).await;
        run(
            &mut c,
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
        )
        .await;
        with_file(
            &mut c,
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
            file(1),
        )
        .await;
        c
    };
    let (plain, none, marked) = (cover(Some(false)), cover(None), cover(Some(true)));
    let every = async |replica: &Replica, c: &mut SqliteConnection, names_files: bool| {
        let before = dump(c).await;
        refused(replica.install(c).await, names_files);
        refused(replica.install_step(c, 1).await, names_files);
        assert_eq!(dump(c).await, before);
    };

    // Declared plain, then marked; and declared plain, left out, then marked.
    for leave_out in [false, true] {
        let mut c = fresh(u64::from(leave_out)).await;
        plain.install(&mut c).await.unwrap();
        sent(&plain, &mut c).await;
        if leave_out {
            newer_registry(&none, &mut c).await;
            cover_retired().install(&mut c).await.unwrap();
        }
        every(&marked, &mut c, true).await;
        plain.install(&mut c).await.unwrap();
        run(&mut c, "UPDATE books SET title = 'Romola'").await;
        plain.collect(&mut c).await.unwrap();
        let out = sent(&plain, &mut c).await;
        assert!(out.iter().any(|c| c.field == "title"), "{out:?}");
        plain.suspend(&mut c).await.unwrap();
        let before = dump(&mut c).await;
        refused(
            marked.resume(&mut c, fongo_sync_sqlite::Resume::Send).await,
            true,
        );
        assert_eq!(dump(&mut c).await, before);
        plain
            .resume(&mut c, fongo_sync_sqlite::Resume::Send)
            .await
            .unwrap();
    }

    // Marked, then declared plain, or left out.
    let mut c = fresh(2).await;
    marked.install(&mut c).await.unwrap();
    every(&plain, &mut c, false).await;
    newer_registry(&none, &mut c).await;
    cover_retired().install(&mut c).await.unwrap();
    every(&plain, &mut c, false).await;
    marked.install(&mut c).await.unwrap();
    assert!(refers(&marked, &mut c, file(1)).await);

    // Declared by no registry before, whether or not a row holds it: marked.
    let mut c = fresh(3).await;
    none.install(&mut c).await.unwrap();
    marked.install(&mut c).await.unwrap();
    assert_eq!(every_file(&marked, &mut c, 10).await, [(file(1), true)]);

    // A stepped install whose found rows wait under a registry that declared the field plain:
    // marking it is refused, and the steps under that registry go on.
    let mut c = fresh(4).await;
    run(&mut c, "INSERT INTO books (title) VALUES ('Romola')").await;
    assert!(plain.install_step(&mut c, 1).await.unwrap().more);
    every(&marked, &mut c, true).await;
    support::collect_in_steps(&plain, &mut c, 1).await;
    let out = sent(&plain, &mut c).await;
    assert!(out.iter().any(|c| c.field == "cover"), "{out:?}");

    // Upgraded from layout 4, which had no file fields: every field its last registry declared
    // was plain, and one it did not declare may be marked.
    for (n, older) in [(5, &plain), (6, &none)] {
        let mut c = fresh(n).await;
        older.install(&mut c).await.unwrap();
        support::unnumbered_marks(&mut c).await;
        for sql in [
            "DROP INDEX fongo_shadow_files",
            "DROP INDEX fongo_foreign_files",
            "DROP INDEX fongo_pins_files",
            "ALTER TABLE fongo_pins DROP COLUMN shown",
            "DELETE FROM fongo_meta WHERE key IN ('files:books', 'plain:books')",
            "UPDATE fongo_meta SET value = 4 WHERE key = 'layout'",
        ] {
            run(&mut c, sql).await;
        }
        if n == 5 {
            every(&marked, &mut c, true).await;
            plain.install(&mut c).await.unwrap();
        } else {
            marked.install(&mut c).await.unwrap();
        }
    }
}

/// A database of `layout` 4 or 3, as an older build left it, with the rows `cover(Some(false))`
/// installed.
async fn at_older_layout(world: &World, layout: i64) -> SqliteConnection {
    let mut c = world.connect(0).await;
    run(
        &mut c,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
    )
    .await;
    with_file(
        &mut c,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    let plain = cover(Some(false));
    plain.install(&mut c).await.unwrap();
    sent(&plain, &mut c).await;
    let set = format!("UPDATE fongo_meta SET value = {layout} WHERE key = 'layout'");
    let mut downgrade = vec![
        "DROP INDEX fongo_shadow_files",
        "DROP INDEX fongo_foreign_files",
        "DROP INDEX fongo_pins_files",
        "ALTER TABLE fongo_pins DROP COLUMN shown",
        "DELETE FROM fongo_meta WHERE key IN ('files:books', 'plain:books')",
        set.as_str(),
    ];
    if layout == 3 {
        downgrade.push("DROP TABLE fongo_found");
    }
    support::unnumbered_marks(&mut c).await;
    for sql in downgrade {
        run(&mut c, sql).await;
    }
    c
}

/// The install that upgrades a database from layout 4 or 3 records which fields name files in
/// its own transaction: stopped at any statement it leaves the database as it was, and once
/// done the records are there, so no database this build upgraded lacks them.
#[tokio::test]
async fn an_upgrade_records_which_fields_name_files_with_it() {
    let plain = cover(Some(false));
    for layout in [4, 3] {
        let mut n = 1;
        loop {
            let mut c = at_older_layout(&World::new(34), layout).await;
            let before = dump(&mut c).await;
            let statements = support::statements::Statements::watch(&mut c).await;
            statements.stop_at(n);
            let upgraded = plain.install(&mut c).await;
            statements.stop_at(0);
            if upgraded.is_err() {
                assert_eq!(
                    dump(&mut c).await,
                    before,
                    "layout {layout}, stopped at {n}"
                );
                n += 1;
                continue;
            }
            let records: Vec<(String, String)> = sqlx::query_as(
                "SELECT key, CAST(value AS TEXT) FROM fongo_meta
                  WHERE key IN ('files:books', 'plain:books', 'layout') ORDER BY key",
            )
            .fetch_all(&mut c)
            .await
            .unwrap();
            assert_eq!(
                records,
                [
                    ("files:books".into(), String::new()),
                    ("layout".into(), "9".into()),
                    ("plain:books".into(), "cover,title".into()),
                ]
            );
            refused(cover(Some(true)).install(&mut c).await, true);
            eprintln!("upgrade from layout {layout}: {} statements", n - 1);
            break;
        }
    }
}

/// A change collected under a registry that marks a field as naming files claims its file
/// whatever registry hands the batch out: another process's on the same database that never
/// declared it, whose install is refused, or one installed later that retires the field.
#[tokio::test]
async fn an_outgoing_batch_claims_what_the_database_recorded_as_naming_files() {
    let world = World::new(37);
    let mut c = world.connect(0).await;
    run(
        &mut c,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
    )
    .await;
    let marking = cover(Some(true));
    marking.install(&mut c).await.unwrap();
    sent(&marking, &mut c).await;
    with_file(
        &mut c,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    marking.collect(&mut c).await.unwrap();
    let leaving = cover(None);
    // Another process on the database, with a registry that never declared the field.
    let outbox = leaving.outbox(&mut c, u32::MAX).await.unwrap();
    assert!(outbox.changes.iter().any(|ch| ch.field == "cover"));
    assert_eq!(outbox.files, vec![file(1)]);
    // The same registry, installed, is refused as one of an older version; one that retires the
    // field installs and claims it all the same.
    newer_registry(&leaving, &mut c).await;
    let retiring = cover_retired();
    retiring.install(&mut c).await.unwrap();
    let outbox = retiring.outbox(&mut c, u32::MAX).await.unwrap();
    assert!(outbox.changes.iter().any(|ch| ch.field == "cover"));
    assert_eq!(outbox.files, vec![file(1)]);
    assert_eq!(
        marking.outbox(&mut c, u32::MAX).await.unwrap().files,
        vec![file(1)]
    );
}

/// Nothing pending is not enough to retire with the last envelope merged: A sets F, landing at
/// 1; B sets F on a row of its own, landing at 2; A, not having pulled 2, sets G over F, landing
/// at 3. A has nothing pending and its state refers to F no more, yet the changes through 1 set
/// F, and so do those through 3. A's state is the changes through no position of the log until
/// it has merged 2: only then may it retire, with `through` 3, and by then it refers to F again.
#[tokio::test]
async fn an_own_envelope_past_one_not_merged_leaves_no_position_to_retire_through() {
    let world = World::new(38);
    let replica = Replica::new(registry(0));
    let mut a = database(&world, 0, &replica).await;
    let mut b = database(&world, 1, &replica).await;
    let mut log: Vec<Vec<Change>> = Vec::new();
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    log.push(sent(&replica, &mut a).await);
    with_file(
        &mut b,
        "INSERT INTO books (title, cover) VALUES ('Romola', ?1)",
        file(1),
    )
    .await;
    replica.collect(&mut b).await.unwrap();
    log.push(sent(&replica, &mut b).await);
    with_file(&mut a, "UPDATE books SET cover = ?1", file(2)).await;
    replica.collect(&mut a).await.unwrap();
    log.push(sent(&replica, &mut a).await);
    let through = |n: usize| -> Vec<Change> { log[..n].concat() };
    let settling = replica.settling(&mut a).await.unwrap();
    assert!(!settling.pending);
    assert!(!refers(&replica, &mut a, file(1)).await);
    for n in [1, 3] {
        let referred = support::files::referred(replica.registry(), &through(n));
        assert!(referred.contains(&hash(1)), "through {n}");
    }
    replica.apply(&mut a, &log[1]).await.unwrap();
    assert!(!replica.settling(&mut a).await.unwrap().pending);
    assert!(refers(&replica, &mut a, file(1)).await);
    assert!(support::files::referred(replica.registry(), &through(3)).contains(&hash(1)));
}

/// A row held back while its group's canonical entity is another member's: the file only that
/// row shows still counts and is claimed, whichever member the group's canonical entity is.
#[tokio::test]
async fn a_row_held_back_under_another_member_of_its_group_refers_to_its_file() {
    for (remote, apart) in [(1u8, false), (250, false), (1, true), (250, true)] {
        let world = World::new(35);
        let mut c = world.connect(0).await;
        run(
            &mut c,
            "CREATE TABLE books (
                id INTEGER PRIMARY KEY,
                title TEXT CHECK (title <> 'refused'),
                isbn TEXT UNIQUE,
                cover BLOB)",
        )
        .await;
        let replica = Replica::new(
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .field("isbn")
                    .file("cover")
                    .identity(&["isbn"]),
            ])
            .unwrap(),
        );
        replica.install(&mut c).await.unwrap();
        with_file(
            &mut c,
            "INSERT INTO books (title, isbn, cover) VALUES ('Middlemarch', 'i', ?1)",
            file(1),
        )
        .await;
        replica.collect(&mut c).await.unwrap();
        sent(&replica, &mut c).await;
        let mine = replica.gid_of(&mut c, "books", 1).await.unwrap().unwrap();
        // Elsewhere, later: an entity of the same isbn whose title the table refuses, and a new
        // cover for this replica's own entity, so that only the row shows the first.
        let far = |counter| Hlc {
            wall_ms: 0xFFFF_FFFF_0000,
            counter,
            node: Gid([200; 16]),
        };
        let at = |gid: Gid, field: &str, value: Value, n: u32| Change {
            collection: "books".into(),
            gid,
            field: field.into(),
            value,
            clock: far(n),
        };
        let theirs = Gid([remote; 16]);
        let batch = [
            at(theirs, DELETED, Value::Int(0), 1),
            at(theirs, "title", Value::Text("refused".into()), 3),
            at(theirs, "cover", Value::Blob(file(2).encode()), 4),
            at(theirs, "isbn", Value::Text("i".into()), 2),
            at(mine, "cover", Value::Blob(file(3).encode()), 5),
        ];
        // Apart: their entity is held back before its isbn joins it to this replica's, whose
        // row stays mapped under its own id while the group is held under the canonical one.
        let applied = if apart {
            replica.apply(&mut c, &batch[..3]).await.unwrap();
            replica.apply(&mut c, &batch[3..]).await.unwrap()
        } else {
            replica.apply(&mut c, &batch).await.unwrap()
        };
        let shown: Vec<u8> = sqlx::query_scalar("SELECT cover FROM books")
            .fetch_one(&mut c)
            .await
            .unwrap();
        assert_eq!(shown, file(1).encode(), "{applied:?}");
        assert!(!replica.inspect(&mut c).await.unwrap().held.is_empty());
        assert!(
            refers(&replica, &mut c, file(1)).await,
            "remote {remote}, apart {apart}"
        );
        assert!(
            replica
                .files_to_claim(&mut c)
                .await
                .unwrap()
                .contains(&file(1)),
            "remote {remote}, apart {apart}"
        );
        assert!(
            every_file(&replica, &mut c, 10)
                .await
                .contains(&(file(1), true)),
            "remote {remote}, apart {apart}"
        );
    }
}

/// Whatever a file column holds, no operation fails for it: a value that is not a reference is
/// collected and sent as data, written locally, while suspended, found at an install or
/// arriving from elsewhere, and names no file.
#[tokio::test]
async fn no_operation_fails_for_what_a_file_column_holds() {
    let world = World::new(36);
    let replica = Replica::new(registry(1));
    let values = ["'covers/1.jpg'", "42", "1.5", "x'0102'", "x'01'", "NULL"];
    // Found at a first install, whole and in steps.
    for (n, stepped) in [(0, false), (1, true)] {
        let mut c = world.connect(n).await;
        for sql in SCHEMA {
            run(&mut c, sql).await;
        }
        for v in values {
            run(
                &mut c,
                &format!("INSERT INTO books (title, cover) VALUES ('t', {v})"),
            )
            .await;
        }
        if stepped {
            while replica.install_step(&mut c, 1).await.unwrap().more {}
        } else {
            replica.install(&mut c).await.unwrap();
        }
        assert_eq!(sent(&replica, &mut c).await.len(), 3 * values.len() - 1);
    }
    let mut a = database(&world, 2, &replica).await;
    let mut b = database(&world, 3, &replica).await;
    run(&mut b, "INSERT INTO books (title) VALUES ('Romola')").await;
    replica.collect(&mut b).await.unwrap();
    let from_b = sent(&replica, &mut b).await;
    for (i, v) in values.iter().enumerate() {
        run(
            &mut a,
            &format!("INSERT INTO books (title, cover) VALUES ('t{i}', {v})"),
        )
        .await;
    }
    // An apply collects first; then collects whole and in steps.
    replica.apply(&mut a, &from_b).await.unwrap();
    let out = sent(&replica, &mut a).await;
    assert_eq!(
        out.iter().filter(|c| c.field == "cover").count(),
        values.len() - 1,
        "{out:?}"
    );
    for v in values {
        run(
            &mut a,
            &format!("UPDATE books SET cover = {v} WHERE id = 1"),
        )
        .await;
        replica.collect_step(&mut a, 1).await.counted().unwrap();
        run(
            &mut a,
            &format!("UPDATE books SET cover = {v} WHERE id = 2"),
        )
        .await;
        replica.collect(&mut a).await.unwrap();
    }
    // Written while suspended, sent or kept as this replica's own on resuming.
    for how in [
        fongo_sync_sqlite::Resume::Send,
        fongo_sync_sqlite::Resume::Baseline,
    ] {
        replica.suspend(&mut a).await.unwrap();
        run(
            &mut a,
            "UPDATE books SET cover = 'covers/2.jpg' WHERE id = 3",
        )
        .await;
        replica.resume(&mut a, how).await.unwrap();
        run(&mut a, "UPDATE books SET cover = 7 WHERE id = 4").await;
    }
    let out = sent(&replica, &mut a).await;
    replica.apply(&mut b, &out).await.unwrap();
    replica.collect(&mut b).await.unwrap();
    run(&mut a, "DELETE FROM books").await;
    replica.collect(&mut a).await.unwrap();
    replica
        .purge_step(&mut a, u64::MAX, None, 100)
        .await
        .unwrap();
    replica.uninstall(&mut a).await.unwrap();
    replica.install(&mut b).await.unwrap();
    assert!(replica.files_to_claim(&mut b).await.unwrap().is_empty());
    assert!(every_file(&replica, &mut b, 10).await.is_empty());
}

/// A row held back that shows a file no change held names, asked through a registry that leaves
/// the file field out, which every install refuses, or installed with one that retires it: the
/// file is still claimed and referred to.
#[tokio::test]
async fn a_row_held_back_refers_to_its_file_under_a_registry_that_leaves_the_field_out() {
    let world = World::new(39);
    let mut c = world.connect(0).await;
    run(
        &mut c,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT CHECK (title <> 'refused'), cover BLOB)",
    )
    .await;
    let marking = cover(Some(true));
    marking.install(&mut c).await.unwrap();
    with_file(
        &mut c,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    marking.collect(&mut c).await.unwrap();
    sent(&marking, &mut c).await;
    let mine = marking.gid_of(&mut c, "books", 1).await.unwrap().unwrap();
    let at = |field: &str, value: Value, n: u32| Change {
        collection: "books".into(),
        gid: mine,
        field: field.into(),
        value,
        clock: Hlc {
            wall_ms: 0xFFFF_FFFF_0000,
            counter: n,
            node: Gid([200; 16]),
        },
    };
    marking
        .apply(
            &mut c,
            &[
                at("title", Value::Text("refused".into()), 1),
                at("cover", Value::Blob(file(2).encode()), 2),
            ],
        )
        .await
        .unwrap();
    assert!(!marking.inspect(&mut c).await.unwrap().held.is_empty());
    assert!(
        marking
            .files_to_claim(&mut c)
            .await
            .unwrap()
            .contains(&file(1))
    );
    let leaving = cover(None);
    newer_registry(&leaving, &mut c).await;
    let retiring = cover_retired();
    for (replica, install) in [(leaving, false), (retiring, true)] {
        if install {
            replica.install(&mut c).await.unwrap();
        }
        assert!(!replica.inspect(&mut c).await.unwrap().held.is_empty());
        assert!(refers(&replica, &mut c, file(1)).await);
        assert!(
            replica
                .files_to_claim(&mut c)
                .await
                .unwrap()
                .contains(&file(1))
        );
    }
}

/// A device whose registry never declared `notes.scan`, or lacks notes altogether, resends what it
/// keeps: the batch carries the reference in `scan` and claims it.
#[tokio::test]
async fn a_resend_by_an_older_registry_claims_the_files_it_resends() {
    let world = World::new(40);
    let newer = Replica::new(registry(2));
    let mut a = database(&world, 0, &newer).await;
    for (n, version) in [(1u64, 1u8), (2, 0)] {
        let older = Replica::new(registry(version));
        let mut b = database(&world, n, &older).await;
        run(&mut a, "INSERT INTO books (title) VALUES ('Middlemarch')").await;
        with_file(
            &mut a,
            "INSERT INTO notes (book_id, body, scan) VALUES (1, 'x', ?1)",
            file(7),
        )
        .await;
        newer.collect(&mut a).await.unwrap();
        let batch = sent(&newer, &mut a).await;
        older.apply(&mut b, &batch).await.unwrap();
        sent(&older, &mut b).await;
        assert!(refers(&older, &mut b, file(7)).await);
        older.resend(&mut b).await.unwrap();
        let (out, claimed) = sent_claiming(&older, &mut b).await;
        assert!(
            out.iter()
                .any(|c| c.field == "scan" && c.value == Value::Blob(file(7).encode())),
            "version {version}"
        );
        assert!(claimed.contains(&file(7)), "version {version}: {claimed:?}");
        run(&mut a, "DELETE FROM books").await;
        newer.collect(&mut a).await.unwrap();
        sent(&newer, &mut a).await;
    }
}

/// A replica whose registry marks a field the database never recorded collects without
/// installing first: what it collects is claimed.
#[tokio::test]
async fn a_collect_under_an_uninstalled_registry_claims_what_it_collects() {
    let world = World::new(41);
    let mut c = world.connect(0).await;
    run(
        &mut c,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
    )
    .await;
    cover(None).install(&mut c).await.unwrap();
    let marking = cover(Some(true));
    with_file(
        &mut c,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    marking.collect(&mut c).await.unwrap();
    let (out, claimed) = sent_claiming(&marking, &mut c).await;
    assert!(out.iter().any(|ch| ch.field == "cover"), "{out:?}");
    assert_eq!(claimed, vec![file(1)]);
}

/// A registry that marks as naming files a field the database recorded as plain, or the reverse,
/// is refused by every operation that reads it, not only by an install, and changes nothing.
#[tokio::test]
async fn every_operation_refuses_a_registry_the_database_recorded_otherwise() {
    for (installed, used) in [(Some(false), Some(true)), (Some(true), Some(false))] {
        let world = World::new(42);
        let mut c = world.connect(0).await;
        run(
            &mut c,
            "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB)",
        )
        .await;
        cover(installed).install(&mut c).await.unwrap();
        with_file(
            &mut c,
            "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
            file(1),
        )
        .await;
        let other = cover(used);
        let names_files = used == Some(true);
        let before = dump(&mut c).await;
        refused(other.collect(&mut c).await, names_files);
        refused(other.collect_reported(&mut c).await, names_files);
        refused(other.collect_step(&mut c, 10).await.counted(), names_files);
        refused(other.apply(&mut c, &[]).await, names_files);
        refused(other.resend(&mut c).await, names_files);
        refused(
            other.purge_step(&mut c, u64::MAX, None, 10).await,
            names_files,
        );
        refused(other.suspend(&mut c).await, names_files);
        refused(other.suspend_reported(&mut c).await, names_files);
        assert_eq!(dump(&mut c).await, before);
    }
}

/// A declaration collects what was written first, and reports what that collect did to the
/// files: a reference it replaces is dropped, a new one added, and a value that is not a
/// reference is reported as such.
#[tokio::test]
async fn a_declaration_reports_what_its_collect_does_to_the_files() {
    let world = World::new(43);
    let replica = Replica::new(registry(0));
    let mut c = database(&world, 0, &replica).await;
    with_file(
        &mut c,
        "INSERT INTO books (title, cover) VALUES ('a', ?1)",
        file(1),
    )
    .await;
    with_file(
        &mut c,
        "INSERT INTO books (title, cover) VALUES ('b', ?1)",
        file(2),
    )
    .await;
    replica.collect(&mut c).await.unwrap();
    with_file(&mut c, "UPDATE books SET cover = ?1 WHERE id = 1", file(3)).await;
    run(&mut c, "UPDATE books SET cover = x'0102' WHERE id = 2").await;
    let declared = replica
        .declare_same(&mut c, "books", "[1]", "[2]")
        .await
        .unwrap();
    assert_eq!(
        replica
            .refers(&mut c, &[hash(1), hash(2), hash(3)])
            .await
            .unwrap(),
        [false, false, true]
    );
    let mut want = changes(&[file(3)], &[file(1), file(2)]);
    want.not_references = vec![("books".into(), "[2]".into(), "cover".into())];
    let mut got = declared.files;
    got.dropped.sort();
    assert_eq!(got, want);
}

/// Books with a cover fetched as `cover` says and a text fetched on demand; notes with a scan
/// fetched automatically.
fn modes(cover: Fetch) -> Replica {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("slot")
        .file_fetched("cover", cover)
        .file_fetched("text", Fetch::OnDemand);
    let notes = Collection::minted("notes", "notes", "id")
        .owner("book_id", "books")
        .field("body")
        .file("scan");
    Replica::new(Registry::new(vec![books, notes]).unwrap())
}

async fn moded(world: &World, n: u64, replica: &Replica) -> SqliteConnection {
    let mut conn = world.connect(n).await;
    for sql in [
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, slot INTEGER UNIQUE,
            cover BLOB, text BLOB)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY,
            book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE, body TEXT, scan BLOB)",
    ] {
        run(&mut conn, sql).await;
    }
    replica.install(&mut conn).await.unwrap();
    conn
}

/// `fetch_of` answers `None` exactly where `refers` answers false; a content some automatic
/// field names is automatic, even where an on-demand field names it too; one only on-demand
/// fields or undeclared data name is on demand.
#[tokio::test]
async fn fetch_of_answers_each_contents_mode_from_the_fields_naming_it() {
    let world = World::new(40);
    let replica = modes(Fetch::Automatic);
    let mut a = moded(&world, 0, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    with_file(&mut a, "UPDATE books SET text = ?1", file(2)).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, text) VALUES ('Romola', ?1)",
        file(3),
    )
    .await;
    with_file(
        &mut a,
        "INSERT INTO notes (book_id, body, scan) VALUES (2, 'both', ?1)",
        file(3),
    )
    .await;
    with_file(
        &mut a,
        "INSERT INTO books (title, text) VALUES ('Felix Holt', ?1)",
        file(4),
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    let all: Vec<ContentHash> = (1..=5).map(hash).collect();
    assert_eq!(
        replica.fetch_of(&mut a, &all).await.unwrap(),
        [
            Some(Fetch::Automatic),
            Some(Fetch::OnDemand),
            Some(Fetch::Automatic),
            Some(Fetch::OnDemand),
            None
        ]
    );
    let refers = replica.refers(&mut a, &all).await.unwrap();
    let fetch = replica.fetch_of(&mut a, &all).await.unwrap();
    assert_eq!(
        refers,
        fetch.iter().map(Option::is_some).collect::<Vec<_>>()
    );

    // A registry that does not declare `text` still counts what it holds: on demand.
    let sent = sent(&replica, &mut a).await;
    let older = Replica::new(
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("slot")
                .file("cover"),
        ])
        .unwrap(),
    );
    let mut b = world.connect(1).await;
    run(
        &mut b,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, slot INTEGER UNIQUE, cover BLOB)",
    )
    .await;
    older.install(&mut b).await.unwrap();
    older.apply(&mut b, &sent).await.unwrap();
    assert_eq!(
        older.fetch_of(&mut b, &all).await.unwrap(),
        [
            Some(Fetch::Automatic),
            Some(Fetch::OnDemand),
            Some(Fetch::OnDemand),
            Some(Fetch::OnDemand),
            None
        ]
    );
}

/// A row held back shows its file in the mode of the field it is in.
#[tokio::test]
async fn a_row_held_back_names_its_file_in_its_fields_mode() {
    let world = World::new(41);
    let replica = modes(Fetch::Automatic);
    let mut a = moded(&world, 0, &replica).await;
    let mut b = moded(&world, 1, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, slot, cover) VALUES ('Middlemarch', 1, ?1)",
        file(1),
    )
    .await;
    with_file(&mut a, "UPDATE books SET text = ?1", file(2)).await;
    run(
        &mut a,
        "INSERT INTO books (title, slot) VALUES ('Romola', 2)",
    )
    .await;
    replica.collect(&mut a).await.unwrap();
    replica
        .apply(&mut b, &sent(&replica, &mut a).await)
        .await
        .unwrap();
    // Elsewhere the first book moves, with new files, to a slot this replica gives its second.
    with_file(
        &mut a,
        "UPDATE books SET slot = 3, cover = ?1 WHERE id = 1",
        file(5),
    )
    .await;
    with_file(&mut a, "UPDATE books SET text = ?1 WHERE id = 1", file(6)).await;
    replica.collect(&mut a).await.unwrap();
    run(&mut b, "UPDATE books SET slot = 3 WHERE title = 'Romola'").await;
    replica.collect(&mut b).await.unwrap();
    sent(&replica, &mut b).await;
    let applied = replica
        .apply(&mut b, &sent(&replica, &mut a).await)
        .await
        .unwrap();
    assert_eq!(applied.held.len(), 1, "{applied:?}");
    // Only the row held back shows the first files; the merged entries name the new ones.
    assert_eq!(
        replica
            .fetch_of(&mut b, &[hash(1), hash(2), hash(5), hash(6)])
            .await
            .unwrap(),
        [
            Some(Fetch::Automatic),
            Some(Fetch::OnDemand),
            Some(Fetch::Automatic),
            Some(Fetch::OnDemand)
        ]
    );
}

/// The mode is not recorded with the fields that name files: a registry that changes only a
/// field's mode installs, and its answers follow it; one that unmarks the field is refused.
#[tokio::test]
async fn a_registry_may_change_a_fields_mode_but_not_unmark_it() {
    let world = World::new(42);
    let automatic = modes(Fetch::Automatic);
    let mut a = moded(&world, 0, &automatic).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    automatic.collect(&mut a).await.unwrap();
    let on_demand = modes(Fetch::OnDemand);
    on_demand.install(&mut a).await.unwrap();
    assert_eq!(
        on_demand.fetch_of(&mut a, &[hash(1)]).await.unwrap(),
        [Some(Fetch::OnDemand)]
    );
    automatic.install(&mut a).await.unwrap();
    assert_eq!(
        automatic.fetch_of(&mut a, &[hash(1)]).await.unwrap(),
        [Some(Fetch::Automatic)]
    );
    assert_ne!(
        automatic.registry().fetch_modes(),
        on_demand.registry().fetch_modes()
    );
    let unmarked = Replica::new(
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("slot")
                .field("cover")
                .file_fetched("text", Fetch::OnDemand),
            Collection::minted("notes", "notes", "id")
                .owner("book_id", "books")
                .field("body")
                .file("scan"),
        ])
        .unwrap(),
    );
    refused(unmarked.install(&mut a).await, false);
}

/// A registry that retires a field naming files and changes another's mode installs: the retired
/// field's files are still referred to, on demand, and the other follows its new mode. Leaving
/// the field out instead is refused as an older registry.
#[tokio::test]
async fn a_registry_may_retire_a_file_field_and_change_another_fields_mode() {
    let world = World::new(43);
    let automatic = modes(Fetch::Automatic);
    let mut a = moded(&world, 0, &automatic).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    with_file(&mut a, "UPDATE books SET text = ?1", file(2)).await;
    automatic.collect(&mut a).await.unwrap();
    let books = || {
        Collection::minted("books", "books", "id")
            .field("title")
            .field("slot")
            .file_fetched("cover", Fetch::OnDemand)
    };
    let notes = || {
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body")
            .file("scan")
    };
    let lacking = Replica::new(Registry::new(vec![books(), notes()]).unwrap());
    match lacking.install(&mut a).await {
        Err(Error::NewerRegistry { collection, field }) => {
            assert_eq!((collection.as_str(), field.as_str()), ("books", "text"));
        }
        other => panic!("{other:?}"),
    }
    let retiring = Replica::new(
        Registry::new(vec![books(), notes()])
            .unwrap()
            .retire("books", "text")
            .unwrap(),
    );
    retiring.install(&mut a).await.unwrap();
    assert_eq!(
        retiring.registry().fetch_modes(),
        [
            ("books", "cover", Fetch::OnDemand),
            ("notes", "scan", Fetch::Automatic)
        ]
    );
    assert_eq!(
        retiring
            .fetch_of(&mut a, &[hash(1), hash(2), hash(3)])
            .await
            .unwrap(),
        [Some(Fetch::OnDemand), Some(Fetch::OnDemand), None]
    );
}

/// A content an on-demand field named that an automatic field comes to name is reported in
/// `automatic`, not in `added`; one only on-demand fields name is reported only in `added`.
#[tokio::test]
async fn a_content_an_automatic_field_comes_to_name_is_reported_to_fetch() {
    let world = World::new(43);
    let replica = modes(Fetch::Automatic);
    let mut a = moded(&world, 0, &replica).await;
    with_file(
        &mut a,
        "INSERT INTO books (title, text) VALUES ('Middlemarch', ?1)",
        file(1),
    )
    .await;
    let first = replica.collect_reported(&mut a).await.unwrap().files;
    assert_eq!((first.added, first.automatic), (vec![file(1)], vec![]));
    with_file(
        &mut a,
        "INSERT INTO books (title, cover) VALUES ('Romola', ?1)",
        file(1),
    )
    .await;
    let second = replica.collect_reported(&mut a).await.unwrap().files;
    assert_eq!((second.added, second.automatic), (vec![], vec![file(1)]));
}
