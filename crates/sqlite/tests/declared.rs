//! Two records made one, declared so by hand or found to be so by an identity: what each replica
//! shows, keeps and reports, whatever else was written meanwhile and in whatever order it
//! arrives. Every apply, collect and declaration is checked against the reference model, and
//! every settled replica must show its view.

mod support;

use fongo_sync_sqlite::core::{ALIAS, Change, Strategy, Value};
use fongo_sync_sqlite::{Collection, Error, Refusal, Registry, Touched};
use support::Counted;
use support::peer::{Peer, later, make, same_everywhere, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (
        id INTEGER PRIMARY KEY,
        title TEXT,
        isbn TEXT UNIQUE,
        pages INTEGER,
        status TEXT,
        finished INTEGER)",
    "CREATE TABLE notes (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        body TEXT)",
    "CREATE TABLE loans (
        id INTEGER PRIMARY KEY,
        book_id INTEGER REFERENCES books(id) ON DELETE SET NULL,
        borrower TEXT)",
    // A book is read at one place at a time.
    "CREATE TABLE readings (
        id INTEGER PRIMARY KEY,
        book_id INTEGER NOT NULL UNIQUE REFERENCES books(id) ON DELETE CASCADE,
        page INTEGER)",
    "CREATE TABLE tags (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        tag TEXT NOT NULL,
        PRIMARY KEY (book_id, tag))",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT)",
    // Kept on each device alone: where its reader is in a book, and the books on its own shelf,
    // which may not be removed while shelved.
    "CREATE TABLE positions (
        book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
        page INTEGER)",
    "CREATE TABLE shelf (book_id INTEGER NOT NULL REFERENCES books(id))",
    // An identity no index enforces, so one replica can hold two rows that are one.
    "CREATE TABLE series (id INTEGER PRIMARY KEY, code TEXT)",
];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .field_with("pages", Strategy::Max)
            .field("status")
            .field("finished")
            .together(&["status", "finished"])
            .identity(&["isbn"])
            .local_dependent("positions", "book_id"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::minted("loans", "loans", "id")
            .reference("book_id", "books")
            .field("borrower"),
        Collection::minted("readings", "readings", "id")
            .owner("book_id", "books")
            .field("page"),
        Collection::natural("tags", "tags", &["book_id", "tag"])
            .owner("book_id", "books")
            .field("tag"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
        Collection::minted("series", "series", "id")
            .field("code")
            .identity(&["code"]),
    ])
    .unwrap()
}

/// What every replica must show alike: each book by title, and what names it by its title.
const ROWS: &str = "
    SELECT 'book ' || COALESCE(title, '-') FROM books
    UNION ALL SELECT 'note ' || n.body || ' on ' || b.title
      FROM notes n JOIN books b ON b.id = n.book_id
    UNION ALL SELECT 'loan to ' || l.borrower || ' of ' || COALESCE(b.title, '-')
      FROM loans l LEFT JOIN books b ON b.id = l.book_id
    UNION ALL SELECT 'reading at ' || r.page || ' of ' || b.title
      FROM readings r JOIN books b ON b.id = r.book_id
    UNION ALL SELECT 'tag ' || t.tag || ' on ' || b.title
      FROM tags t JOIN books b ON b.id = t.book_id
    ORDER BY 1";

/// Two books on every peer, the second to be folded into the first, each known by a note on it.
async fn two_books(peers: &mut [Peer], hub: &mut Vec<Change>) {
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch'), (2, 'Middlemarch')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'kept'), (2, 'folded')")
        .await;
    settle(peers, hub).await;
}

/// The local id of the book the note `body` is on.
async fn book_of(peer: &mut Peer, body: &str) -> i64 {
    peer.int(&format!("SELECT book_id FROM notes WHERE body = '{body}'"))
        .await
}

/// The local id of the only book.
async fn only_book(peer: &mut Peer) -> i64 {
    assert_eq!(peer.int("SELECT count(*) FROM books").await, 1);
    peer.int("SELECT id FROM books").await
}

/// Every book a note or loan names, and every book a position names, is the only book.
async fn all_name_the_only_book(peer: &mut Peer) -> i64 {
    let book = only_book(peer).await;
    for sql in [
        "SELECT count(*) FROM notes WHERE book_id <> (SELECT id FROM books)",
        "SELECT count(*) FROM loans WHERE book_id IS NOT (SELECT id FROM books)",
        "SELECT count(*) FROM positions WHERE book_id <> (SELECT id FROM books)",
    ] {
        assert_eq!(peer.int(sql).await, 0, "{sql}");
    }
    book
}

fn key(id: i64) -> String {
    format!("[{id}]")
}

fn listed<'t>(touched: &'t [Touched], collection: &str, id: i64) -> Option<&'t Touched> {
    touched
        .iter()
        .find(|t| t.collection == collection && t.key == key(id))
}

// The loss a delete and a move make, and the declaration that has none.

/// How an application folds one record into another without the kernel's help: it moves the
/// children and deletes the record. What another replica adds to it meanwhile is lost.
#[tokio::test]
async fn folding_by_moving_and_deleting_loses_what_another_replica_added_meanwhile() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    let x = book_of(&mut peers[1], "folded").await;
    peers[1]
        .run(&format!(
            "INSERT INTO notes (book_id, body) VALUES ({x}, 'added')"
        ))
        .await;
    peers[1]
        .run(&format!(
            "INSERT INTO loans (book_id, borrower) VALUES ({x}, 'Dorothea')"
        ))
        .await;
    peers[1].push(&mut hub).await;
    peers[0]
        .run("UPDATE notes SET book_id = 1 WHERE book_id = 2")
        .await;
    peers[0].run("DELETE FROM books WHERE id = 2").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "book Middlemarch",
            "loan to Dorothea of -",
            "note folded on Middlemarch",
            "note kept on Middlemarch",
        ]
    );
}

/// The same fold as a declaration: the note and the loan added under the folded book, before
/// or after the declaration by the clock, follow the book kept, on both replicas.
#[tokio::test]
async fn what_another_replica_adds_to_a_folded_record_follows_the_record_kept() {
    for added_first in [true, false] {
        let mut hub = Vec::new();
        let mut peers = make(2, SCHEMA, registry).await;
        two_books(&mut peers, &mut hub).await;
        let x = book_of(&mut peers[1], "folded").await;
        let add = format!(
            "INSERT INTO notes (book_id, body) VALUES ({x}, 'added');
             INSERT INTO loans (book_id, borrower) VALUES ({x}, 'Dorothea')"
        );
        if added_first {
            peers[1].run(&add).await;
            peers[1].push(&mut hub).await;
            later();
        }
        let declared = peers[0].declare("books", 1, 2).await.unwrap();
        assert_eq!(declared.kept, "[1]");
        assert_eq!(declared.removed.as_deref(), Some("[2]"));
        assert!(declared.held.is_empty(), "{:?}", declared.held);
        if !added_first {
            later();
            peers[1].run(&add).await;
            peers[1].push(&mut hub).await;
        }
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            [
                "book Middlemarch",
                "loan to Dorothea of Middlemarch",
                "note added on Middlemarch",
                "note folded on Middlemarch",
                "note kept on Middlemarch",
            ],
            "added first: {added_first}"
        );
        assert_eq!(all_name_the_only_book(&mut peers[0]).await, 1);
        let kept = all_name_the_only_book(&mut peers[1]).await;
        let gid = peers[1].gid("books", kept).await;
        assert_eq!(gid, peers[0].gid("books", 1).await);
    }
}

/// On a replica that has not heard of the declaration, the row kept is the one that stands for
/// the record's id: the smaller of the two, whichever the declaring replica kept.
#[tokio::test]
async fn elsewhere_the_row_kept_is_the_one_holding_the_smaller_id() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    let (a, b) = (
        peers[0].gid("books", 1).await,
        peers[0].gid("books", 2).await,
    );
    let (keep, fold) = if a < b { (2, 1) } else { (1, 2) };
    peers[0].declare("books", keep, fold).await.unwrap();
    assert_eq!(only_book(&mut peers[0]).await, keep);
    let small = a.min(b);
    let theirs = peers[1]
        .replica
        .clone()
        .key_for_gid(&mut peers[1].conn, "books", small)
        .await
        .unwrap()
        .unwrap();
    settle(&mut peers, &mut hub).await;
    assert_eq!(key(only_book(&mut peers[1]).await), theirs);
    assert_eq!(peers[0].gid("books", keep).await, small);
}

/// Three replicas: one declares, the others add to both books meanwhile, one of them before
/// it hears of the declaration and one after.
#[tokio::test]
async fn three_replicas_adding_to_both_books_meet_in_one() {
    let mut hub = Vec::new();
    let mut peers = make(3, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    for (i, who) in [(1, "second"), (2, "third")] {
        let x = book_of(&mut peers[i], "folded").await;
        let y = book_of(&mut peers[i], "kept").await;
        peers[i]
            .run(&format!(
                "INSERT INTO notes (book_id, body) VALUES ({x}, '{who} on x'), ({y}, '{who} on y')"
            ))
            .await;
    }
    peers[1].push(&mut hub).await;
    peers[0].declare("books", 1, 2).await.unwrap();
    peers[0].push(&mut hub).await;
    peers[2].pull(&hub).await;
    let only = only_book(&mut peers[2]).await;
    peers[2]
        .run(&format!(
            "INSERT INTO loans (book_id, borrower) VALUES ({only}, 'Celia')"
        ))
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "book Middlemarch",
            "loan to Celia of Middlemarch",
            "note folded on Middlemarch",
            "note kept on Middlemarch",
            "note second on x on Middlemarch",
            "note second on y on Middlemarch",
            "note third on x on Middlemarch",
            "note third on y on Middlemarch",
        ]
    );
    for peer in peers.iter_mut() {
        all_name_the_only_book(peer).await;
    }
}

/// One replica declares A and B one, another B and C: the three are one record everywhere,
/// though nobody said A and C were.
#[tokio::test]
async fn declarations_that_share_a_record_join_all_three() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'A'), (2, 'B'), (3, 'C')")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0].declare("books", 1, 2).await.unwrap();
    let (b, c) = (
        book_of(&mut peers[1], "b").await,
        book_of(&mut peers[1], "c").await,
    );
    peers[1].declare("books", c, b).await.unwrap();
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, ROWS).await;
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(peers[0].int("SELECT count(*) FROM books").await, 1);
    for peer in peers.iter_mut() {
        all_name_the_only_book(peer).await;
    }
}

/// Two replicas declare the same pair, each keeping the other book: one record, and each keeps
/// the row it was told to.
#[tokio::test]
async fn opposite_declarations_of_one_pair_keep_each_replicas_choice() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    peers[0].declare("books", 1, 2).await.unwrap();
    let (x, y) = (
        book_of(&mut peers[1], "folded").await,
        book_of(&mut peers[1], "kept").await,
    );
    peers[1].declare("books", x, y).await.unwrap();
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, ROWS).await;
    assert_eq!(all_name_the_only_book(&mut peers[0]).await, 1);
    assert_eq!(all_name_the_only_book(&mut peers[1]).await, x);
    assert_eq!(hub.iter().filter(|c| c.field == ALIAS).count(), 2);
}

/// A replica that has not heard of the declaration deletes one of the two books, before or after
/// it by the clock, and the two reach each other in either order. The record lives on, with the
/// values of the book not deleted; what the delete took with it on that replica stays gone.
#[tokio::test]
async fn a_merge_outlives_a_delete_made_without_knowledge_of_it() {
    for deleted in ["folded", "kept"] {
        for delete_first in [true, false] {
            for delivered_first in [true, false] {
                let case = format!(
                    "deleted {deleted}, deleted first {delete_first}, delivered first {delivered_first}"
                );
                let mut hub = Vec::new();
                let mut peers = make(2, SCHEMA, registry).await;
                peers[0]
                    .run("INSERT INTO books (id, title) VALUES (1, 'kept'), (2, 'folded')")
                    .await;
                peers[0]
                    .run("INSERT INTO notes (book_id, body) VALUES (1, 'kept'), (2, 'folded')")
                    .await;
                settle(&mut peers, &mut hub).await;
                let gone = book_of(&mut peers[1], deleted).await;
                let delete = format!("DELETE FROM books WHERE id = {gone}");
                if delete_first {
                    peers[1].run(&delete).await;
                    later();
                }
                peers[0].declare("books", 1, 2).await.unwrap();
                if !delete_first {
                    later();
                    peers[1].run(&delete).await;
                }
                if delivered_first {
                    peers[1].push(&mut hub).await;
                    peers[0].push(&mut hub).await;
                } else {
                    peers[0].push(&mut hub).await;
                    peers[1].push(&mut hub).await;
                }
                settle(&mut peers, &mut hub).await;
                let other = if deleted == "kept" { "folded" } else { "kept" };
                assert_eq!(
                    same_everywhere(&mut peers, ROWS).await,
                    [format!("book {other}"), format!("note {other} on {other}")],
                    "{case}"
                );
            }
        }
    }
}

/// A book is read at one place at a time, and both books were being read: once they are one,
/// the reading under the row a replica gives up waits there, and keeps that row with it, until
/// the application settles it. Which reading waits follows the row each replica keeps, so two
/// replicas can hold back different ones; settled once, by removing either, all agree.
#[tokio::test]
async fn children_a_unique_index_allows_once_per_parent_wait_until_settled() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    // The declaring replica keeps the row of the larger id, which the other gives up.
    let (a, b) = (
        peers[0].gid("books", 1).await,
        peers[0].gid("books", 2).await,
    );
    let (keep, fold) = if a < b { (2, 1) } else { (1, 2) };
    peers[0]
        .run(&format!(
            "INSERT INTO readings (book_id, page) VALUES ({keep}, 10), ({fold}, 20)"
        ))
        .await;
    settle(&mut peers, &mut hub).await;
    let waiting = |held: &[fongo_sync_sqlite::Held]| -> Vec<String> {
        let mut out: Vec<String> = held.iter().map(|h| h.collection.clone()).collect();
        out.sort();
        out
    };
    let declared = peers[0].declare("books", keep, fold).await.unwrap();
    assert_eq!(declared.removed, None);
    assert_eq!(waiting(&declared.held), ["books", "readings"]);
    let reading = |page: i64| format!("SELECT '[' || id || ']' FROM readings WHERE page = {page}");
    let at_20 = peers[0].lines(&reading(20)).await;
    assert!(
        declared
            .held
            .iter()
            .any(|h| h.collection == "readings" && h.key.as_deref() == Some(at_20[0].as_str())),
        "{:?}",
        declared.held
    );
    let shown = "SELECT 'at ' || page || ' of ' || book_id FROM readings ORDER BY page";
    assert_eq!(
        peers[0].lines(shown).await,
        [format!("at 10 of {keep}"), format!("at 20 of {fold}")]
    );
    settle(&mut peers, &mut hub).await;
    let applied = peers[1].apply(&[]).await;
    assert_eq!(waiting(&applied.held), ["books", "readings"]);
    let at_10 = peers[1].lines(&reading(10)).await;
    assert!(
        applied
            .held
            .iter()
            .any(|h| h.collection == "readings" && h.key.as_deref() == Some(at_10[0].as_str())),
        "{:?}",
        applied.held
    );
    peers[0].run("DELETE FROM readings WHERE page = 10").await;
    let applied = peers[0].apply(&[]).await;
    assert!(applied.held.is_empty(), "{:?}", applied.held);
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "book Middlemarch",
            "note folded on Middlemarch",
            "note kept on Middlemarch",
            "reading at 20 of Middlemarch",
        ]
    );
    for peer in peers.iter_mut() {
        let applied = peer.apply(&[]).await;
        assert!(applied.held.is_empty(), "{:?}", applied.held);
    }
}

/// Tags keyed by their book become one where both books had the same one.
#[tokio::test]
async fn children_keyed_by_their_parent_become_one() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    peers[0]
        .run("INSERT INTO tags VALUES (1, 'novel'), (2, 'novel'), (2, 'english')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0].declare("books", 1, 2).await.unwrap();
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "book Middlemarch",
            "note folded on Middlemarch",
            "note kept on Middlemarch",
            "tag english on Middlemarch",
            "tag novel on Middlemarch",
        ]
    );
}

/// Each field shows the latest write of either book, whichever is kept: a set written together
/// whole from the book that wrote it last, and the greater of two `Max` values. The application
/// then writes what its user chose, as edits, which every replica shows but for a lower `Max`.
#[tokio::test]
async fn values_are_the_latest_writes_of_either_until_the_application_writes_its_choice() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    peers[0]
        .run(
            "INSERT INTO books (id, title, pages, status, finished)
             VALUES (1, 'Middlemarch', 200, 'done', 1871)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run(
            "INSERT INTO books (id, title, pages, status, finished)
             VALUES (2, 'Middlemarch, a study', 880, 'reading', NULL)",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0].declare("books", 1, 2).await.unwrap();
    settle(&mut peers, &mut hub).await;
    let book = "SELECT title || ' ' || pages || ' ' || COALESCE(status, '-') || ' '
                       || COALESCE(finished, '-') FROM books";
    assert_eq!(
        same_everywhere(&mut peers, book).await,
        ["Middlemarch, a study 880 reading -"]
    );
    peers[0]
        .run(
            "UPDATE books SET title = 'Middlemarch', pages = 200, status = 'done', finished = 1871",
        )
        .await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, book).await,
        ["Middlemarch 880 done 1871"]
    );
}

/// Edits to both books not yet collected are collected first, sent, and shown.
#[tokio::test]
async fn edits_not_yet_collected_are_collected_first() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET pages = 880 WHERE id = 2; UPDATE books SET isbn = 'x' WHERE id = 1")
        .await;
    peers[0]
        .run("INSERT INTO notes (book_id, body) VALUES (2, 'unsent')")
        .await;
    let declared = peers[0].declare("books", 1, 2).await.unwrap();
    assert_eq!(declared.removed.as_deref(), Some("[2]"));
    let sent = peers[0].push(&mut hub).await;
    assert!(sent.iter().any(|c| c.field == "pages"), "{sent:?}");
    assert!(sent.iter().any(|c| c.field == "isbn"), "{sent:?}");
    assert!(sent.iter().any(|c| c.field == ALIAS), "{sent:?}");
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, "SELECT isbn || ' ' || pages FROM books").await,
        ["x 880"]
    );
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        [
            "book Middlemarch",
            "note folded on Middlemarch",
            "note kept on Middlemarch",
            "note unsent on Middlemarch",
        ]
    );
}

/// The declaration writes one alias and nothing else: no field, no delete.
#[tokio::test]
async fn a_declaration_sends_one_alias_and_nothing_else() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    peers[0].declare("books", 1, 2).await.unwrap();
    let outbox = peers[0]
        .replica
        .clone()
        .outbox(&mut peers[0].conn, u32::MAX)
        .await
        .unwrap();
    assert_eq!(outbox.changes.len(), 1, "{:?}", outbox.changes);
    let alias = &outbox.changes[0];
    let (a, b) = (
        peers[0].gid("books", 1).await,
        peers[1].gid("books", 1).await,
    );
    assert_eq!(a, b);
    let node = peers[0]
        .replica
        .clone()
        .inspect(&mut peers[0].conn)
        .await
        .unwrap()
        .node;
    assert_eq!(alias.field, ALIAS);
    assert_eq!(alias.collection, "books");
    assert_eq!(Some(alias.clock.node), node);
    let Value::Ref(to) = alias.value else {
        panic!("{alias:?}");
    };
    assert!(to < alias.gid);
}

/// Declared again, or of one row twice, it succeeds and records nothing.
#[tokio::test]
async fn two_rows_already_one_record_nothing() {
    let mut hub = Vec::new();
    let mut peers = make(1, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    let declared = peers[0].declare("books", 1, 1).await.unwrap();
    assert_eq!((declared.kept.as_str(), declared.removed), ("[1]", None));
    peers[0].declare("books", 1, 2).await.unwrap();
    peers[0].push(&mut hub).await;
    let before = hub.len();
    let declared = peers[0].declare("books", 1, 1).await.unwrap();
    assert_eq!(declared.removed, None);
    assert!(declared.touched.is_empty(), "{:?}", declared.touched);
    peers[0].push(&mut hub).await;
    assert_eq!(hub.len(), before);
}

/// Called within the application's transaction, which then fails, it leaves nothing: no alias
/// to send, both rows where they were.
#[tokio::test]
async fn a_declaration_in_a_transaction_rolled_back_leaves_nothing() {
    let mut hub = Vec::new();
    let mut peers = make(1, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    let peer = &mut peers[0];
    peer.run("BEGIN IMMEDIATE").await;
    peer.run("UPDATE books SET title = 'lost' WHERE id = 2")
        .await;
    peer.replica
        .declare_same(&mut peer.conn, "books", "[1]", "[2]")
        .await
        .unwrap();
    assert_eq!(peer.int("SELECT count(*) FROM books").await, 1);
    peer.run("ROLLBACK").await;
    assert_eq!(peer.int("SELECT count(*) FROM books").await, 2);
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    assert!(outbox.changes.is_empty(), "{:?}", outbox.changes);
    let inspection = peer.replica.inspect(&mut peer.conn).await.unwrap();
    assert!(inspection.aliases.is_empty());
    peer.settled().await;
}

/// A collect in steps left half done is finished first.
#[tokio::test]
async fn a_collect_in_steps_left_half_done_is_finished_first() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    for body in ["one", "two", "three"] {
        peers[0]
            .run(&format!(
                "INSERT INTO notes (book_id, body) VALUES (2, '{body}')"
            ))
            .await;
        later();
    }
    let peer = &mut peers[0];
    let replica = peer.replica.clone();
    peer.writes
        .before(&mut peer.conn, &replica, &peer.taken)
        .await;
    let step = replica
        .collect_step(&mut peer.conn, 1)
        .await
        .counted()
        .unwrap();
    assert!(step.more);
    peer.writes.touched(&step.touched);
    peer.writes.after_step(&mut peer.conn, &replica).await;
    peer.declare("books", 1, 2).await.unwrap();
    let inspection = replica.inspect(&mut peer.conn).await.unwrap();
    assert!(inspection.uncollected.is_empty());
    settle(&mut peers, &mut hub).await;
    let rows = same_everywhere(&mut peers, ROWS).await;
    assert_eq!(rows.len(), 6, "{rows:?}");
}

/// A first install in steps that has not adopted every row it found adopts them first.
#[tokio::test]
async fn an_install_in_steps_left_half_done_adopts_the_rest_first() {
    let mut peer = Peer::bare(SCHEMA, registry()).await;
    peer.run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch'), (2, 'Middlemarch')")
        .await;
    peer.run("INSERT INTO notes (book_id, body) VALUES (1, 'kept'), (2, 'folded')")
        .await;
    let waiting = peer
        .writes
        .installing(&mut peer.conn, &peer.replica, &peer.taken)
        .await;
    let replica = peer.replica.clone();
    let step = replica.install_step(&mut peer.conn, 1).await.unwrap();
    assert!(step.more);
    peer.writes.touched(&step.touched);
    peer.writes
        .installed_step(&mut peer.conn, &peer.replica, waiting)
        .await;
    let declared = peer.declare("books", 1, 2).await.unwrap();
    assert_eq!(declared.removed.as_deref(), Some("[2]"));
    let mut hub = Vec::new();
    peer.push(&mut hub).await;
    peer.settled().await;
    assert_eq!(
        peer.lines(ROWS).await,
        [
            "book Middlemarch",
            "note folded on Middlemarch",
            "note kept on Middlemarch"
        ]
    );
}

/// The row given up waits on the shelf when a third record, whose id is smaller than both,
/// joins them by an isbn: no row here stands for the record's new id, and the row kept is still
/// the one the declaration kept.
#[tokio::test]
async fn the_row_declared_kept_stays_kept_when_a_record_of_a_smaller_id_joins() {
    for _ in 0..8 {
        let mut hub = Vec::new();
        let mut peers = make(3, SCHEMA, registry).await;
        two_books(&mut peers, &mut hub).await;
        peers[0].run("INSERT INTO shelf VALUES (1)").await;
        let declared = peers[0].declare("books", 2, 1).await.unwrap();
        assert_eq!(declared.removed, None);
        peers[0].push(&mut hub).await;
        let floor = peers[0]
            .gid("books", 1)
            .await
            .min(peers[0].gid("books", 2).await);
        for id in 10..40 {
            peers[2]
                .run(&format!(
                    "INSERT INTO books (id, title) VALUES ({id}, 'Z{id}')"
                ))
                .await;
        }
        peers[2].push(&mut hub).await;
        let mut smaller = None;
        for id in 10..40 {
            if peers[2].gid("books", id).await < floor {
                smaller = Some(id);
                break;
            }
        }
        let Some(z) = smaller else { continue };
        peers[2]
            .run(&format!("DELETE FROM books WHERE id >= 10 AND id <> {z}"))
            .await;
        peers[2]
            .run(&format!("UPDATE books SET isbn = 'q' WHERE id = {z}"))
            .await;
        peers[1].pull(&hub).await;
        let one = book_of(&mut peers[1], "kept").await;
        peers[1]
            .run(&format!("UPDATE books SET isbn = 'q' WHERE id = {one}"))
            .await;
        peers[1].push(&mut hub).await;
        peers[2].push(&mut hub).await;
        peers[0].pull(&hub).await;
        peers[0].run("DELETE FROM shelf").await;
        settle(&mut peers, &mut hub).await;
        same_everywhere(&mut peers, ROWS).await;
        assert_eq!(all_name_the_only_book(&mut peers[0]).await, 2);
        return;
    }
    panic!("no id smaller than both was drawn");
}

/// Two series written with one code and not yet collected are one record by the identity: the
/// collect the declaration makes first finds them so and removes one row, and the declaration
/// succeeds as for any two rows already one, naming the row kept and the row removed.
#[tokio::test]
async fn rows_the_first_collect_makes_one_are_already_one() {
    for (keep, fold) in [(1, 2), (2, 1)] {
        let mut peer = Peer::new(SCHEMA, registry()).await;
        peer.run("INSERT INTO series (id, code) VALUES (1, 'c'), (2, 'c')")
            .await;
        let declared = peer.declare("series", keep, fold).await.unwrap();
        let left = peer.int("SELECT id FROM series").await;
        assert_eq!(peer.int("SELECT count(*) FROM series").await, 1);
        assert_eq!(declared.kept, key(left));
        let gone = if left == keep { fold } else { keep };
        assert_eq!(declared.removed, Some(key(gone)));
        let outbox = peer
            .replica
            .clone()
            .outbox(&mut peer.conn, u32::MAX)
            .await
            .unwrap();
        assert_eq!(
            outbox.changes.iter().filter(|c| c.field == ALIAS).count(),
            1,
            "only the collect's own alias: {:?}",
            outbox.changes
        );
    }
}

// Refusals.

#[tokio::test]
async fn rows_of_a_collection_keyed_by_its_fields_are_refused() {
    let mut peer = Peer::new(SCHEMA, registry()).await;
    peer.run("INSERT INTO settings VALUES ('a', '1'), ('b', '2')")
        .await;
    let refused = peer
        .replica
        .declare_same(&mut peer.conn, "settings", "[\"a\"]", "[\"b\"]")
        .await;
    assert!(
        matches!(&refused, Err(Error::Refused(Refusal::Natural { collection })) if collection == "settings"),
        "{refused:?}"
    );
    let unknown = peer
        .replica
        .declare_same(&mut peer.conn, "shelves", "[1]", "[2]")
        .await;
    assert!(matches!(unknown, Err(Error::Registry(_))), "{unknown:?}");
}

#[tokio::test]
async fn a_missing_row_is_refused_and_nothing_is_collected() {
    let mut peer = Peer::new(SCHEMA, registry()).await;
    peer.run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch')")
        .await;
    for (keep, fold) in [("[1]", "[9]"), ("[9]", "[1]"), ("[1]", "1"), ("x", "[1]")] {
        let refused = peer
            .replica
            .declare_same(&mut peer.conn, "books", keep, fold)
            .await;
        let missing = if keep == "[1]" { fold } else { keep };
        assert!(
            matches!(&refused, Err(Error::Refused(Refusal::Missing { key })) if key == missing),
            "{refused:?}"
        );
    }
    let inspection = peer.replica.inspect(&mut peer.conn).await.unwrap();
    assert_eq!(inspection.uncollected, [("books".into(), "[1]".into())]);
}

/// A book another replica deleted waits here while this replica's shelf holds it.
#[tokio::test]
async fn a_held_row_is_refused() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    let x = book_of(&mut peers[1], "folded").await;
    let y = book_of(&mut peers[1], "kept").await;
    peers[1]
        .run(&format!("INSERT INTO shelf VALUES ({x})"))
        .await;
    peers[0].run("DELETE FROM books WHERE id = 2").await;
    peers[0].push(&mut hub).await;
    let applied = peers[1].pull(&hub).await;
    assert_eq!(applied.waiting, 1);
    for (keep, fold) in [(y, x), (x, y)] {
        let refused = peers[1].declare("books", keep, fold).await;
        assert!(
            matches!(&refused, Err(Error::Refused(Refusal::Held { key })) if *key == self::key(x)),
            "{refused:?}"
        );
    }
}

/// Two books with different isbns are two books; an isbn on one alone joins them.
#[tokio::test]
async fn rows_that_differ_on_an_identity_are_refused() {
    let mut hub = Vec::new();
    let mut peers = make(1, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE books SET isbn = 'a' WHERE id = 1; UPDATE books SET isbn = 'b' WHERE id = 2")
        .await;
    let refused = peers[0].declare("books", 1, 2).await;
    assert!(
        matches!(&refused, Err(Error::Refused(Refusal::Identity { fields })) if fields == &["isbn"]),
        "{refused:?}"
    );
    let outbox = peers[0]
        .replica
        .clone()
        .outbox(&mut peers[0].conn, u32::MAX)
        .await
        .unwrap();
    assert!(outbox.changes.is_empty(), "{:?}", outbox.changes);
    peers[0]
        .run("UPDATE books SET isbn = NULL WHERE id = 2")
        .await;
    peers[0].declare("books", 1, 2).await.unwrap();
    assert_eq!(peers[0].lines("SELECT isbn FROM books").await, ["a"]);
}

// What follows the row kept, and what is reported, on the replica that declares and on those
// that hear of it, and the same for records found to be one by an identity.

/// Positions, kept on each device alone, follow the book kept: here when the folded book's row
/// goes, and elsewhere when that replica gives up its other row. Each reports the row it removed
/// and the row it kept, under one id, and every row it rewrote because it named the one removed.
#[tokio::test]
async fn rows_outside_the_registry_follow_the_row_kept_on_every_replica() {
    let mut hub = Vec::new();
    let mut peers = make(2, SCHEMA, registry).await;
    two_books(&mut peers, &mut hub).await;
    peers[0]
        .run("INSERT INTO loans (book_id, borrower) VALUES (2, 'Dorothea')")
        .await;
    settle(&mut peers, &mut hub).await;
    for peer in peers.iter_mut() {
        peer.run("INSERT INTO positions SELECT id, id * 10 FROM books")
            .await;
    }
    let declared = peers[0].declare("books", 1, 2).await.unwrap();
    let kept = listed(&declared.touched, "books", 1).expect("the row kept is listed");
    let removed = listed(&declared.touched, "books", 2).expect("the row removed is listed");
    assert!(!kept.deleted && removed.deleted);
    assert_eq!(kept.gid, removed.gid);
    let folded_note = book_of(&mut peers[0], "folded").await;
    assert_eq!(folded_note, 1);
    for (collection, sql) in [
        ("notes", "SELECT id FROM notes WHERE body = 'folded'"),
        ("loans", "SELECT id FROM loans"),
    ] {
        let id = peers[0].int(sql).await;
        assert!(
            listed(&declared.touched, collection, id).is_some(),
            "{collection} {id}: {:?}",
            declared.touched
        );
    }
    assert_eq!(
        peers[0]
            .lines("SELECT book_id || ' ' || page FROM positions ORDER BY page")
            .await,
        ["1 10", "1 20"]
    );

    peers[0].push(&mut hub).await;
    let (x, y) = (
        book_of(&mut peers[1], "folded").await,
        book_of(&mut peers[1], "kept").await,
    );
    let applied = peers[1].pull(&hub).await;
    let kept = all_name_the_only_book(&mut peers[1]).await;
    let gone = if kept == x { y } else { x };
    let k = listed(&applied.touched, "books", kept).expect("the row kept is listed");
    let r = listed(&applied.touched, "books", gone).expect("the row removed is listed");
    assert!(!k.deleted && r.deleted);
    assert_eq!(k.gid, r.gid);
    let moved = format!(
        "SELECT id FROM notes WHERE book_id = {kept} AND body = '{}'",
        if gone == x { "folded" } else { "kept" }
    );
    let note = peers[1].int(&moved).await;
    assert!(
        listed(&applied.touched, "notes", note).is_some(),
        "{:?}",
        applied.touched
    );
    if gone == x {
        let loan = peers[1].int("SELECT id FROM loans").await;
        assert!(
            listed(&applied.touched, "loans", loan).is_some(),
            "{:?}",
            applied.touched
        );
    }
    assert_eq!(
        peers[1]
            .lines("SELECT count(*) || ' ' || count(DISTINCT book_id) FROM positions")
            .await,
        ["2 1"]
    );
}

/// The same on a replica that finds two records to be one by an identity, which has always moved
/// such rows: what it reports names the row kept beside the row removed, though nothing in the
/// row kept changed.
#[tokio::test]
async fn a_merge_by_identity_reports_the_row_kept_beside_the_row_removed() {
    let mut hub = Vec::new();
    let mut peers = make(3, SCHEMA, registry).await;
    peers[0]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'x')")
        .await;
    peers[0].push(&mut hub).await;
    peers[1]
        .run("INSERT INTO books (title, isbn) VALUES ('Middlemarch', 'y')")
        .await;
    peers[1].push(&mut hub).await;
    peers[2].pull(&hub).await;
    peers[2]
        .run("INSERT INTO positions SELECT id, id * 10 FROM books")
        .await;
    later();
    // The book of the larger id takes the other's isbn, so the row kept, the other's, is left
    // as it was.
    let (x, y) = (
        peers[0].gid("books", 1).await,
        peers[1].gid("books", 1).await,
    );
    let (larger, isbn) = if x < y { (1, 'x') } else { (0, 'y') };
    peers[larger]
        .run(&format!("UPDATE books SET isbn = '{isbn}'"))
        .await;
    peers[larger].push(&mut hub).await;
    let applied = peers[2].pull(&hub).await;
    let kept = all_name_the_only_book(&mut peers[2]).await;
    let ids: Vec<&Touched> = applied
        .touched
        .iter()
        .filter(|t| t.collection == "books")
        .collect();
    let k = listed(&applied.touched, "books", kept).unwrap_or_else(|| panic!("{ids:?}"));
    let r = ids
        .iter()
        .find(|t| t.deleted)
        .unwrap_or_else(|| panic!("{ids:?}"));
    assert!(!k.deleted);
    assert_eq!(k.gid, r.gid);
    assert_eq!(
        peers[2]
            .lines("SELECT count(*) || ' ' || count(DISTINCT book_id) FROM positions")
            .await,
        ["2 1"]
    );
    settle(&mut peers, &mut hub).await;
    same_everywhere(&mut peers, ROWS).await;
}

// Cost.

/// Counts SQLite's virtual machine work on a connection, in units of 64 instructions.
async fn count_work(
    conn: &mut sqlx::SqliteConnection,
) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
    let work = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counter = work.clone();
    let mut handle = support::lock(conn).await;
    handle.set_progress_handler(64, move || {
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        true
    });
    work
}

/// Statements started and SQLite's work, in units of 64 virtual machine instructions, of a
/// declaration on the replica that makes it and on one that applies it, and of the same merge
/// found by an identity: the record given up holds `n` notes, `n` loans and `n` positions.
async fn merge_costs(n: u32, declared: bool) -> [(u64, u64); 2] {
    // No index enforces the isbn here, so one replica can find two of its rows to be one.
    let schema: Vec<String> = SCHEMA
        .iter()
        .map(|sql| sql.replace("isbn TEXT UNIQUE", "isbn TEXT"))
        .chain([
            "CREATE INDEX notes_book ON notes (book_id)".to_string(),
            "CREATE INDEX loans_book ON loans (book_id)".to_string(),
            "CREATE INDEX positions_book ON positions (book_id)".to_string(),
        ])
        .collect();
    let schema: Vec<&str> = schema.iter().map(String::as_str).collect();
    let mut hub = Vec::new();
    let mut peers = make(2, &schema, registry).await;
    for peer in peers.iter_mut() {
        peer.checking = false;
    }
    peers[0]
        .run("INSERT INTO books (id, title) VALUES (1, 'Middlemarch'), (2, 'Middlemarch')")
        .await;
    settle(&mut peers, &mut hub).await;
    // The children go under the book of the larger id, which either way is the one given up.
    let (a, b) = (
        peers[0].gid("books", 1).await,
        peers[0].gid("books", 2).await,
    );
    let (keep, fold) = if a < b { (1, 2) } else { (2, 1) };
    peers[0]
        .run(&format!(
            "UPDATE books SET isbn = 'x' WHERE id = {keep};
             WITH RECURSIVE k(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM k WHERE x < {n})
             INSERT INTO notes (book_id, body) SELECT {fold}, 'note ' || x FROM k;
             WITH RECURSIVE k(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM k WHERE x < {n})
             INSERT INTO loans (book_id, borrower) SELECT {fold}, 'reader ' || x FROM k"
        ))
        .await;
    settle(&mut peers, &mut hub).await;
    for peer in peers.iter_mut() {
        peer.run(&format!(
            "WITH RECURSIVE k(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM k WHERE x < {n})
             INSERT INTO positions SELECT b.id, k.x FROM k, books b WHERE b.title = 'Middlemarch'
                AND b.isbn IS NULL"
        ))
        .await;
    }
    let replica = peers[0].replica.clone();
    if !declared {
        peers[0]
            .run(&format!("UPDATE books SET isbn = 'x' WHERE id = {fold}"))
            .await;
    }
    let statements = support::statements::Statements::watch(&mut peers[0].conn).await;
    let work = count_work(&mut peers[0].conn).await;
    if declared {
        replica
            .declare_same(&mut peers[0].conn, "books", &key(keep), &key(fold))
            .await
            .unwrap();
    } else {
        replica.collect(&mut peers[0].conn).await.unwrap();
    }
    let here = (
        statements.count(),
        work.load(std::sync::atomic::Ordering::Relaxed),
    );
    assert_eq!(all_name_the_only_book(&mut peers[0]).await, keep);
    let sent = peers[0].push(&mut hub).await;
    let statements = support::statements::Statements::watch(&mut peers[1].conn).await;
    let work = count_work(&mut peers[1].conn).await;
    replica.apply(&mut peers[1].conn, &sent).await.unwrap();
    let there = (
        statements.count(),
        work.load(std::sync::atomic::Ordering::Relaxed),
    );
    all_name_the_only_book(&mut peers[1]).await;
    assert_eq!(
        peers[1].int("SELECT count(*) FROM positions").await,
        i64::from(n)
    );
    [here, there]
}

/// Fails unless a declaration costs what the same merge found by an identity costs, and the
/// larger of `sizes`, five times the smaller, about five times as much.
async fn costs_compare(sizes: [u32; 2]) {
    let mut costs = Vec::new();
    for n in sizes {
        let declared = merge_costs(n, true).await;
        let found = merge_costs(n, false).await;
        for (i, side) in ["declaring", "applying"].iter().enumerate() {
            eprintln!(
                "{n} children, {side}: declared {} statements, work {}; by identity {} statements, work {}",
                declared[i].0, declared[i].1, found[i].0, found[i].1
            );
            assert!(declared[i].0 <= found[i].0 * 11 / 10 + 50, "{side} {n}");
            assert!(declared[i].1 <= found[i].1 * 3 / 2 + 50, "{side} {n}");
        }
        costs.push(declared);
    }
    for i in 0..2 {
        assert!(
            costs[1][i].0 <= costs[0][i].0 * 5 * 11 / 10 + 50,
            "{costs:?}"
        );
        assert!(costs[1][i].1 <= costs[0][i].1 * 5 * 3 / 2 + 50, "{costs:?}");
    }
}

#[tokio::test]
async fn a_declaration_costs_what_a_merge_by_identity_costs() {
    costs_compare([200, 1_000]).await;
}

#[tokio::test]
#[ignore = "minutes long: cargo test --test declared -- --ignored"]
async fn a_declaration_over_thousands_of_children_costs_what_a_merge_by_identity_costs() {
    costs_compare([1_000, 5_000]).await;
}
