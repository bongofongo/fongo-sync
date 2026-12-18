//! A registry upgrade draws fields into one set that changes together, on a device
//! that has not seen a value another device holds for one of them: the value must not vanish.
//! The cases that still lose something are pinned as they behave.

mod support;

use fongo_sync_sqlite::core::{Change, Hlc, Value};
use fongo_sync_sqlite::{Collection, Registry};
use support::Counted;
use support::peer::{Peer, later, make, same_everywhere, settle};

const SCHEMA: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year TEXT, pages TEXT)"];

/// `isbn` declared at 2, drawn into one set with `year` and `pages` at 3.
fn version(n: u8) -> Registry {
    let mut books = Collection::minted("books", "books", "id")
        .field("title")
        .field("year")
        .field("pages");
    if n >= 2 {
        books = books.field("isbn");
    }
    if n >= 3 {
        books = books.together(&["isbn", "year", "pages"]);
    }
    Registry::new(vec![books]).unwrap()
}

const ROWS: &str = "SELECT title || ' ' || COALESCE(isbn, '-') || ' ' || COALESCE(year, '-')
    || ' ' || COALESCE(pages, '-') FROM books ORDER BY 1";

async fn upgrade(p: &mut Peer, n: u8, stepped: bool) {
    if stepped {
        p.upgrade_in_steps(version(n), 1).await;
    } else {
        p.upgrade(version(n)).await;
    }
}

/// `n` devices under version 1 holding Middlemarch, 1871, 800 pages.
async fn library(n: usize) -> (Vec<Peer>, Vec<Change>) {
    let mut peers = make(n, SCHEMA, || version(1)).await;
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO books (title, year, pages) VALUES ('Middlemarch', '1871', '800')")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    (peers, hub)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    /// In the column before `isbn` is declared: recorded as the oldest write.
    Found,
    /// Written once `isbn` is declared: a genuine, dated edit.
    Dated,
}

/// Upgrades `p` to version 2 with `isbn` in the way `how` says, unsent. Returns its clock.
async fn hold(p: &mut Peer, how: Held, isbn: &str) -> Hlc {
    let write = format!("UPDATE books SET isbn = '{isbn}'");
    if how == Held::Found {
        p.run(&write).await;
        p.upgrade(version(2)).await;
    } else {
        p.upgrade(version(2)).await;
        later();
        p.run(&write).await;
        p.replica.collect(&mut p.conn).await.unwrap();
    }
    let clock = register(p, "isbn").await.unwrap().1;
    assert_eq!(clock.wall_ms == 0, how == Held::Found);
    clock
}

async fn collect(p: &mut Peer) {
    p.replica.collect(&mut p.conn).await.unwrap();
}

async fn register(p: &mut Peer, field: &str) -> Option<(Value, Hlc)> {
    let held = p.replica.inspect(&mut p.conn).await.unwrap();
    held.registers
        .into_iter()
        .find(|(_, _, f, _, _)| f == field)
        .map(|(_, _, _, v, k)| (v, k))
}

/// B edits year and pages, in one write or two, then draws the set without having seen A's isbn.
async fn draw_unseen(b: &mut Peer, apart: bool, stepped: bool, after: Hlc) {
    b.upgrade(version(2)).await;
    later();
    if apart {
        b.run("UPDATE books SET year = '1872'").await;
        b.replica.collect(&mut b.conn).await.unwrap();
        later();
        b.run("UPDATE books SET pages = '900'").await;
    } else {
        b.run("UPDATE books SET year = '1872', pages = '900'").await;
    }
    b.replica.collect(&mut b.conn).await.unwrap();
    let year = register(b, "year").await.unwrap().1;
    let pages = register(b, "pages").await.unwrap().1;
    assert_eq!(year != pages, apart, "the edits' clocks");
    assert!(
        after < year && after < pages,
        "A's value is the older write"
    );
    assert_eq!(register(b, "isbn").await, None, "B has not seen the value");
    upgrade(b, 3, stepped).await;
    let drawn = register(b, "isbn").await;
    assert!(
        drawn.is_none_or(|(v, _)| v == Value::Null),
        "B holds no isbn"
    );
}

/// The loss reported: A holds an isbn nobody has seen, B completes the set without it.
#[tokio::test]
async fn a_value_a_completing_device_has_not_seen_survives() {
    let mut lost = Vec::new();
    for how in [Held::Found, Held::Dated] {
        for apart in [true, false] {
            for a_first in [true, false] {
                for stepped in [false, true] {
                    let (mut peers, mut hub) = library(3).await;
                    let at = hold(&mut peers[0], how, "isbn-a").await;
                    if a_first {
                        upgrade(&mut peers[0], 3, stepped).await;
                    }
                    draw_unseen(&mut peers[1], apart, stepped, at).await;
                    peers[1].push(&mut hub).await;
                    settle(&mut peers, &mut hub).await;
                    for p in peers.iter_mut() {
                        upgrade(p, 3, stepped).await;
                    }
                    settle(&mut peers, &mut hub).await;
                    let rows = same_everywhere(&mut peers, ROWS).await;
                    if rows != ["Middlemarch isbn-a 1872 900"] {
                        lost.push(format!(
                            "{how:?} apart {apart} a_first {a_first} stepped {stepped}: {rows:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(lost.is_empty(), "{} of 16\n{}", lost.len(), lost.join("\n"));
}

/// The device holding the value goes on showing it through the sync that brings the completion,
/// and where no other device upgrades later, both end showing it. B's edits made in one write
/// leave its set whole at one clock, which an upgrade recorded nothing for: the value was then
/// hidden rather than beaten.
#[tokio::test]
async fn the_device_holding_the_value_never_shows_it_gone() {
    let mut wrong = Vec::new();
    for apart in [true, false] {
        let (mut peers, mut hub) = library(2).await;
        let at = hold(&mut peers[0], Held::Found, "isbn-a").await;
        upgrade(&mut peers[0], 3, false).await;
        draw_unseen(&mut peers[1], apart, false, at).await;
        peers[1].push(&mut hub).await;
        peers[0].sync(&mut hub).await;
        let first = peers[0].lines(ROWS).await;
        settle(&mut peers, &mut hub).await;
        let end = same_everywhere(&mut peers, ROWS).await;
        for (when, rows) in [("at once", first), ("at the end", end)] {
            if rows != ["Middlemarch isbn-a 1872 900"] {
                wrong.push(format!("apart {apart} {when}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Every order of delivery, each change alone and some twice, ends alike: what A and B send
/// reaches a third device that upgraded having seen neither.
#[tokio::test]
async fn any_order_of_delivery_shows_the_value() {
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % n as u64) as usize
    };
    for case in 0..60 {
        let (mut peers, mut hub) = library(3).await;
        let from = hub.len();
        let how = [Held::Found, Held::Dated][case % 2];
        let at = hold(&mut peers[0], how, "isbn-a").await;
        if case % 3 == 0 {
            upgrade(&mut peers[0], 3, false).await;
        }
        draw_unseen(&mut peers[1], case % 4 < 2, false, at).await;
        upgrade(&mut peers[2], 3, false).await;
        for p in peers.iter_mut() {
            p.push(&mut hub).await;
        }
        let sent = hub[from..].to_vec();
        for p in peers.iter_mut() {
            let mut left: Vec<usize> = (0..sent.len()).chain(0..sent.len() / 2).collect();
            while !left.is_empty() {
                let i = left.swap_remove(next(left.len()));
                p.apply(&sent[i..=i]).await;
            }
        }
        for p in peers.iter_mut() {
            upgrade(p, 3, false).await;
        }
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            ["Middlemarch isbn-a 1872 900"],
            "case {case}"
        );
    }
}

/// Still lost: a person's edit of the set on the device that drew it is a write of the whole set,
/// and beats a value older than it, as of any two concurrent writes to a set the later wins.
#[tokio::test]
async fn an_edit_of_the_drawn_set_before_the_value_arrives_still_loses_it() {
    for how in [Held::Found, Held::Dated] {
        let (mut peers, mut hub) = library(2).await;
        let at = hold(&mut peers[0], how, "isbn-a").await;
        draw_unseen(&mut peers[1], true, false, at).await;
        later();
        peers[1].run("UPDATE books SET pages = '901'").await;
        peers[1].push(&mut hub).await;
        upgrade(&mut peers[0], 3, false).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            ["Middlemarch - 1872 901"],
            "{how:?}"
        );
    }
}

/// A person's clearing of the field under the drawn set stands over an older value.
#[tokio::test]
async fn a_clear_under_the_drawn_set_is_not_undone() {
    let (mut peers, mut hub) = library(3).await;
    for p in peers.iter_mut() {
        upgrade(p, 2, false).await;
    }
    peers[1].run("UPDATE books SET isbn = 'isbn-b'").await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].run("UPDATE books SET isbn = 'isbn-a'").await;
    collect(&mut peers[0]).await;
    later();
    upgrade(&mut peers[1], 3, false).await;
    peers[1].run("UPDATE books SET isbn = NULL").await;
    peers[1].push(&mut hub).await;
    settle(&mut peers, &mut hub).await;
    for p in peers.iter_mut() {
        upgrade(p, 3, false).await;
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        ["Middlemarch - 1871 800"]
    );
}

/// Still wrong: two devices hold a value the completing one has not seen. The one that syncs
/// first has its value recorded with the set, also where it was found in the column and the
/// other's is a person's later edit; and a person's undelivered clearing is undone alike.
#[tokio::test]
async fn of_two_unseen_values_the_one_that_arrives_first_stands() {
    for clears in [false, true] {
        for found_first in [true, false] {
            let (mut peers, mut hub) = library(3).await;
            let at = hold(&mut peers[0], Held::Found, "isbn-a").await;
            later();
            let mut last = hold(&mut peers[2], Held::Dated, "isbn-c").await;
            if clears {
                // Collected between, the two writes leave the row as it was: the ledger of what
                // the application wrote, which compares rows, sees neither.
                peers[2].checking = false;
                later();
                peers[2].run("UPDATE books SET isbn = NULL").await;
                collect(&mut peers[2]).await;
                last = register(&mut peers[2], "isbn").await.unwrap().1;
            }
            draw_unseen(&mut peers[1], true, false, at.max(last)).await;
            peers[1].push(&mut hub).await;
            for p in peers.iter_mut() {
                upgrade(p, 3, false).await;
            }
            for i in if found_first { [0, 2] } else { [2, 0] } {
                // Sent as collected, then what the pull brings.
                peers[i].sync(&mut hub).await;
                peers[i].sync(&mut hub).await;
            }
            settle(&mut peers, &mut hub).await;
            let isbn = match (found_first, clears) {
                (true, _) => "isbn-a",
                (false, false) => "isbn-c",
                (false, true) => "-",
            };
            assert_eq!(
                same_everywhere(&mut peers, ROWS).await,
                [format!("Middlemarch {isbn} 1872 900")],
                "found first {found_first} clears {clears}"
            );
        }
    }
}

/// Still lost: B had seen an older isbn when it drew the set, and recorded that one again past
/// A's undelivered edit to it.
#[tokio::test]
async fn an_undelivered_edit_to_a_value_the_completing_device_has_seen_is_still_lost() {
    let (mut peers, mut hub) = library(2).await;
    for p in peers.iter_mut() {
        upgrade(p, 2, false).await;
    }
    peers[1].run("UPDATE books SET isbn = 'old'").await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0].run("UPDATE books SET isbn = 'new'").await;
    collect(&mut peers[0]).await;
    later();
    peers[1].run("UPDATE books SET pages = '900'").await;
    upgrade(&mut peers[1], 3, false).await;
    peers[1].push(&mut hub).await;
    upgrade(&mut peers[0], 3, false).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut peers, ROWS).await,
        ["Middlemarch old 1871 900"]
    );
}

/// A completion an older build sent, with its NULL at the set's clock, stands as it did: nothing
/// tells it from a person's clearing.
#[tokio::test]
async fn an_older_builds_null_still_stands() {
    let (mut peers, mut hub) = library(3).await;
    let at = hold(&mut peers[0], Held::Found, "isbn-a").await;
    draw_unseen(&mut peers[1], true, false, at).await;
    let mut sent = Vec::new();
    peers[1].push(&mut sent).await;
    for ch in sent.iter_mut().filter(|ch| ch.field == "$unseen.isbn") {
        ch.field = "isbn".into();
        ch.value = Value::Null;
    }
    assert!(sent.iter().any(|ch| ch.field == "isbn"));
    let mut two = vec![peers.remove(0), peers.remove(1)];
    for p in two.iter_mut() {
        p.apply(&sent).await;
        upgrade(p, 3, false).await;
    }
    settle(&mut two, &mut hub).await;
    assert_eq!(
        same_everywhere(&mut two, ROWS).await,
        ["Middlemarch - 1872 900"]
    );
}

/// How much an upgrade sends for books with no isbn anywhere: one note a book on each device that
/// draws the set apart, none on a device that has the notes.
#[tokio::test]
async fn notes_are_sent_once_a_book_by_each_device_that_has_not_seen_them() {
    let mut peers = make(3, SCHEMA, || version(2)).await;
    let mut hub = Vec::new();
    for i in 0..20 {
        peers[0]
            .run(&format!(
                "INSERT INTO books (title, year, pages) VALUES ('b{i:02}', '1871', '800')"
            ))
            .await;
    }
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[0], 3, false).await;
    upgrade(&mut peers[1], 3, false).await;
    let first = peers[0].push(&mut hub).await.len();
    let apart = peers[1].push(&mut hub).await.len();
    settle(&mut peers, &mut hub).await;
    upgrade(&mut peers[2], 3, false).await;
    let later = peers[2].push(&mut hub).await.len();
    assert_eq!((first, apart, later), (20, 20, 0));
}

/// A note goes with everything else a replica sends again, at its own clock: a device that has
/// only that brings the value back when it arrives.
#[tokio::test]
async fn a_note_sent_again_works_on_a_new_device() {
    for apart in [true, false] {
        let (mut peers, mut hub) = library(2).await;
        let at = hold(&mut peers[0], Held::Found, "isbn-a").await;
        draw_unseen(&mut peers[1], apart, false, at).await;
        peers[1].push(&mut hub).await;
        let noted = register(&mut peers[1], "$unseen.isbn").await;
        assert!(noted.is_some());

        // The server lost everything.
        let b = &mut peers[1];
        b.replica.resend(&mut b.conn).await.unwrap();
        let outbox = b.replica.outbox(&mut b.conn, u32::MAX).await.unwrap();
        b.replica
            .acknowledge(&mut b.conn, outbox.through)
            .await
            .unwrap();
        let mut log = outbox.changes;
        let mut fresh = Peer::new(SCHEMA, version(3)).await;
        fresh.pull(&log).await;
        assert_eq!(register(&mut fresh, "$unseen.isbn").await, noted);
        assert_eq!(fresh.lines(ROWS).await, ["Middlemarch - 1872 900"]);

        let mut from_a = Vec::new();
        peers[0].push(&mut from_a).await;
        fresh.apply(&from_a).await;
        assert_eq!(fresh.lines(ROWS).await, ["Middlemarch isbn-a 1872 900"]);
        log.extend(from_a);
        peers[0].cursor = 0;
        peers[1].cursor = 0;
        upgrade(&mut peers[0], 3, false).await;
        peers.push(fresh);
        settle(&mut peers, &mut log).await;
        assert_eq!(
            same_everywhere(&mut peers, ROWS).await,
            ["Middlemarch isbn-a 1872 900"],
            "apart {apart}"
        );
    }
}

/// Opening again and collecting send no note twice, and an edit to another field none.
#[tokio::test]
async fn a_note_is_not_sent_again_by_opening_or_collecting() {
    let (mut peers, mut hub) = library(1).await;
    let p = &mut peers[0];
    upgrade(p, 2, false).await;
    upgrade(p, 3, false).await;
    let sent = p.push(&mut hub).await;
    assert_eq!(
        sent.iter().map(|ch| ch.field.as_str()).collect::<Vec<_>>(),
        ["$unseen.isbn"]
    );
    for stepped in [false, true] {
        upgrade(p, 3, stepped).await;
        assert!(p.push(&mut hub).await.is_empty(), "stepped {stepped}");
    }
    p.run("UPDATE books SET title = 'Romola'").await;
    let sent = p.push(&mut hub).await;
    assert_eq!(
        sent.iter().map(|ch| ch.field.as_str()).collect::<Vec<_>>(),
        ["title"]
    );
}

/// Version 3 without the set; version 3 with `isbn` retired; version 3 with `title` in the set.
fn after(how: &str) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("year")
        .field("pages");
    let with = |books: Collection, set: &[&str]| Registry::new(vec![books.together(set)]).unwrap();
    match how {
        "dropped" => version(2),
        "retired" => with(books, &["year", "pages"])
            .retire("books", "isbn")
            .unwrap(),
        "wider" => with(books.field("isbn"), &["isbn", "year", "pages", "title"]),
        _ => unreachable!(),
    }
}

/// A note outlives the registry it was made under. Where the set is dropped, the value shows on
/// its own; where the field is retired, both are kept unshown and the value is back with the set
/// once declared again; where the set is drawn wider, the field is noted of the new write.
#[tokio::test]
async fn a_note_under_a_later_registry_loses_nothing() {
    for how in ["dropped", "retired", "wider"] {
        for a_drew in [false, true] {
            for apart in [true, false] {
                let case = format!("{how} a_drew {a_drew} apart {apart}");
                let (mut peers, mut hub) = library(3).await;
                let at = hold(&mut peers[0], Held::Found, "isbn-a").await;
                if a_drew {
                    upgrade(&mut peers[0], 3, false).await;
                }
                draw_unseen(&mut peers[1], apart, false, at).await;
                peers[1].push(&mut hub).await;
                peers[1].upgrade(after(how)).await;
                peers[2].upgrade(after(how)).await;
                peers[1].sync(&mut hub).await;
                peers[2].sync(&mut hub).await;
                assert_eq!(
                    peers[2].lines(ROWS).await,
                    ["Middlemarch - 1872 900"],
                    "{case}"
                );
                settle(&mut peers, &mut hub).await;
                peers[0].upgrade(after(how)).await;
                settle(&mut peers, &mut hub).await;
                if how == "retired" {
                    for p in peers.iter_mut() {
                        upgrade(p, 3, false).await;
                    }
                    settle(&mut peers, &mut hub).await;
                }
                assert_eq!(
                    same_everywhere(&mut peers, ROWS).await,
                    ["Middlemarch isbn-a 1872 900"],
                    "{case}"
                );
            }
        }
    }
}

const COPIES: &[&str] = &[
    "CREATE TABLE shelves (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE copies (
        id INTEGER PRIMARY KEY,
        shelf_id INTEGER NOT NULL REFERENCES shelves(id) ON DELETE CASCADE,
        code TEXT UNIQUE,
        isbn TEXT,
        year TEXT,
        pages TEXT)",
];

/// Copies on shelves, two with one code the same; the set is drawn at 3.
fn copies(n: u8) -> Registry {
    let mut copies = Collection::minted("copies", "copies", "id")
        .owner("shelf_id", "shelves")
        .field("code")
        .field("isbn")
        .field("year")
        .field("pages")
        .identity(&["code"]);
    if n >= 3 {
        copies = copies.together(&["isbn", "year", "pages"]);
    }
    Registry::new(vec![
        Collection::minted("shelves", "shelves", "id").field("name"),
        copies,
    ])
    .unwrap()
}

const COPY_ROWS: &str = "SELECT code || ' ' || COALESCE(isbn, '-') || ' ' || COALESCE(year, '-')
    || ' ' || COALESCE(pages, '-') FROM copies ORDER BY 1";

async fn copy_on(p: &mut Peer, shelf: &str, isbn: &str) {
    p.run(&format!("INSERT INTO shelves (name) VALUES ('{shelf}')"))
        .await;
    p.run(&format!(
        "INSERT INTO copies (shelf_id, code, isbn) VALUES (last_insert_rowid(), 'c', {isbn})"
    ))
    .await;
}

/// Writes year and pages apart, then draws the set.
async fn draw_copies(p: &mut Peer) {
    for sql in [
        "UPDATE copies SET year = '1872'",
        "UPDATE copies SET pages = '900'",
    ] {
        later();
        p.run(sql).await;
        collect(p).await;
    }
    p.upgrade(copies(3)).await;
}

/// Of two rows found to be one, the isbn written to one before it was known survives where the
/// device that draws the set knew they were one, as the note is on both. Where it did not, the
/// rows' sets were written apart, and the later is shown whole, as of any two such writes.
#[tokio::test]
async fn a_value_on_a_merged_duplicate_survives_where_the_merge_was_known() {
    for known in [true, false] {
        let mut peers = make(3, COPIES, || copies(2)).await;
        let mut hub = Vec::new();
        let isbn = if known { "NULL" } else { "'isbn-a'" };
        copy_on(&mut peers[0], "a", isbn).await;
        if known {
            peers[0].push(&mut hub).await;
            later();
            peers[0].run("UPDATE copies SET isbn = 'isbn-a'").await;
        }
        collect(&mut peers[0]).await;
        later();
        copy_on(&mut peers[1], "b", "NULL").await;
        peers[1].sync(&mut hub).await;
        draw_copies(&mut peers[1]).await;
        peers[1].push(&mut hub).await;
        peers[0].upgrade(copies(3)).await;
        peers[2].upgrade(copies(3)).await;
        settle(&mut peers, &mut hub).await;
        let isbn = if known { "isbn-a" } else { "-" };
        assert_eq!(
            same_everywhere(&mut peers, COPY_ROWS).await,
            [format!("c {isbn} 1872 900")],
            "known {known}"
        );
    }
}

/// The owner of a copy is deleted on one device while another holds an isbn for the copy that the
/// device drawing the set has not seen. The copy goes everywhere, whatever arrives first.
#[tokio::test]
async fn a_value_for_a_row_deleted_with_its_owner_brings_nothing_back() {
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut peers = make(3, COPIES, || copies(2)).await;
        let mut hub = Vec::new();
        copy_on(&mut peers[0], "a", "NULL").await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0].run("UPDATE copies SET isbn = 'isbn-a'").await;
        collect(&mut peers[0]).await;
        draw_copies(&mut peers[1]).await;
        peers[2].run("DELETE FROM shelves").await;
        collect(&mut peers[2]).await;
        for i in order {
            peers[i].sync(&mut hub).await;
        }
        for p in peers.iter_mut() {
            p.upgrade(copies(3)).await;
        }
        settle(&mut peers, &mut hub).await;
        let rows = same_everywhere(&mut peers, COPY_ROWS).await;
        assert!(rows.is_empty(), "{order:?}: {rows:?}");
    }
}

/// Two rows known to be one on two shelves, one of which is deleted. Deleting the shelf the row
/// is shown on deletes the copy. Deleting the other leaves it, with the isbn written to the row
/// that went with its shelf.
///
/// Still lost: the isbn written by a device that did not yet know the rows were one, so only to
/// the row that then goes with its shelf, where no device holds both that row alive and the
/// note. A value is recorded with the set only from a live row, and a write older than the set's
/// latest does not move to the surviving row. Fields left apart keep it.
#[tokio::test]
async fn a_value_for_a_merged_row_whose_other_owner_is_deleted() {
    for (shelf, draws) in [("a", true), ("a", false), ("b", true), ("b", false)] {
        for knows in [true, false] {
            for order in [
                [0, 1, 2],
                [0, 2, 1],
                [1, 0, 2],
                [1, 2, 0],
                [2, 0, 1],
                [2, 1, 0],
            ] {
                let mut peers = make(3, COPIES, || copies(2)).await;
                let mut hub = Vec::new();
                copy_on(&mut peers[0], "a", "NULL").await;
                peers[0].push(&mut hub).await;
                copy_on(&mut peers[1], "b", "NULL").await;
                peers[1].sync(&mut hub).await;
                peers[1].push(&mut hub).await;
                peers[2].sync(&mut hub).await;
                if knows {
                    peers[0].sync(&mut hub).await;
                }
                later();
                peers[0].run("UPDATE copies SET isbn = 'isbn-a'").await;
                collect(&mut peers[0]).await;
                if draws {
                    draw_copies(&mut peers[1]).await;
                }
                later();
                peers[2]
                    .run(&format!("DELETE FROM shelves WHERE name = '{shelf}'"))
                    .await;
                collect(&mut peers[2]).await;
                for i in order {
                    peers[i].sync(&mut hub).await;
                }
                if draws {
                    for p in peers.iter_mut() {
                        p.upgrade(copies(3)).await;
                    }
                }
                settle(&mut peers, &mut hub).await;
                let rows = same_everywhere(&mut peers, COPY_ROWS).await;
                let isbn = match (draws, knows, order) {
                    (true, false, [0, 2, 1]) => "-",
                    _ => "isbn-a",
                };
                let rest = if draws { "1872 900" } else { "- -" };
                let expected = match shelf {
                    "a" => vec![format!("c {isbn} {rest}")],
                    _ => Vec::new(),
                };
                assert_eq!(
                    rows, expected,
                    "{shelf} draws {draws} knows {knows} {order:?}"
                );
            }
        }
    }
}

/// A first install in steps left midway, with records still waiting, then opened by a version
/// that draws the set, whole or in steps, a value for a book it has recorded arriving between:
/// every book ends with the values found and received.
#[tokio::test]
async fn a_stepped_install_left_midway_then_drawing_the_set() {
    for stepped in [false, true] {
        for done in 1..5 {
            let mut a = Peer::bare(SCHEMA, version(2)).await;
            for i in 0..5 {
                a.run(&format!(
                    "INSERT INTO books (title, year, pages) VALUES ('b{i}', 'y{i}', 'p{i}')"
                ))
                .await;
            }
            a.checking = false;
            let replica = a.replica.clone();
            let mut more = replica.install_step(&mut a.conn, 1).await.unwrap().more;
            for _ in 1..done {
                assert!(more, "{done} steps is not midway");
                more = replica
                    .collect_step(&mut a.conn, 1)
                    .await
                    .counted()
                    .unwrap()
                    .more;
            }
            assert!(more, "{done} steps is not midway");
            let mut hub = replica.outbox(&mut a.conn, u32::MAX).await.unwrap().changes;
            let mut b = Peer::new(SCHEMA, version(2)).await;
            b.checking = false;
            b.pull(&hub).await;
            b.run("UPDATE books SET isbn = 'b-' || title").await;
            collect(&mut b).await;
            let known = b.lines("SELECT title FROM books ORDER BY 1").await;

            let replica = fongo_sync_sqlite::Replica::new(version(3));
            a.replica = replica.clone();
            if stepped {
                more = replica.install_step(&mut a.conn, 1).await.unwrap().more;
                let mut first = true;
                while more {
                    if std::mem::take(&mut first) {
                        let sent = b.replica.outbox(&mut b.conn, u32::MAX).await.unwrap();
                        replica.apply(&mut a.conn, &sent.changes).await.unwrap();
                    }
                    let step = replica.collect_step(&mut a.conn, 1).await.counted();
                    more = step.unwrap().more;
                }
            } else {
                replica.install(&mut a.conn).await.unwrap();
            }
            b.upgrade(version(3)).await;
            let mut peers = [a, b];
            settle(&mut peers, &mut hub).await;
            let expected: Vec<String> = (0..5)
                .map(|i| {
                    let title = format!("b{i}");
                    let isbn = match known.contains(&title) {
                        true => format!("b-b{i}"),
                        false => "-".into(),
                    };
                    format!("b{i} {isbn} y{i} p{i}")
                })
                .collect();
            for p in peers.iter_mut() {
                assert_eq!(
                    p.lines(ROWS).await,
                    expected,
                    "stepped {stepped} after {done} steps"
                );
            }
        }
    }
}
