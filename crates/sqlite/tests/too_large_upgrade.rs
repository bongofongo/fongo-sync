//! A registry upgrade that declares a field over values already in its column, under a recorded
//! limit, holds back a value too long to send: the row waits, reported as too large, while the
//! upgrade's other found values and everything else sync, and the application's shortening the
//! value sends it. A held found value keeps its place as the oldest write.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Replica, Resume};
use sqlx::SqliteConnection;
use support::peer::{Peer, later, same_everywhere, settle};
use support::statements::Statements;

const SCHEMA: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, status TEXT, finished TEXT)"];

const MAX: u64 = 400;

fn before() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
    ])
    .unwrap()
}

/// `status` and `finished` declared, alone or as a set that changes together.
fn after(together: bool) -> Registry {
    let books = Collection::minted("books", "books", "id")
        .field("title")
        .field("status")
        .field("finished");
    let books = if together {
        books.together(&["status", "finished"])
    } else {
        books
    };
    Registry::new(vec![books]).unwrap()
}

fn no_long(hub: &[Change]) {
    assert!(
        hub.iter()
            .all(|ch| !matches!(&ch.value, Value::Text(t) if t.len() > 400)),
        "a long value was sent"
    );
}

async fn uncollected(p: &mut Peer) -> usize {
    p.replica.uncollected_rows(&mut p.conn, 10).await.unwrap()
}

const BOOKS: &str = "SELECT title || ' ' || COALESCE(status, '-') || ' ' || COALESCE(finished, '-')
    FROM books ORDER BY 1";

/// Only the long value waits: a found value of another field is sent as the oldest write, and one
/// in the long value's set waits with it, since a set is sent whole, and goes with the write that
/// shortens the value, as part of it.
#[tokio::test]
async fn an_upgrade_declaring_a_field_over_a_long_value_holds_the_row_back() {
    for together in [false, true] {
        let mut peers = vec![
            Peer::new(SCHEMA, before()).await,
            Peer::new(SCHEMA, before()).await,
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
            .run("INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[0]
            .run(&format!(
                "UPDATE books SET status = '{}', finished = '1871' WHERE title = 'Middlemarch'",
                "x".repeat(500)
            ))
            .await;
        peers[0]
            .run("UPDATE books SET status = 'read', finished = '1863' WHERE title = 'Romola'")
            .await;
        let a = &mut peers[0];
        a.replica = Replica::new(after(together));
        let installed = a.replica.install_reported(&mut a.conn).await.unwrap();
        let held: Vec<_> = installed
            .too_large
            .iter()
            .map(|t| (t.collection.as_str(), t.field.as_str()))
            .collect();
        assert_eq!(held, [("books", "status")], "together {together}");
        peers[1].upgrade(after(together)).await;
        settle(&mut peers, &mut hub).await;
        no_long(&hub);
        let waiting = if together {
            "Middlemarch - -"
        } else {
            "Middlemarch - 1871"
        };
        assert_eq!(
            peers[1].lines(BOOKS).await,
            [waiting, "Romola read 1863"],
            "together {together}"
        );
        assert_eq!(uncollected(&mut peers[0]).await, 1);
        peers[0]
            .run("UPDATE books SET status = 'read' WHERE length(status) > 400")
            .await;
        settle(&mut peers, &mut hub).await;
        no_long(&hub);
        assert_eq!(
            same_everywhere(&mut peers, BOOKS).await,
            ["Middlemarch read 1871", "Romola read 1863"],
            "together {together}"
        );
        for p in peers.iter_mut() {
            assert_eq!(
                p.replica.uncollected_rows(&mut p.conn, 10).await.unwrap(),
                0
            );
        }
    }
}

/// Under `before`, A writes `isbn` and `year`, and a title of its own when `pending`; B upgrades
/// first and writes year 1871; A upgrades, declaring both over what it found, and later shortens
/// `isbn`. Both devices then agree, and their row is returned.
async fn found_beside(isbn: String, pending: bool) -> Vec<String> {
    let schema =
        &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year TEXT)"][..];
    let v2 = || {
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .field("isbn")
                .field("year"),
        ])
        .unwrap()
    };
    let mut peers = vec![
        Peer::new(schema, before()).await,
        Peer::new(schema, before()).await,
    ];
    for p in peers.iter_mut() {
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
    }
    let mut hub: Vec<Change> = Vec::new();
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run(&format!("UPDATE books SET isbn = '{isbn}', year = '1999'"))
        .await;
    if pending {
        peers[0]
            .run("UPDATE books SET title = 'Middlemarch, A'")
            .await;
    }
    later();
    peers[1].upgrade(v2()).await;
    peers[1].run("UPDATE books SET year = '1871'").await;
    peers[1].push(&mut hub).await;
    later();
    peers[0].upgrade(v2()).await;
    peers[0].pull(&hub).await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run("UPDATE books SET isbn = 'isbn-a' WHERE length(isbn) > 400")
        .await;
    settle(&mut peers, &mut hub).await;
    same_everywhere(
        &mut peers,
        "SELECT title || ' ' || COALESCE(isbn, '-') || ' ' || COALESCE(year, '-') FROM books",
    )
    .await
}

/// A value found at an upgrade is the oldest write, so B's later year wins over A's found one,
/// whether or not A's `isbn` is too long to send.
#[tokio::test]
async fn a_found_value_held_with_a_long_one_stays_the_oldest_write() {
    for pending in [false, true] {
        let ordinary = found_beside("isbn-short".into(), pending).await;
        let held = found_beside("x".repeat(500), pending).await;
        let year = |rows: &[String]| rows[0].rsplit(' ').next().unwrap().to_string();
        assert_eq!(year(&ordinary), "1871", "pending {pending}");
        assert_eq!(year(&held), year(&ordinary), "pending {pending}");
    }
}

const SHELVES: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year TEXT, status TEXT,
        finished TEXT)",
    "CREATE TABLE shelves (name TEXT PRIMARY KEY NOT NULL, note TEXT, size TEXT)",
];

fn shelved_before() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id").field("title"),
        Collection::natural("shelves", "shelves", &["name"]).field("name"),
    ])
    .unwrap()
}

fn shelved_after() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("isbn")
            .field("year")
            .field("status")
            .field("finished")
            .together(&["status", "finished"]),
        Collection::natural("shelves", "shelves", &["name"])
            .field("name")
            .field("note")
            .field("size"),
    ])
    .unwrap()
}

const SHELVED: &str =
    "SELECT 'book ' || title || ' ' || COALESCE(isbn, '-') || ' ' || COALESCE(year, '-')
        || ' ' || COALESCE(status, '-') || ' ' || COALESCE(finished, '-') FROM books
    UNION ALL SELECT 'shelf ' || name || ' ' || COALESCE(note, '-') || ' ' || COALESCE(size, '-')
        FROM shelves
    ORDER BY 1";

/// A xorshift generator, so a case replays.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// Some of what `hub` holds past the peer's cursor, out of order and some of it more than once,
/// leaving the cursor where it was.
async fn scatter(peer: &mut Peer, hub: &[Change], rng: &mut Rng) {
    let fresh = &hub[peer.cursor..];
    if fresh.is_empty() {
        return;
    }
    let mut taken: Vec<Change> = (0..1 + rng.below(fresh.len()))
        .map(|_| fresh[rng.below(fresh.len())].clone())
        .collect();
    for i in (1..taken.len()).rev() {
        taken.swap(i, rng.below(i + 1));
    }
    peer.apply(&taken).await;
}

/// Every object in the schema and every row of every table, the kernel's included.
async fn dump(conn: &mut SqliteConnection) -> Vec<String> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let mut out: Vec<String> = support::rows(conn, "SELECT * FROM sqlite_master", &[])
        .await
        .into_iter()
        .map(|row| format!("{row:?}"))
        .collect();
    for t in tables {
        for row in support::rows(conn, &format!("SELECT * FROM \"{t}\""), &[]).await {
            out.push(format!("{t} {row:?}"));
        }
    }
    out.sort();
    out
}

#[derive(Clone, Copy, Debug)]
struct Case {
    order: [usize; 3],
    stepped: bool,
    pending: bool,
    seed: u64,
}

/// Three devices hold two books and a shelf. Under the old registry the first writes columns it
/// does not declare: an isbn, a year, a status and a finishing year in a set, and a shelf's note
/// and size, the isbn, status and note long when `long`; the third writes a year of the other
/// book; with `pending` the first also renames a book and sends nothing. They upgrade in `order`,
/// whole or in steps, the first after upgrades stopped at several statements, each sending and
/// taking part of the log, out of order and repeated. The second writes a year and a size after
/// it upgrades, and the third an isbn of the other book. Then the first rewrites the isbn, status and note,
/// once all have settled, and all settle again. Returns the rows all show.
async fn upgraded_around(long: bool, case: Case) -> Vec<String> {
    let mut rng = Rng(case.seed);
    let mut peers = Vec::new();
    for _ in 0..3 {
        let mut p = Peer::new(SHELVES, shelved_before()).await;
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
        peers.push(p);
    }
    let mut hub: Vec<Change> = Vec::new();
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')")
        .await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('fiction')")
        .await;
    settle(&mut peers, &mut hub).await;
    let value = |short: &str| {
        if long {
            format!("{short}-{}", "x".repeat(500))
        } else {
            short.to_string()
        }
    };
    peers[0]
        .run(&format!(
            "UPDATE books SET isbn = '{}', year = '1999', status = '{}', finished = '1871'
              WHERE title = 'Middlemarch'",
            value("isbn-m"),
            value("reading")
        ))
        .await;
    peers[0]
        .run("UPDATE books SET isbn = 'isbn-r' WHERE title = 'Romola'")
        .await;
    peers[0]
        .run(&format!(
            "UPDATE shelves SET note = '{}', size = '12'",
            value("note")
        ))
        .await;
    peers[2]
        .run("UPDATE books SET year = '1862' WHERE title = 'Romola'")
        .await;
    if case.pending {
        later();
        peers[0]
            .run("UPDATE books SET title = 'Middlemarch, A' WHERE title = 'Middlemarch'")
            .await;
    }
    for &me in &case.order {
        later();
        if me == 0 {
            let before = dump(&mut peers[0].conn).await;
            let statements = Statements::watch(&mut peers[0].conn).await;
            for n in [1, 9, 60, 140] {
                statements.stop_at(n);
                let replica = Replica::new(shelved_after());
                let stopped = if case.stepped {
                    replica.install_step(&mut peers[0].conn, 1).await.map(drop)
                } else {
                    replica.install(&mut peers[0].conn).await
                };
                assert!(
                    stopped.is_err(),
                    "{case:?}: an upgrade ran in {n} statements"
                );
                statements.stop_at(0);
                assert_eq!(
                    dump(&mut peers[0].conn).await,
                    before,
                    "{case:?} stopped at {n}"
                );
            }
        }
        let p = &mut peers[me];
        if case.stepped {
            p.upgrade_in_steps(shelved_after(), 1).await;
            p.push_in_steps(&mut hub, 1).await;
        } else {
            p.upgrade(shelved_after()).await;
            p.push(&mut hub).await;
        }
        later();
        match me {
            1 => {
                p.run("UPDATE books SET year = '1871' WHERE title LIKE 'Middlemarch%'")
                    .await;
                p.run("UPDATE shelves SET size = '20'").await;
            }
            2 => {
                p.run("UPDATE books SET isbn = 'isbn-c' WHERE title = 'Romola'")
                    .await;
            }
            _ => {}
        }
        if case.stepped {
            p.push_in_steps(&mut hub, 1).await;
        } else {
            p.push(&mut hub).await;
        }
        for p in peers.iter_mut() {
            scatter(p, &hub, &mut rng).await;
        }
        if long {
            no_long(&hub);
            assert!(
                uncollected(&mut peers[0]).await > 0
                    || !case.order[..=case.order.iter().position(|&m| m == me).unwrap()]
                        .contains(&0),
                "{case:?}: nothing held after {me} upgraded"
            );
        }
    }
    settle(&mut peers, &mut hub).await;
    later();
    peers[0]
        .run("UPDATE books SET isbn = 'isbn-a', status = 'read' WHERE id = 1")
        .await;
    peers[0].run("UPDATE shelves SET note = 'note-a'").await;
    settle(&mut peers, &mut hub).await;
    if long {
        no_long(&hub);
    }
    for p in peers.iter_mut() {
        assert_eq!(uncollected(p).await, 0, "{case:?}");
    }
    same_everywhere(&mut peers, SHELVED).await
}

/// Whatever the order of the upgrades and deliveries, held values end as the ordinary path ends
/// them: the found values lose to every write made elsewhere, as the oldest writes, and the
/// application's rewrites reach every device.
#[tokio::test]
async fn three_devices_upgrading_over_long_values_end_as_over_short_ones() {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut seed = 0x9e37_79b9_7f4a_7c15;
    for order in orders {
        for stepped in [false, true] {
            for pending in [false, true] {
                seed += 0x1234_5678;
                let case = Case {
                    order,
                    stepped,
                    pending,
                    seed,
                };
                let short = upgraded_around(false, case).await;
                let held = upgraded_around(true, case).await;
                assert_eq!(held, short, "{case:?}");
                let title = if pending {
                    "Middlemarch, A"
                } else {
                    "Middlemarch"
                };
                assert_eq!(
                    short,
                    [
                        format!("book {title} isbn-a 1871 read 1871"),
                        "book Romola isbn-c 1862 - -".to_string(),
                        "shelf fiction note-a 20".to_string(),
                    ],
                    "{case:?}"
                );
            }
        }
    }
}

const DRAWN: &[&str] =
    &["CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year TEXT, pages TEXT)"];

/// `isbn`, `year` and `pages` declared at 2, and drawn into one set that changes together at 3.
fn drawn(version: u8) -> Registry {
    let mut books = Collection::minted("books", "books", "id").field("title");
    if version >= 2 {
        books = books.field("isbn").field("year").field("pages");
    }
    if version >= 3 {
        books = books.together(&["isbn", "year", "pages"]);
    }
    Registry::new(vec![books]).unwrap()
}

const DRAWN_ROW: &str = "SELECT title || ' ' || CASE WHEN isbn IS NULL THEN '-'
    WHEN length(isbn) > 400 THEN 'long' ELSE isbn END || ' ' || COALESCE(year, '-') || ' '
    || COALESCE(pages, '-') FROM books";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Release {
    Raise,
    Shorten,
}

/// Three devices under `drawn(1)`, with a limit and the row Middlemarch everywhere; A has written
/// a long `isbn` and the year 1871 in it, which `drawn(2)` will find.
async fn three_with_a_long_isbn() -> (Vec<Peer>, Vec<Change>) {
    let mut peers = Vec::new();
    for _ in 0..3 {
        let mut p = Peer::new(DRAWN, drawn(1)).await;
        p.checking = false;
        p.replica
            .record_max_envelope(&mut p.conn, Some(MAX))
            .await
            .unwrap();
        peers.push(p);
    }
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run(&format!(
            "UPDATE books SET isbn = 'isbn-a-{}', year = '1871', pages = '800'",
            "x".repeat(500)
        ))
        .await;
    (peers, hub)
}

async fn upgrade(p: &mut Peer, version: u8, stepped: bool) {
    if stepped {
        p.upgrade_in_steps(drawn(version), 1).await;
    } else {
        p.upgrade(drawn(version)).await;
    }
}

async fn release(p: &mut Peer, how: Release) {
    match how {
        Release::Raise => {
            p.replica
                .record_max_envelope(&mut p.conn, Some(1_000_000))
                .await
                .unwrap();
        }
        Release::Shorten => {
            p.run("UPDATE books SET isbn = 'isbn-a' WHERE length(isbn) > 400")
                .await
        }
    }
}

async fn rows(peers: &mut [Peer]) -> Vec<String> {
    let mut out = Vec::new();
    for p in peers.iter_mut() {
        out.extend(p.lines(DRAWN_ROW).await);
    }
    out
}

/// A's long `isbn` waits from `drawn(2)` on, its year and pages sent; B then edits pages, and
/// `drawn(3)` draws the three into one set. A's own upgrade waits with the set rather than
/// record its `isbn` as NULL. Another device that upgrades first, without having seen the value,
/// notes that it has not, so A's value is recorded with the set once it fits.
#[tokio::test]
async fn a_held_value_drawn_into_a_set_is_not_completed_as_null_by_its_own_device() {
    for a_first in [true, false] {
        for stepped in [false, true] {
            for how in [Release::Raise, Release::Shorten] {
                let case = format!("a_first {a_first} stepped {stepped} {how:?}");
                let (mut peers, mut hub) = three_with_a_long_isbn().await;
                for p in peers.iter_mut() {
                    upgrade(p, 2, stepped).await;
                }
                settle(&mut peers, &mut hub).await;
                later();
                peers[1].run("UPDATE books SET pages = '900'").await;
                settle(&mut peers, &mut hub).await;
                later();
                let mid;
                if a_first {
                    upgrade(&mut peers[0], 3, stepped).await;
                    settle(&mut peers, &mut hub).await;
                    mid = rows(&mut peers).await;
                    later();
                    release(&mut peers[0], how).await;
                    settle(&mut peers, &mut hub).await;
                    upgrade(&mut peers[1], 3, stepped).await;
                    upgrade(&mut peers[2], 3, stepped).await;
                } else {
                    upgrade(&mut peers[1], 3, stepped).await;
                    upgrade(&mut peers[2], 3, stepped).await;
                    settle(&mut peers, &mut hub).await;
                    upgrade(&mut peers[0], 3, stepped).await;
                    settle(&mut peers, &mut hub).await;
                    mid = rows(&mut peers).await;
                    later();
                    release(&mut peers[0], how).await;
                }
                settle(&mut peers, &mut hub).await;
                assert_eq!(
                    mid,
                    [
                        "Middlemarch long 1871 900",
                        "Middlemarch - 1871 900",
                        "Middlemarch - 1871 900"
                    ],
                    "{case}"
                );
                let end = match how {
                    Release::Shorten => "Middlemarch isbn-a 1871 900",
                    Release::Raise => "Middlemarch long 1871 900",
                };
                assert_eq!(rows(&mut peers).await, [end; 3], "{case}");
            }
        }
    }
}

/// A writes the year of a row whose found `isbn` waits while capture is suspended, after B's
/// edit to it arrived. Resumed to send, the write is dated at the resume and wins over B's; as a
/// baseline it stays on A, and the found value still goes as the oldest write once it fits.
#[tokio::test]
async fn a_write_while_suspended_to_a_row_holding_a_found_value_is_a_write() {
    for mode in [Resume::Send, Resume::Baseline] {
        for a_first in [true, false] {
            for stepped in [false, true] {
                let case = format!("{mode:?} a_first {a_first} stepped {stepped}");
                let (mut peers, mut hub) = three_with_a_long_isbn().await;
                let order = if a_first { [0, 1, 2] } else { [1, 2, 0] };
                for i in order {
                    upgrade(&mut peers[i], 2, stepped).await;
                    later();
                }
                settle(&mut peers, &mut hub).await;
                later();
                peers[1].run("UPDATE books SET year = '1872'").await;
                settle(&mut peers, &mut hub).await;
                later();
                peers[0].suspend().await;
                peers[0].run("UPDATE books SET year = 'y-a'").await;
                peers[0].resume(mode).await;
                settle(&mut peers, &mut hub).await;
                let mid = rows(&mut peers).await;
                later();
                release(&mut peers[0], Release::Raise).await;
                settle(&mut peers, &mut hub).await;
                assert_eq!(
                    mid,
                    [
                        "Middlemarch long y-a 800",
                        "Middlemarch - 1872 800",
                        "Middlemarch - 1872 800"
                    ],
                    "{case}"
                );
                let elsewhere = match mode {
                    Resume::Send => "Middlemarch long y-a 800",
                    _ => "Middlemarch long 1872 800",
                };
                assert_eq!(
                    rows(&mut peers).await,
                    ["Middlemarch long y-a 800", elsewhere, elsewhere],
                    "{case}"
                );
            }
        }
    }
}

/// B writes `isbn` while A's found one waits; once the limit rises, B's write, made later than
/// A's found value, wins everywhere.
#[tokio::test]
async fn an_edit_elsewhere_to_a_held_found_value_wins_once_it_fits() {
    for stepped in [false, true] {
        let (mut peers, mut hub) = three_with_a_long_isbn().await;
        for p in peers.iter_mut() {
            upgrade(p, 2, stepped).await;
        }
        settle(&mut peers, &mut hub).await;
        later();
        peers[1].run("UPDATE books SET isbn = 'isbn-b'").await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            rows(&mut peers).await,
            [
                "Middlemarch long 1871 800",
                "Middlemarch isbn-b 1871 800",
                "Middlemarch isbn-b 1871 800"
            ],
            "stepped {stepped}"
        );
        later();
        release(&mut peers[0], Release::Raise).await;
        settle(&mut peers, &mut hub).await;
        assert_eq!(
            rows(&mut peers).await,
            ["Middlemarch isbn-b 1871 800"; 3],
            "stepped {stepped}"
        );
    }
}

/// `year` and `pages` declared at 2, and `isbn` added at 3 in one set with both.
fn added_to_a_set(version: u8) -> Registry {
    let mut books = Collection::minted("books", "books", "id")
        .field("title")
        .field("year")
        .field("pages");
    if version >= 3 {
        books = books.field("isbn").together(&["isbn", "year", "pages"]);
    }
    Registry::new(vec![books]).unwrap()
}

/// Each of A's found year and B's later pages fits alone, but not the two in one write. Drawn into
/// a set with a found `isbn`, a value of A's own, A holds the set back with it, whichever of the
/// set is longest, rather than record a write that cannot be sent; with no found value in the
/// set, the set is completed from what was sent, as an upgrade always has.
#[tokio::test]
async fn a_set_too_long_with_a_found_value_waits_with_it() {
    for found in [true, false] {
        let mut peers = Vec::new();
        for _ in 0..2 {
            let mut p = Peer::new(DRAWN, added_to_a_set(1)).await;
            p.checking = false;
            p.replica
                .record_max_envelope(&mut p.conn, Some(MAX))
                .await
                .unwrap();
            peers.push(p);
        }
        let mut hub = Vec::new();
        peers[0]
            .run("INSERT INTO books (title) VALUES ('Middlemarch')")
            .await;
        settle(&mut peers, &mut hub).await;
        peers[0]
            .run(&format!("UPDATE books SET year = '{}'", "y".repeat(120)))
            .await;
        for p in peers.iter_mut() {
            p.upgrade(added_to_a_set(2)).await;
        }
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run(&format!("UPDATE books SET pages = '{}'", "p".repeat(120)))
            .await;
        settle(&mut peers, &mut hub).await;
        let lengths = "SELECT COALESCE(isbn, '-') || ' ' || length(year) || ' ' || length(pages)
            FROM books";
        assert_eq!(peers[1].lines(lengths).await, ["- 120 120"]);
        later();
        if found {
            peers[0].run("UPDATE books SET isbn = 'isbn-a'").await;
        }
        let sent = hub.len();
        let a = &mut peers[0];
        a.replica = Replica::new(added_to_a_set(3));
        let installed = a.replica.install_reported(&mut a.conn).await.unwrap();
        if !found {
            peers[1].upgrade(added_to_a_set(3)).await;
        }
        settle(&mut peers, &mut hub).await;
        let fields: Vec<&str> = hub[sent..].iter().map(|ch| ch.field.as_str()).collect();
        if found {
            assert_eq!(installed.too_large.len(), 1);
            assert_eq!(installed.too_large[0].field, "year");
            assert!(!fields.contains(&"isbn"), "{fields:?}");
            assert_eq!(uncollected(&mut peers[0]).await, 1);
            assert_eq!(peers[0].lines(lengths).await, ["isbn-a 120 120"]);
        } else {
            assert!(installed.too_large.is_empty());
            assert!(fields.contains(&"year"), "{fields:?}");
            assert_eq!(peers[0].lines(lengths).await, ["- 120 120"]);
            assert_eq!(peers[1].lines(lengths).await, ["- 120 120"]);
        }
    }
}

/// A holds a long found `isbn` under `drawn(2)`; B has edited pages and, with C, drawn the set
/// without having seen it, so A holds B's note of that beside the value it holds back.
async fn noted_while_held() -> (Vec<Peer>, Vec<Change>) {
    let (mut peers, mut hub) = three_with_a_long_isbn().await;
    for p in peers.iter_mut() {
        upgrade(p, 2, false).await;
    }
    settle(&mut peers, &mut hub).await;
    later();
    peers[1].run("UPDATE books SET pages = '900'").await;
    settle(&mut peers, &mut hub).await;
    later();
    upgrade(&mut peers[1], 3, false).await;
    upgrade(&mut peers[2], 3, false).await;
    settle(&mut peers, &mut hub).await;
    (peers, hub)
}

fn all(row: &str) -> Vec<String> {
    vec![row.to_string(); 3]
}

const NOTED_MID: [&str; 3] = [
    "Middlemarch long y-a 900",
    "Middlemarch - 1871 900",
    "Middlemarch - 1871 900",
];

/// A writes the year of the row whose `isbn` it holds back, holding B's note that the set B drew
/// had not seen that `isbn`. Once the value fits, A's write goes with it and wins whole. Where A
/// has not drawn the set itself, its write carries no pages, which the others show as NULL until
/// A draws the set, as for any write to a set from a registry that draws it narrower.
#[tokio::test]
async fn a_write_to_a_held_row_whose_value_another_device_noted_unseen_wins_with_it() {
    for a_drew in [false, true] {
        for how in [Release::Raise, Release::Shorten] {
            let case = format!("a_drew {a_drew} {how:?}");
            let (mut peers, mut hub) = noted_while_held().await;
            if a_drew {
                upgrade(&mut peers[0], 3, false).await;
            }
            later();
            peers[0].run("UPDATE books SET year = 'y-a'").await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(rows(&mut peers).await, NOTED_MID, "{case}");
            later();
            release(&mut peers[0], how).await;
            settle(&mut peers, &mut hub).await;
            let isbn = match how {
                Release::Raise => "long",
                Release::Shorten => "isbn-a",
            };
            let whole = format!("Middlemarch {isbn} y-a 900");
            let narrow = format!("Middlemarch {isbn} y-a -");
            let end = match a_drew {
                true => all(&whole),
                false => vec![whole.clone(), narrow.clone(), narrow],
            };
            assert_eq!(rows(&mut peers).await, end, "{case}");
            upgrade(&mut peers[0], 3, false).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(rows(&mut peers).await, all(&whole), "{case}");
        }
    }
}

/// The same write made while capture is suspended. Before A draws the set, a resume that sends
/// dates it at the resume, and it wins with the held value as a captured write does; a resume to
/// a baseline keeps it on A, and the held value goes as found and is recorded with the set once
/// a device holds it beside the note. After A has drawn the set, the year is in the held
/// value's set, still too large with it, so the resume takes it for the value found: it is dated
/// as found, and the year B recorded with the set stands everywhere, A included.
#[tokio::test]
async fn a_write_while_suspended_to_a_held_row_whose_value_another_device_noted_unseen() {
    for a_drew in [false, true] {
        for mode in [Resume::Send, Resume::Baseline] {
            let case = format!("a_drew {a_drew} {mode:?}");
            let (mut peers, mut hub) = noted_while_held().await;
            if a_drew {
                upgrade(&mut peers[0], 3, false).await;
            }
            later();
            peers[0].suspend().await;
            peers[0].run("UPDATE books SET year = 'y-a'").await;
            peers[0].resume(mode).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(rows(&mut peers).await, NOTED_MID, "{case}");
            later();
            release(&mut peers[0], Release::Raise).await;
            settle(&mut peers, &mut hub).await;
            let mine = "Middlemarch long y-a 900".to_string();
            let (end, drawn) = match (a_drew, mode) {
                (true, _) => (
                    all("Middlemarch long 1871 900"),
                    all("Middlemarch long 1871 900"),
                ),
                (false, Resume::Send) => {
                    let narrow = "Middlemarch long y-a -".to_string();
                    (vec![mine.clone(), narrow.clone(), narrow], all(&mine))
                }
                (false, _) => {
                    let unshown = "Middlemarch - 1871 900".to_string();
                    let shown = "Middlemarch long 1871 900".to_string();
                    (
                        vec![mine.clone(), unshown.clone(), unshown],
                        vec![mine, shown.clone(), shown],
                    )
                }
            };
            assert_eq!(rows(&mut peers).await, end, "{case}");
            upgrade(&mut peers[0], 3, false).await;
            settle(&mut peers, &mut hub).await;
            assert_eq!(rows(&mut peers).await, drawn, "{case}");
        }
    }
}

/// A's held value fits once A's limit rises and goes as the oldest write, while A has not drawn
/// the set. B and C hold the note, but the set with the value in it is too long for their limit,
/// so they keep the value unshown. Their limit rising records nothing: the set is recorded with
/// the value when the record is next reconciled there, as by a write to it from anywhere, or
/// when a device that holds both draws the set.
#[tokio::test]
async fn a_noted_value_too_long_for_the_set_there_is_shown_once_the_record_is_next_written() {
    let (mut peers, mut hub) = noted_while_held().await;
    release(&mut peers[0], Release::Raise).await;
    settle(&mut peers, &mut hub).await;
    let unshown = [
        "Middlemarch long 1871 900",
        "Middlemarch - 1871 900",
        "Middlemarch - 1871 900",
    ];
    assert_eq!(rows(&mut peers).await, unshown);
    for p in peers.iter_mut() {
        release(p, Release::Raise).await;
    }
    settle(&mut peers, &mut hub).await;
    assert_eq!(rows(&mut peers).await, unshown);
    later();
    peers[2].run("UPDATE books SET title = 'Romola'").await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(rows(&mut peers).await, all("Romola long 1871 900"));
    upgrade(&mut peers[0], 3, false).await;
    settle(&mut peers, &mut hub).await;
    assert_eq!(rows(&mut peers).await, all("Romola long 1871 900"));
}
