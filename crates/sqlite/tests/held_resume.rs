//! A row whose found value an upgrade holds back for its size, written to with capture on, ends
//! on every device as when the same writes are made while capture is suspended and the resume
//! sends them, with remote writes and changes of the limit around them. Two cases differ,
//! because nothing records the value found: a value written in its place that is still too large
//! is taken for the one found, and one that fits because the limit rose while suspended is taken
//! for a write. Resumed as a baseline, the writes are kept on this device and not sent, removals
//! and new rows are sent, and a held found value that was not written waits as found.

mod support;

use fongo_sync_sqlite::core::{Change, Value};
use fongo_sync_sqlite::{Collection, Registry, Resume};
use support::peer::{Peer, later, settle};

const SCHEMA: &[&str] = &[
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, isbn TEXT, year TEXT, status TEXT,
        finished TEXT)",
    "CREATE TABLE shelves (name TEXT PRIMARY KEY NOT NULL, note TEXT, size TEXT)",
];

const MAX: u64 = 400;
/// A lowered limit under which Romola's set, holding a value written short, fits again.
const LOWER: u64 = 380;
/// One under which it does not, so that a value shortened in it stays too large with the set.
const LOWER_FAR: u64 = 350;
const BIG: u64 = 1_000_000;

fn registry(upgraded: bool) -> Registry {
    let mut books = Collection::minted("books", "books", "id").field("title");
    let mut shelves = Collection::natural("shelves", "shelves", &["name"]).field("name");
    if upgraded {
        books = books
            .field("isbn")
            .field("year")
            .field("status")
            .field("finished")
            .together(&["status", "finished"]);
        shelves = shelves.field("note").field("size");
    }
    Registry::new(vec![books, shelves]).unwrap()
}

/// The held row the writes go to: Middlemarch, whose `isbn` is too large alone; Romola, whose
/// `status` and `finished` each fit but not as one write; the shelf fiction, whose `note` is too
/// large.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Subject {
    Alone,
    Set,
    Natural,
}

impl Subject {
    fn table(self) -> &'static str {
        match self {
            Subject::Natural => "shelves",
            _ => "books",
        }
    }

    fn filter(self) -> &'static str {
        match self {
            Subject::Alone => "title = 'Middlemarch'",
            Subject::Set => "title = 'Romola'",
            Subject::Natural => "name LIKE 'fiction%'",
        }
    }

    fn held(self) -> &'static str {
        match self {
            Subject::Alone => "isbn",
            Subject::Set => "status",
            Subject::Natural => "note",
        }
    }

    fn other(self) -> &'static str {
        match self {
            Subject::Natural => "size",
            _ => "year",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Local {
    Nothing,
    Other,
    Mate,
    Shorten,
    Clear,
    Delete,
    Remake,
    Rekey,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Remote {
    Held,
    Mate,
    Other,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Limit {
    Keep,
    Raise,
    Lower,
    LowerFar,
}

#[derive(Clone, Debug)]
struct Round {
    local: Vec<Local>,
    /// Each remote write, the device making it, and whether it arrives before the local writes.
    remote: Vec<(Remote, usize, bool)>,
    limit: Limit,
}

#[derive(Clone, Debug)]
struct Scenario {
    subject: Subject,
    stepped: bool,
    rounds: Vec<Round>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Captured,
    Suspended(Resume),
    Untouched,
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn draw(rng: &mut Rng, subject: Subject, stepped: bool) -> Scenario {
    let mut locals = vec![
        Local::Nothing,
        Local::Other,
        Local::Shorten,
        Local::Clear,
        Local::Delete,
        Local::Remake,
    ];
    let mut remotes = vec![Remote::Held, Remote::Other, Remote::Delete];
    match subject {
        Subject::Set => {
            locals.push(Local::Mate);
            remotes.push(Remote::Mate);
        }
        Subject::Natural => locals.push(Local::Rekey),
        Subject::Alone => {}
    }
    let mut limits = vec![Limit::Keep, Limit::Keep, Limit::Raise, Limit::Lower];
    // Under the far limit a value written short in Romola's set is still too large with it.
    if subject != Subject::Set {
        limits.push(Limit::LowerFar);
    }
    let rounds = (0..1 + rng.below(2))
        .map(|_| Round {
            local: (0..1 + rng.below(2))
                .map(|_| locals[rng.below(locals.len())])
                .collect(),
            remote: (0..rng.below(3))
                .map(|_| {
                    (
                        remotes[rng.below(remotes.len())],
                        1 + rng.below(2),
                        rng.below(2) == 0,
                    )
                })
                .collect(),
            limit: limits[rng.below(limits.len())],
        })
        .collect();
    Scenario {
        subject,
        stepped,
        rounds,
    }
}

fn show(col: &str) -> String {
    format!(
        "(CASE WHEN {col} IS NULL THEN '-' WHEN length({col}) > 60
            THEN substr({col}, 1, 6) || '..' || length({col}) ELSE {col} END)"
    )
}

async fn snapshot(p: &mut Peer) -> Vec<String> {
    let sql = format!(
        "SELECT 'book ' || title || ' ' || {} || ' ' || {} || ' ' || {} || ' ' || {} FROM books
         UNION ALL SELECT 'shelf ' || name || ' ' || {} || ' ' || {} FROM shelves",
        show("isbn"),
        show("year"),
        show("status"),
        show("finished"),
        show("note"),
        show("size")
    );
    let mut rows = p.lines(&sql).await;
    rows.sort();
    rows
}

async fn everyone(peers: &mut [Peer]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for p in peers.iter_mut() {
        out.push(snapshot(p).await);
    }
    out
}

async fn limit(p: &mut Peer, max: u64) {
    p.replica
        .record_max_envelope(&mut p.conn, Some(max))
        .await
        .unwrap();
}

/// Three devices under the upgraded registry, with the three held rows on the first.
async fn world(stepped: bool) -> (Vec<Peer>, Vec<Change>) {
    let mut peers = Vec::new();
    for _ in 0..3 {
        let mut p = Peer::new(SCHEMA, registry(false)).await;
        p.checking = false;
        limit(&mut p, MAX).await;
        peers.push(p);
    }
    let mut hub = Vec::new();
    peers[0]
        .run("INSERT INTO books (title) VALUES ('Middlemarch'), ('Romola')")
        .await;
    peers[0]
        .run("INSERT INTO shelves (name) VALUES ('fiction')")
        .await;
    settle(&mut peers, &mut hub).await;
    peers[0]
        .run(&format!(
            "UPDATE books SET isbn = 'isbn-{}', year = '1871' WHERE title = 'Middlemarch'",
            "x".repeat(500)
        ))
        .await;
    peers[0]
        .run(&format!(
            "UPDATE books SET status = '{}', finished = '{}', year = '1862'
              WHERE title = 'Romola'",
            "s".repeat(100),
            "f".repeat(100)
        ))
        .await;
    peers[0]
        .run(&format!(
            "UPDATE shelves SET note = '{}', size = '20'",
            "n".repeat(500)
        ))
        .await;
    for p in peers.iter_mut() {
        if stepped {
            p.upgrade_in_steps(registry(true), 1).await;
        } else {
            p.upgrade(registry(true)).await;
        }
    }
    settle(&mut peers, &mut hub).await;
    let a = &mut peers[0];
    let held = a.replica.uncollected_rows(&mut a.conn, 10).await.unwrap();
    assert_eq!(held, 3, "the three rows are held");
    later();
    (peers, hub)
}

fn local_sql(s: Subject, op: Local, n: usize) -> Vec<String> {
    let (table, filter, held, other) = (s.table(), s.filter(), s.held(), s.other());
    let set =
        |field: &str, value: &str| format!("UPDATE {table} SET {field} = {value} WHERE {filter}");
    match op {
        Local::Nothing => vec![],
        Local::Other => vec![set(other, &format!("'o{n}'"))],
        Local::Mate => vec![set("finished", &format!("'m{n}'"))],
        Local::Shorten => vec![set(held, &format!("'h{n}'"))],
        Local::Clear => vec![set(held, "NULL")],
        Local::Delete => vec![format!("DELETE FROM {table} WHERE {filter}")],
        Local::Remake => {
            let insert = match s {
                Subject::Natural => {
                    format!("INSERT INTO shelves (name, size) VALUES ('fiction', 'r{n}')")
                }
                _ => format!(
                    "INSERT INTO books (id, title, year) VALUES ({}, '{}', 'r{n}')",
                    100 + n,
                    if s == Subject::Alone {
                        "Middlemarch"
                    } else {
                        "Romola"
                    }
                ),
            };
            vec![format!("DELETE FROM {table} WHERE {filter}"), insert]
        }
        Local::Rekey => vec![format!(
            "UPDATE shelves SET name = 'fiction-{n}' WHERE {filter}"
        )],
    }
}

fn remote_sql(s: Subject, op: Remote, n: usize) -> String {
    let (table, filter) = (s.table(), s.filter());
    match op {
        Remote::Held => format!("UPDATE {table} SET {} = 'b{n}' WHERE {filter}", s.held()),
        Remote::Mate => format!("UPDATE books SET finished = 'c{n}' WHERE {filter}"),
        Remote::Other => format!("UPDATE {table} SET {} = 'e{n}' WHERE {filter}", s.other()),
        Remote::Delete => format!("DELETE FROM {table} WHERE {filter}"),
    }
}

struct Ran {
    mid: Vec<Vec<String>>,
    end: Vec<Vec<String>>,
    hub: Vec<Change>,
}

async fn run(s: &Scenario, mode: Mode) -> Ran {
    let (mut peers, mut hub) = world(s.stepped).await;
    let mut n = 0;
    for round in &s.rounds {
        for &(op, peer, before) in &round.remote {
            if before {
                n += 1;
                peers[peer].run(&remote_sql(s.subject, op, n)).await;
                settle(&mut peers, &mut hub).await;
                later();
            }
        }
        let mut writes = Vec::new();
        for &op in &round.local {
            n += 1;
            writes.extend(local_sql(s.subject, op, n));
        }
        match mode {
            Mode::Captured => {
                for sql in &writes {
                    peers[0].run(sql).await;
                }
            }
            Mode::Suspended(how) => {
                peers[0].suspend().await;
                for sql in &writes {
                    peers[0].run(sql).await;
                }
                peers[0].resume(how).await;
            }
            Mode::Untouched => {}
        }
        later();
        for &(op, peer, before) in &round.remote {
            if !before {
                n += 1;
                peers[peer].run(&remote_sql(s.subject, op, n)).await;
                // Two writes in one millisecond on two devices tie, broken by the devices' gids.
                later();
            }
        }
        settle(&mut peers, &mut hub).await;
        later();
        match round.limit {
            Limit::Keep => {}
            Limit::Raise => limit(&mut peers[0], BIG).await,
            Limit::Lower => limit(&mut peers[0], LOWER).await,
            Limit::LowerFar => limit(&mut peers[0], LOWER_FAR).await,
        }
        settle(&mut peers, &mut hub).await;
        later();
    }
    let mid = everyone(&mut peers).await;
    for p in peers.iter_mut() {
        limit(p, BIG).await;
    }
    settle(&mut peers, &mut hub).await;
    let end = everyone(&mut peers).await;
    Ran { mid, end, hub }
}

/// The values the first device writes to its existing row in `s`, which a baseline never sends:
/// not those written to a row made while suspended, nor those a row moved to another key takes
/// with it, as a new row.
fn written_values(s: &Scenario) -> Vec<String> {
    let mut out = Vec::new();
    let mut n = 0;
    let moved = locals(s).any(|op| op == Local::Rekey);
    for round in &s.rounds {
        n += round.remote.iter().filter(|r| r.2).count();
        let mut new = false;
        for &op in &round.local {
            n += 1;
            match op {
                Local::Other | Local::Shorten if new || moved => {}
                Local::Other => out.push(format!("o{n}")),
                Local::Shorten => out.push(format!("h{n}")),
                Local::Remake | Local::Rekey => new = true,
                _ => {}
            }
        }
        n += round.remote.iter().filter(|r| !r.2).count();
    }
    out
}

fn locals(s: &Scenario) -> impl Iterator<Item = Local> + '_ {
    s.rounds.iter().flat_map(|r| r.local.iter().copied())
}

fn seed() -> u64 {
    std::env::var("HELD_RESUME_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x5eed_1871)
}

fn cases() -> usize {
    std::env::var("HELD_RESUME_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12)
}

async fn check(s: &Scenario) -> Result<(), String> {
    let captured = run(s, Mode::Captured).await;
    let sent = run(s, Mode::Suspended(Resume::Send)).await;
    if sent.mid != captured.mid || sent.end != captured.end {
        return Err(format!(
            "sent differs from captured\n captured mid {:?}\n sent     mid {:?}\n \
             captured end {:?}\n sent     end {:?}",
            captured.mid, sent.mid, captured.end, sent.end
        ));
    }
    let kept = run(s, Mode::Suspended(Resume::Baseline)).await;
    // A natural row deleted and made again at its key while suspended is, to a resume, the row
    // written: a baseline keeps it (see the two tests below).
    let only_rows = locals(s).all(|op| match op {
        Local::Nothing | Local::Delete | Local::Rekey => true,
        Local::Remake => s.subject != Subject::Natural,
        _ => false,
    });
    if only_rows && (kept.mid != captured.mid || kept.end != captured.end) {
        return Err(format!(
            "a baseline of removals and new rows differs from captured\n \
             captured end {:?}\n baseline end {:?}",
            captured.end, kept.end
        ));
    }
    let written = written_values(s);
    if let Some(ch) = kept
        .hub
        .iter()
        .find(|ch| matches!(&ch.value, Value::Text(t) if written.iter().any(|w| w == t)))
    {
        return Err(format!("a baseline sent {ch:?}"));
    }
    let untouched_held = locals(s).all(|op| matches!(op, Local::Nothing | Local::Other));
    if untouched_held {
        let untouched = run(s, Mode::Untouched).await;
        let held = |rows: &[String]| -> Vec<String> {
            rows.iter()
                .map(|r| {
                    let mut w: Vec<&str> = r.split(' ').collect();
                    // Drops the other field, which the first device may have kept for itself.
                    match s.subject {
                        Subject::Natural if w[0] == "shelf" => w.truncate(3),
                        Subject::Natural => {}
                        _ if w[0] == "book" => {
                            w.remove(3);
                        }
                        _ => {}
                    }
                    w.join(" ")
                })
                .collect()
        };
        for i in 1..3 {
            if held(&kept.end[i]) != held(&untouched.end[i]) {
                return Err(format!(
                    "a baseline moved the held value on device {i}\n \
                     untouched {:?}\n baseline  {:?}",
                    untouched.end[i], kept.end[i]
                ));
            }
        }
    }
    Ok(())
}

/// Whether the held shelf is deleted and made again at its key after a delete from elsewhere
/// reached it: written while suspended, the row made again is taken for a write to the row the
/// delete waits on, which the delete then removes (see the test below).
fn remade_where_a_delete_waits(s: &Scenario) -> bool {
    let mut deleted = false;
    s.subject == Subject::Natural
        && s.rounds.iter().any(|round| {
            deleted |= round.remote.iter().any(|r| r.0 == Remote::Delete && r.2);
            let remade = deleted && round.local.contains(&Local::Remake);
            deleted |= round.remote.iter().any(|r| r.0 == Remote::Delete);
            remade
        })
}

/// The drawn scenarios, for each subject, whole and stepped.
#[tokio::test]
async fn writes_to_a_held_row_end_the_same_captured_or_resumed() {
    let seed = seed();
    let mut rng = Rng(seed | 1);
    let mut failures = Vec::new();
    let (mut drawn, mut set_apart) = (0, 0);
    for subject in [Subject::Alone, Subject::Set, Subject::Natural] {
        for stepped in [false, true] {
            for _ in 0..cases() {
                let s = draw(&mut rng, subject, stepped);
                drawn += 1;
                if remade_where_a_delete_waits(&s) {
                    set_apart += 1;
                    continue;
                }
                if let Err(e) = check(&s).await {
                    failures.push(format!("{s:?}\n{e}"));
                }
            }
        }
    }
    eprintln!("seed {seed}: {set_apart} of {drawn} scenarios set apart");
    assert!(
        failures.is_empty(),
        "seed {seed}: {} failures\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// C deletes the held shelf, which waits on A for the held value, and A deletes the row and makes
/// it again at its key. Captured, the removal and the new row bring the shelf back everywhere;
/// written while suspended, the row made again is taken for a write to the row the delete waits
/// on, and once the value fits the delete removes it on every device.
#[tokio::test]
async fn a_natural_row_remade_while_a_delete_waits_on_it_is_removed_by_the_delete() {
    let s = Scenario {
        subject: Subject::Natural,
        stepped: false,
        rounds: vec![Round {
            local: vec![Local::Delete, Local::Remake],
            remote: vec![(Remote::Delete, 2, true)],
            limit: Limit::Keep,
        }],
    };
    assert!(remade_where_a_delete_waits(&s));
    let shelves = |rows: &[Vec<String>]| -> Vec<Vec<String>> {
        rows.iter()
            .map(|r| {
                r.iter()
                    .filter(|l| l.starts_with("shelf"))
                    .cloned()
                    .collect()
            })
            .collect()
    };
    let captured = run(&s, Mode::Captured).await;
    assert_eq!(
        shelves(&captured.end),
        vec![vec!["shelf fiction - r3".to_string()]; 3]
    );
    let sent = run(&s, Mode::Suspended(Resume::Send)).await;
    assert_eq!(shelves(&sent.end), vec![Vec::<String>::new(); 3]);
}

/// Under the far limit Romola's set holding `status` written short is still too large: the value
/// written in place of the one found is taken for it, and a baseline sends it as found once the
/// limit rises.
#[tokio::test]
async fn a_value_written_short_in_a_set_still_too_large_is_taken_for_the_one_found() {
    let s = Scenario {
        subject: Subject::Set,
        stepped: true,
        rounds: vec![
            Round {
                local: vec![Local::Other],
                remote: vec![(Remote::Other, 2, true), (Remote::Other, 2, true)],
                limit: Limit::LowerFar,
            },
            Round {
                local: vec![Local::Shorten],
                remote: vec![],
                limit: Limit::Raise,
            },
        ],
    };
    let h4 = |ran: &Ran| -> Vec<u64> {
        ran.hub
            .iter()
            .filter(|ch| ch.field == "status" && ch.value == Value::Text("h4".into()))
            .map(|ch| ch.clock.wall_ms)
            .collect()
    };
    let captured = run(&s, Mode::Captured).await;
    assert!(h4(&captured).iter().all(|&wall| wall > 0) && !h4(&captured).is_empty());
    let kept = run(&s, Mode::Suspended(Resume::Baseline)).await;
    assert_eq!(h4(&kept), [0]);
}

/// Suspending and resuming with nothing written leaves everything as it was, in either mode,
/// after a remote edit to the held value or to another field has arrived, over two rounds.
#[tokio::test]
async fn a_resume_with_nothing_written_changes_nothing() {
    for subject in [Subject::Alone, Subject::Set, Subject::Natural] {
        for remote in [Remote::Held, Remote::Other] {
            let round = Round {
                local: vec![Local::Nothing],
                remote: vec![(remote, 1, true)],
                limit: Limit::Keep,
            };
            let s = Scenario {
                subject,
                stepped: false,
                rounds: vec![round.clone(), round],
            };
            let captured = run(&s, Mode::Captured).await;
            for how in [Resume::Send, Resume::Baseline] {
                let resumed = run(&s, Mode::Suspended(how)).await;
                assert_eq!(resumed.mid, captured.mid, "{s:?} {how:?}");
                assert_eq!(resumed.end, captured.end, "{s:?} {how:?}");
            }
        }
    }
}

/// Romola's `status` fits alone but not with `finished`: a resume with nothing written leaves it
/// found, so B's later edit to the set wins once the limit rises.
#[tokio::test]
async fn a_value_held_with_its_set_stays_found_through_a_resume() {
    let (mut peers, mut hub) = world(false).await;
    peers[1]
        .run("UPDATE books SET status = 'b' WHERE title = 'Romola'")
        .await;
    settle(&mut peers, &mut hub).await;
    later();
    peers[0].suspend().await;
    peers[0].resume(Resume::Send).await;
    settle(&mut peers, &mut hub).await;
    for p in peers.iter_mut() {
        limit(p, BIG).await;
    }
    settle(&mut peers, &mut hub).await;
    for p in peers.iter_mut() {
        assert_eq!(
            p.lines(
                "SELECT status || ' ' || COALESCE(finished, '-') FROM books WHERE title = 'Romola'"
            )
            .await,
            ["b -"]
        );
    }
}

/// B edits the held `isbn`; A then writes another value still too large in its place. Captured,
/// A's write wins once the limit rises; written while suspended, it is taken for the value found
/// and loses to B's edit.
#[tokio::test]
async fn a_held_value_rewritten_too_large_while_suspended_is_taken_for_the_one_found() {
    for suspended in [false, true] {
        let (mut peers, mut hub) = world(false).await;
        peers[1]
            .run("UPDATE books SET isbn = 'isbn-b' WHERE title = 'Middlemarch'")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        let rewrite = format!(
            "UPDATE books SET isbn = 'isbn-a-{}' WHERE title = 'Middlemarch'",
            "y".repeat(500)
        );
        if suspended {
            peers[0].suspend().await;
            peers[0].run(&rewrite).await;
            peers[0].resume(Resume::Send).await;
        } else {
            peers[0].run(&rewrite).await;
        }
        settle(&mut peers, &mut hub).await;
        for p in peers.iter_mut() {
            limit(p, BIG).await;
        }
        settle(&mut peers, &mut hub).await;
        let expected = if suspended { "isbn-b" } else { "isbn-a" };
        for p in peers.iter_mut() {
            assert_eq!(
                p.lines("SELECT substr(isbn, 1, 6) FROM books WHERE title = 'Middlemarch'")
                    .await,
                [expected],
                "suspended {suspended}"
            );
        }
    }
}

/// B edits the held `isbn`; A's limit then rises, with capture on or while suspended. With capture
/// on the found value stays the oldest write and B's edit wins; risen while suspended, the value
/// that now fits is taken for a write made then and wins.
#[tokio::test]
async fn a_held_value_that_fits_after_a_limit_rose_while_suspended_is_taken_for_a_write() {
    for suspended in [false, true] {
        let (mut peers, mut hub) = world(false).await;
        peers[1]
            .run("UPDATE books SET isbn = 'isbn-b' WHERE title = 'Middlemarch'")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        if suspended {
            peers[0].suspend().await;
            limit(&mut peers[0], BIG).await;
            peers[0].resume(Resume::Send).await;
        } else {
            limit(&mut peers[0], BIG).await;
        }
        for p in peers.iter_mut() {
            limit(p, BIG).await;
        }
        settle(&mut peers, &mut hub).await;
        let expected = if suspended { "isbn-x" } else { "isbn-b" };
        for p in peers.iter_mut() {
            assert_eq!(
                p.lines("SELECT substr(isbn, 1, 6) FROM books WHERE title = 'Middlemarch'")
                    .await,
                [expected],
                "suspended {suspended}"
            );
        }
    }
}

/// The shelf fiction, its `note` held and then edited by C, deleted and made again at its key
/// while suspended. Captured, or resumed to send, the new row's values reach every device; as a
/// baseline the row at the key is the row written, kept on this device and not sent.
#[tokio::test]
async fn a_held_natural_row_deleted_and_remade_while_suspended_is_kept_as_a_baseline() {
    let s = Scenario {
        subject: Subject::Natural,
        stepped: true,
        rounds: vec![Round {
            local: vec![Local::Delete, Local::Remake],
            remote: vec![(Remote::Held, 2, true)],
            limit: Limit::Keep,
        }],
    };
    let shelf = |rows: &[Vec<String>]| -> Vec<String> {
        rows.iter()
            .map(|r| {
                r.iter()
                    .find(|l| l.starts_with("shelf"))
                    .cloned()
                    .unwrap_or_default()
            })
            .collect()
    };
    let captured = run(&s, Mode::Captured).await;
    assert_eq!(shelf(&captured.end), ["shelf fiction - r3"; 3]);
    let sent = run(&s, Mode::Suspended(Resume::Send)).await;
    assert_eq!(sent.end, captured.end);
    let kept = run(&s, Mode::Suspended(Resume::Baseline)).await;
    assert_eq!(
        shelf(&kept.end),
        [
            "shelf fiction - r3",
            "shelf fiction b1 20",
            "shelf fiction b1 20"
        ]
    );
}

/// The same with nothing held: a natural row deleted and made again at its key while suspended
/// is the row written.
#[tokio::test]
async fn a_natural_row_deleted_and_remade_while_suspended_is_the_row_written() {
    for how in [Resume::Send, Resume::Baseline] {
        let mut peers = Vec::new();
        for _ in 0..2 {
            let mut p = Peer::new(SCHEMA, registry(true)).await;
            p.checking = false;
            peers.push(p);
        }
        let mut hub = Vec::new();
        peers[0]
            .run("INSERT INTO shelves (name, note, size) VALUES ('poetry', 'p', '1')")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[1]
            .run("UPDATE shelves SET note = 'b1' WHERE name = 'poetry'")
            .await;
        settle(&mut peers, &mut hub).await;
        later();
        peers[0].suspend().await;
        peers[0]
            .run("DELETE FROM shelves WHERE name = 'poetry'")
            .await;
        peers[0]
            .run("INSERT INTO shelves (name, size) VALUES ('poetry', 'r')")
            .await;
        peers[0].resume(how).await;
        settle(&mut peers, &mut hub).await;
        let shelf = "SELECT name || ' ' || COALESCE(note, '-') || ' ' || size FROM shelves";
        let elsewhere = match how {
            Resume::Send => "poetry - r",
            _ => "poetry b1 1",
        };
        assert_eq!(peers[0].lines(shelf).await, ["poetry - r"], "{how:?}");
        assert_eq!(peers[1].lines(shelf).await, [elsewhere], "{how:?}");
    }
}
