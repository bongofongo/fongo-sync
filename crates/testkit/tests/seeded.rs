use std::collections::BTreeSet;

use fongo_sync_client::Error;
use fongo_sync_client::protocol::api::ErrorCode;
use fongo_sync_client::sqlite::{Collection, Registry, Replica};
use fongo_sync_testkit::seeded::{
    Failed, Fault, Played, Replicas, Rng, Schedule, Step, Writes, assert_settled, left_over, play,
};
use fongo_sync_testkit::{Device, TestServer, join, new_library};

const SCHEMA: [&str; 3] = [
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, year INTEGER)",
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, \
     book_id INTEGER REFERENCES books(id) ON DELETE CASCADE)",
    "CREATE TABLE settings (key TEXT NOT NULL PRIMARY KEY, value TEXT)",
];

const TITLES: [&str; 4] = ["Middlemarch", "Romola", "Silas Marner", "Adam Bede"];

fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .field("year"),
        Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .field("body"),
        Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value"),
    ])
    .unwrap()
}

async fn devices(server: &TestServer, n: usize) -> Vec<Device> {
    let first = new_library(server).await.unwrap();
    let mut devices = Vec::new();
    for i in 0..n {
        let credentials = if i == 0 {
            first.clone()
        } else {
            join(server, &first).await.unwrap()
        };
        devices.push(
            Device::in_memory(&SCHEMA, Replica::new(registry()), credentials)
                .await
                .unwrap(),
        );
    }
    devices
}

/// A book, or a field of one, or a note on one, or a setting; rows named by their place among
/// the rows, so that writes on different devices reach the same entities once synced.
fn write(_device: usize, rng: &mut Rng) -> String {
    let nth = rng.below(4);
    let book = format!("(SELECT id FROM books ORDER BY title, id LIMIT 1 OFFSET {nth})");
    match rng.below(7) {
        0 | 1 => format!(
            "INSERT INTO books (title, year) VALUES ('{}', {})",
            TITLES[rng.below(TITLES.len())],
            1859 + rng.below(20)
        ),
        2 => format!(
            "UPDATE books SET year = {} WHERE id = {book}",
            1859 + rng.below(20)
        ),
        3 => format!(
            "UPDATE books SET title = '{}' WHERE id = {book}",
            TITLES[rng.below(TITLES.len())]
        ),
        4 => format!("DELETE FROM books WHERE id = {book}"),
        5 => format!(
            "INSERT INTO notes (body, book_id) SELECT 'note {}', id FROM books WHERE id = {book}",
            rng.below(100)
        ),
        _ => format!(
            "INSERT INTO settings (key, value) VALUES ('theme', '{}') \
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            ["light", "dark", "sepia"][rng.below(3)]
        ),
    }
}

async fn run(seed: u64, n: usize, len: usize) -> Played {
    let server = TestServer::new();
    let mut devices = devices(&server, n).await;
    let keys = devices[0].credentials.library().clone();
    let schedule = Schedule::draw(seed, n, len);
    let played = play(
        &schedule,
        &server,
        &mut Writes {
            devices: &mut devices,
            write,
        },
    )
    .await
    .unwrap_or_else(|failed| panic!("{failed}\n{schedule}"));
    assert_settled(&mut devices, &server, &keys).await;
    played
}

/// Three devices converge, with nothing left over, on every seed's writes, syncs and faults, and
/// with devices going away in the middle of a sync and coming back after the others settled.
#[tokio::test]
async fn devices_settle_and_converge_on_every_seed() {
    let (mut failed, mut away) = (0, 0);
    for seed in 0..24 {
        let played = run(seed, 3, 40).await;
        failed += played.failed.len();
        away += played.away;
    }
    assert!(failed > 0, "no fault ever failed a sync");
    assert!(away > 0, "no device ever went away in the middle of a sync");
}

/// A schedule is a function of its seed, and over a few seeds holds every kind of step and fault.
#[test]
fn a_schedule_is_drawn_from_its_seed_and_holds_every_fault() {
    assert_eq!(Schedule::draw(3, 3, 64), Schedule::draw(3, 3, 64));
    assert_ne!(Schedule::draw(3, 3, 64), Schedule::draw(4, 3, 64));
    let mut kinds = BTreeSet::new();
    let mut replicas = BTreeSet::new();
    for seed in 0..8 {
        for step in Schedule::draw(seed, 3, 64).steps {
            let (replica, kind) = match step {
                Step::Write(r) => (r, "write"),
                Step::Sync(r) => (r, "sync"),
                Step::Faulty(r, Fault::Drop { .. }) => (r, "drop"),
                Step::Faulty(r, Fault::ResetAfter { .. }) => (r, "reset"),
                Step::Faulty(r, Fault::StoredTwice) => (r, "stored twice"),
                Step::Faulty(r, Fault::Lag { .. }) => (r, "lag"),
                Step::Faulty(r, Fault::SmallPages) => (r, "small pages"),
                Step::Away { replica, .. } => (replica, "away"),
                Step::Back(r) => (r, "back"),
                _ => (0, "other"),
            };
            kinds.insert(kind);
            replicas.insert(replica);
        }
    }
    assert_eq!(
        kinds.into_iter().collect::<Vec<_>>(),
        [
            "away",
            "back",
            "drop",
            "lag",
            "reset",
            "small pages",
            "stored twice",
            "sync",
            "write"
        ]
    );
    assert_eq!(replicas.into_iter().collect::<Vec<_>>(), [0, 1, 2]);
}

fn middlemarch(_: usize, _: &mut Rng) -> String {
    "INSERT INTO books (title) VALUES ('Middlemarch')".to_owned()
}

/// Devices that never collect their writes.
struct Forgetful<'a>(Writes<'a, fn(usize, &mut Rng) -> String>);

impl Replicas for Forgetful<'_> {
    type Error = Error;

    fn count(&self) -> usize {
        self.0.count()
    }

    async fn write(&mut self, replica: usize, rng: &mut Rng) -> Result<(), Error> {
        self.0.write(replica, rng).await
    }

    async fn sync(&mut self, _: usize, _: &TestServer) -> Result<bool, Error> {
        Ok(false)
    }
}

/// What a replica that never sent its writes holds is left over, and the harness says so.
#[tokio::test]
async fn writes_never_sent_are_left_over() {
    let server = TestServer::new();
    let mut devices = devices(&server, 2).await;
    let schedule = Schedule {
        seed: 1,
        steps: vec![Step::Write(0), Step::Write(0)],
    };
    let played = play(
        &schedule,
        &server,
        &mut Forgetful(Writes {
            devices: &mut devices,
            write: middlemarch,
        }),
    )
    .await
    .unwrap();
    assert_eq!(played.passes, 1);
    let d = &mut devices[0];
    let left = left_over(&mut d.conn, &d.replica).await.unwrap();
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(
        left.iter().all(|l| l.starts_with("uncollected: books")),
        "{left:?}"
    );
}

/// A sync with no fault armed that fails stops the run, at its step.
#[tokio::test]
async fn a_sync_that_fails_unarmed_stops_the_run() {
    let server = TestServer::new();
    let mut devices = devices(&server, 2).await;
    server.refuse_appends(Some(ErrorCode::Internal));
    let schedule = Schedule {
        seed: 1,
        steps: vec![Step::Write(1), Step::Sync(0), Step::Sync(1)],
    };
    let failed = play(
        &schedule,
        &server,
        &mut Writes {
            devices: &mut devices,
            write: middlemarch,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(failed, Failed::Sync { step: 2, .. }), "{failed}");
}

#[test]
fn a_deferred_send_needs_another_pass_without_moving_changes() {
    use fongo_sync_testkit::seeded::{moved, needs_another_pass};

    let mut report = fongo_sync_client::SyncReport::default();
    assert!(!needs_another_pass(&report));
    report.sending_elsewhere = true;
    assert!(!moved(&report));
    assert!(needs_another_pass(&report));
}

/// An empty first round can still leave a later page with a real edit.
#[tokio::test]
async fn settling_reads_past_a_round_of_refused_envelopes() {
    let server = TestServer::new();
    let mut replicas = devices(&server, 3).await;
    server.page_batches(1);
    // One sync reads at most 1,000 pages. The sender reads this prefix
    // before appending a book, while both other devices are offline.
    for _ in 0..1_000 {
        server.append_raw(&[0; 8]);
    }
    let sender = &mut replicas[0];
    sender.sync(&server).await.unwrap();
    sender
        .execute("INSERT INTO books (title) VALUES ('Emma')")
        .await
        .unwrap();
    assert!(sender.sync(&server).await.unwrap().sent > 0);

    let rounds = fongo_sync_testkit::settle(&mut replicas[1..2], &server)
        .await
        .unwrap();
    let schedule = Schedule {
        seed: 0,
        steps: vec![],
    };
    let played = play(
        &schedule,
        &server,
        &mut Writes {
            devices: &mut replicas[2..],
            write,
        },
    )
    .await
    .unwrap();
    assert!(
        rounds >= 3 && played.passes >= 3,
        "{rounds} rounds, {} passes",
        played.passes
    );
    let rows = fongo_sync_testkit::assert_converged(&mut replicas).await;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].contains("title='Emma'"));
}

/// A device reading one envelope per page can need more than sixteen
/// syncs just to read the backlog it started with.
#[tokio::test]
async fn a_long_log_keeps_settling_while_the_device_reads_on() {
    let server = TestServer::new();
    let mut pair = devices(&server, 2).await;
    server.page_batches(1);
    server.append_raw(&[0; 8]);
    server.repeat_last(16_000);
    let passes = fongo_sync_testkit::settle(&mut pair[..1], &server)
        .await
        .unwrap();
    assert!(passes > 16);
    let played = play(
        &Schedule {
            seed: 0,
            steps: vec![],
        },
        &server,
        &mut Writes {
            devices: &mut pair[1..],
            write,
        },
    )
    .await
    .unwrap();
    assert_eq!(played.passes, passes);
    for device in &mut pair {
        let seq = fongo_sync_client::cursor(&mut device.conn, device.credentials.library_id())
            .await
            .unwrap();
        assert_eq!(seq, 16_001);
    }
}
