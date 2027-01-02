//! A server put back to an older copy of all it stored, as from a backup: its log, its devices, its
//! files with what was claimed, retired and settled, and the nonces used. One short history is
//! played to each of its steps and the server put back to each step before, and what the devices
//! then do is asked for what nobody may lose unseen: every edit, the file, and a removal.

#[allow(dead_code)]
mod support;

use std::collections::BTreeSet;

use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::sqlite::{Collection, Fetch, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, FileRefusal, FileStatus, Standing, SyncReport, create_library, cursor,
    fetch, file_status, join_library, join_library_with, list_devices, may_drop, remove_device,
    resend_all, sync, upload,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, SqliteConnection};
use support::blobs::DAY;
use support::store::MemStore;
use support::{Server, Snapshot, now};

const BYTES: &[u8] = b"the text of the first book";

struct Dev {
    conn: SqliteConnection,
    replica: Replica,
    credentials: Credentials,
    store: MemStore,
    /// The faults of the log it was told of, each of which it resolved by sending all again.
    faults: usize,
    /// The files its uploads counted as set aside.
    parked: usize,
}

impl Dev {
    async fn new(credentials: Credentials) -> Dev {
        let mut conn = SqliteConnectOptions::new()
            .filename(":memory:")
            .connect()
            .await
            .unwrap();
        sqlx::query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, text BLOB)")
            .execute(&mut conn)
            .await
            .unwrap();
        let books = Collection::minted("books", "books", "id")
            .field("title")
            .file_fetched("text", Fetch::OnDemand);
        let replica = Replica::new(Registry::new(vec![books]).unwrap());
        replica.install(&mut conn).await.unwrap();
        Dev {
            conn,
            replica,
            credentials,
            store: MemStore::new(),
            faults: 0,
            parked: 0,
        }
    }

    async fn joined(server: &Server, to: &Credentials) -> Dev {
        let joined = join_library(server, &to.recovery_code(), || server.time()).await;
        Dev::new(joined.unwrap()).await
    }

    async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        let clock = || server.time();
        sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            clock,
        )
        .await
    }

    async fn book(&mut self, title: &str, text: Option<FileRef>) {
        sqlx::query("INSERT INTO books (title, text) VALUES (?, ?)")
            .bind(title)
            .bind(text.map(|file| file.encode()))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    /// Each title, and whether its book names the file.
    async fn books(&mut self) -> Vec<(String, bool)> {
        sqlx::query_as("SELECT title, text IS NOT NULL FROM books ORDER BY title")
            .fetch_all(&mut self.conn)
            .await
            .unwrap()
    }

    async fn upload(&mut self, server: &Server) {
        let clock = || server.time();
        let (conn, replica) = (&mut self.conn, &self.replica);
        let report = upload(
            conn,
            replica,
            server,
            &self.credentials,
            &self.store,
            clock,
            9,
        );
        self.parked += report.await.unwrap().parked;
    }

    async fn may_drop(&mut self, server: &Server, file: FileRef) -> bool {
        let (clock, hashes) = (|| server.time(), [file.hash]);
        let (conn, replica) = (&mut self.conn, &self.replica);
        let asked = may_drop(conn, replica, server, &self.credentials, clock, &hashes);
        asked.await.unwrap() == [true]
    }

    /// Whether this device holds `file` once it has asked for it.
    async fn reads(&mut self, server: &Server, file: FileRef) -> bool {
        let clock = || server.time();
        let (conn, replica) = (&mut self.conn, &self.replica);
        let _ = fetch(
            conn,
            replica,
            server,
            &self.credentials,
            &self.store,
            clock,
            file,
        )
        .await;
        self.store.holds(&file)
    }

    /// Whether this device says of `file` that the server lacks it and it has no copy to send: as of
    /// one it found nowhere, or as of one it sent the name of, again once it resolved a fault.
    async fn says_lost(&mut self, file: FileRef) -> bool {
        let library = self.credentials.library_id();
        let status = file_status(&mut self.conn, library, &[file]).await.unwrap();
        matches!(
            status[..],
            [FileStatus::ToUpload {
                refused: Some(FileRefusal::NotOnServer | FileRefusal::NotHeld),
            }]
        )
    }

    /// Syncs until nothing is left to read or send, as an application does that resolves each fault
    /// it is told of by [`resend_all`], and comes back with its stored credentials where the server
    /// does not know it. False where the server says that it removed this device.
    async fn recover(&mut self, server: &Server) -> bool {
        for _ in 0..10 {
            match self.sync(server).await {
                Ok(report) if report.sent == 0 && report.received == 0 => return true,
                Ok(_) => {}
                Err(Error::LogFault(_)) => {
                    self.faults += 1;
                    let library = self.credentials.library_id();
                    resend_all(&mut self.conn, &self.replica, library)
                        .await
                        .unwrap();
                }
                Err(error) => match error.standing() {
                    Some(Standing::NotAMember) => {
                        join_library_with(server, &self.credentials, || server.time())
                            .await
                            .unwrap();
                    }
                    Some(Standing::DeviceRemoved) => return false,
                    _ => panic!("{error:?}"),
                },
            }
        }
        panic!("the device never came to rest");
    }
}

/// What happens in the history, in order: `a` made the library.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// `b` joins.
    Join,
    /// `a` writes the book "one", which names the file, and sends it.
    Name,
    /// `a` uploads the file.
    Upload,
    /// `a` lets go of its copy, as it may: the server holds the only one.
    Evict,
    /// `b` reads the log.
    Read,
    /// `b` writes "two" and sends it.
    Edit,
    /// `a` reads the log, and both settle.
    Settle,
    /// `a` clears the file from "one" and sends that; once both have settled, it retires the file.
    GiveUp,
    /// `b` writes "three", which names the file again, and sends it.
    NameAgain,
    /// `a` reads the log and writes "four", and both settle.
    EditLast,
    /// `a` removes `b`.
    Remove,
}

const STEPS: [Step; 11] = [
    Step::Join,
    Step::Name,
    Step::Upload,
    Step::Evict,
    Step::Read,
    Step::Edit,
    Step::Settle,
    Step::GiveUp,
    Step::NameAgain,
    Step::EditLast,
    Step::Remove,
];

/// How many of [`STEPS`] are over once `step` is.
fn after(step: Step) -> usize {
    step as usize + 1
}

/// The history played to some step, with all the server stored after each number of steps.
struct Played {
    server: Server,
    devs: Vec<Dev>,
    file: FileRef,
    stored: Vec<Snapshot>,
}

async fn play(steps: usize, read_have: bool) -> Played {
    let server = Server::new();
    server.set_blobs(true);
    server.with(|s| {
        s.caps.device_removal = true;
        s.caps.read_have = read_have;
        s.caps.blob_wait_days = Some(1);
    });
    let made = create_library(&server, now).await.unwrap();
    let mut played = Played {
        stored: vec![server.snapshot()],
        server,
        devs: vec![Dev::new(made).await],
        file: FileRef::of(BYTES),
    };
    for step in &STEPS[..steps] {
        played.step(*step).await;
        played.stored.push(played.server.snapshot());
    }
    played
}

impl Played {
    async fn step(&mut self, step: Step) {
        let (server, file) = (&self.server, self.file);
        if step == Step::Join {
            let b = Dev::joined(server, &self.devs[0].credentials).await;
            self.devs.push(b);
            return;
        }
        let [a, b] = &mut self.devs[..] else {
            panic!("two devices")
        };
        match step {
            Step::Join => unreachable!(),
            Step::Name => {
                a.store.put(BYTES);
                a.book("one", Some(file)).await;
                a.sync(server).await.unwrap();
            }
            Step::Upload => a.upload(server).await,
            Step::Evict => {
                assert!(a.may_drop(server, file).await);
                a.store.evict(&file);
            }
            Step::Read => drop(b.sync(server).await.unwrap()),
            Step::Edit => {
                b.book("two", None).await;
                b.sync(server).await.unwrap();
            }
            Step::Settle => settle(server, a, b).await,
            Step::GiveUp => {
                sqlx::query("UPDATE books SET text = NULL")
                    .execute(&mut a.conn)
                    .await
                    .unwrap();
                settle(server, a, b).await;
                let library = a.credentials.library_id();
                assert_eq!(server.files(library).retirements.len(), 1);
            }
            Step::NameAgain => {
                b.book("three", Some(file)).await;
                b.sync(server).await.unwrap();
            }
            Step::EditLast => {
                a.book("four", None).await;
                settle(server, a, b).await;
            }
            Step::Remove => {
                let b = b.credentials.device_id();
                remove_device(server, &a.credentials, b, || server.time())
                    .await
                    .unwrap();
            }
        }
    }

    /// Puts the server back to what it stored after `steps`, and lets the devices come back to it,
    /// each day for four days. Where `late`, the server deletes what it may after two days and
    /// before any of them does.
    async fn restore(&mut self, steps: usize, late: bool) {
        let library = self.devs[0].credentials.library_id();
        self.server.restore(&self.stored[steps]);
        if late {
            self.server.advance(2 * DAY);
            self.server.sweep(library);
        }
        for _ in 0..4 {
            for dev in &mut self.devs {
                if dev.recover(&self.server).await {
                    dev.upload(&self.server).await;
                }
            }
            self.server.advance(DAY);
            self.server.sweep(library);
        }
    }

    /// Whether a device that joins now, which is returned, or one there was has the file or gets it.
    async fn joiner(&mut self) -> (Dev, bool) {
        let mut joiner = Dev::joined(&self.server, &self.devs[0].credentials).await;
        joiner.recover(&self.server).await;
        let held = self.devs.iter().any(|dev| dev.store.holds(&self.file));
        let read = joiner.reads(&self.server, self.file).await;
        (joiner, held || read)
    }

    /// Whether a device was told, by its daily uploads and then by the file's status, that the file
    /// is nowhere.
    async fn told_lost(&mut self) -> bool {
        let mut told = false;
        for dev in &mut self.devs {
            told |= dev.parked > 0 && dev.says_lost(self.file).await;
        }
        told
    }
}

/// Syncs both until each has read what the other sent and reported how far it settled.
async fn settle(server: &Server, a: &mut Dev, b: &mut Dev) {
    for _ in 0..3 {
        a.sync(server).await.unwrap();
        b.sync(server).await.unwrap();
    }
}

/// The books there are after the first `steps`, each with whether it names the file.
fn books_after(steps: usize) -> Vec<(String, bool)> {
    let mut books = BTreeSet::new();
    for (step, title, names) in [
        (Step::Name, "one", steps < after(Step::GiveUp)),
        (Step::Edit, "two", false),
        (Step::NameAgain, "three", true),
        (Step::EditLast, "four", false),
    ] {
        if steps >= after(step) {
            books.insert((title.to_owned(), names));
        }
    }
    books.into_iter().collect()
}

/// Whichever step the server is put back to, each device that had read an envelope it lost is told of a
/// fault, once it has come back where the server no longer knows it; once they resolved it, a
/// device that joins reads every edit. So too of the file: it can be read, or a device that names
/// it says that it is nowhere.
#[tokio::test]
async fn a_server_put_back_to_any_step_gets_every_edit_again_and_a_lost_file_is_reported() {
    let (mut faults, mut lost) = (0, BTreeSet::new());
    for end in 1..=STEPS.len() {
        for back in 0..end {
            // Only where a file is retired is there one the server may delete.
            for late in [false, true] {
                if late && back < after(Step::GiveUp) {
                    continue;
                }
                let read_have = (end + back) % 2 == 0;
                let case = format!("{:?} put back to {back}, late: {late}", STEPS[end - 1]);
                let mut played = play(end, read_have).await;
                let library = played.devs[0].credentials.library_id();
                let mut read = Vec::new();
                for dev in &mut played.devs {
                    read.push(cursor(&mut dev.conn, library).await.unwrap());
                }
                played.restore(back, late).await;
                let left = played.stored[back].log_len(library) as u64;
                for (n, (dev, read)) in played.devs.iter().zip(read).enumerate() {
                    assert!(read <= left || dev.faults > 0, "{case}: {n} was not told");
                    faults += dev.faults;
                }

                let (mut joiner, there) = played.joiner().await;
                assert_eq!(joiner.books().await, books_after(end), "{case}");
                let named = books_after(end).iter().any(|(_, names)| *names);
                if named && !there {
                    assert!(played.told_lost().await, "{case}: the file is gone unseen");
                    lost.insert((end, back));
                }
            }
        }
    }
    assert!(faults > 50, "{faults}");
    // Put back to before the upload once the copy was let go of, and to where the file was retired
    // once it was named again.
    assert!(lost.contains(&(after(Step::Evict), after(Step::Name))));
    assert!(lost.contains(&(after(Step::NameAgain), after(Step::GiveUp))));
}

/// A device the restored server lists again as not removed syncs as before, and what it writes
/// reaches the others. The list shows it, and removing it again refuses it again.
#[tokio::test]
async fn a_removal_the_server_lost_shows_in_the_list_and_can_be_made_again() {
    for back in after(Step::Join)..after(Step::Remove) {
        let mut played = play(STEPS.len(), false).await;
        assert!(!played.devs[1].recover(&played.server).await);
        played.restore(back, false).await;
        let server = &played.server;
        let [a, b] = &mut played.devs[..] else {
            panic!("two devices")
        };
        b.book("five", None).await;
        assert!(b.recover(server).await, "{back}");
        assert!(a.recover(server).await);
        let titles: Vec<String> = a.books().await.into_iter().map(|(t, _)| t).collect();
        assert_eq!(titles, ["five", "four", "one", "three", "two"], "{back}");

        let clock = || server.time();
        let listed = list_devices(server, &a.credentials, clock).await.unwrap();
        assert_eq!(listed.live().count(), 2, "{back}");
        let id = b.credentials.device_id();
        remove_device(server, &a.credentials, id, clock)
            .await
            .unwrap();
        assert!(!b.recover(server).await, "{back}");
    }
}

/// A device whose removal the server lost is refused, or the device that removed it is told that the
/// server is not what it was.
#[tokio::test]
#[ignore = "known loss: a removal the server lost, with no envelope, is not reported to the device that made it"]
async fn a_removal_the_server_lost_is_reported_or_still_holds() {
    let mut unseen = Vec::new();
    for back in after(Step::Join)..after(Step::Remove) {
        let mut played = play(STEPS.len(), false).await;
        played.restore(back, false).await;
        let back_in = played.devs[1].recover(&played.server).await;
        if back_in && played.devs[0].faults == 0 {
            unseen.push(STEPS[back - 1]);
        }
    }
    assert!(
        unseen.is_empty(),
        "the removed device syncs again and the one that removed it was told nothing, with the \
         server put back to after: {unseen:?}"
    );
}

/// A server put back to a copy of its records that lists a file as complete whose bytes are gone by
/// now: where no device holds the file, one that names it is told so by its daily look, as it is of
/// a file the records lack.
#[tokio::test]
#[ignore = "known loss: a file whose bytes the restored records name and the server lacks is reported only to who fetches it"]
async fn a_file_the_restored_records_name_without_its_bytes_is_reported() {
    let mut unseen = Vec::new();
    for end in after(Step::Upload)..=STEPS.len() {
        for back in after(Step::Upload)..=end {
            let mut played = play(end, false).await;
            let a = &played.devs[0].credentials;
            let library = a.library_id();
            let id = a.library().file_name_key().blob_id(&played.file.hash);
            played.server.restore(&played.stored[back]);
            played.server.lose_chunk(library, id, 0);
            played.stored[back] = played.server.snapshot();
            played.restore(back, false).await;
            let (mut joiner, there) = played.joiner().await;
            assert_eq!(joiner.books().await, books_after(end), "{end} {back}");
            let named = books_after(end).iter().any(|(_, names)| *names);
            if named && !there && !played.told_lost().await {
                unseen.push((STEPS[end - 1], STEPS[back - 1]));
            }
        }
    }
    assert!(
        unseen.is_empty(),
        "no device holds the file nor can fetch it, and none was told; the last step, and the one \
         the server was put back to: {unseen:#?}"
    );
}
