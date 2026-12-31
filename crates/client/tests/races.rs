//! Downloads of one file by two runs on one database, and runs that stall, crash or are dropped
//! at each step: no run writes another's partial file, a run that lost its file accepts nothing,
//! and the store never takes bytes that were not checked whole against the reference.

#[allow(dead_code)]
mod support;

#[cfg(unix)]
#[path = "races/restart.rs"]
mod restart;

use std::ffi::c_int;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fongo_sync_client::protocol::{BlobId, FILE_CHUNK_LEN, FileRef};
use fongo_sync_client::sqlite::{Collection, Fetch, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, FileStatus, Method, PartialToken, SyncReport, TransferReport,
    create_library, download, fetch, file_status, join_library, note_files, sync, upload,
};
use libsqlite3_sys as ffi;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::blobs::DAY;
use support::store::{MemStore, Step};
use support::{Server, now};
use tokio::sync::Notify;

const SCHEMA: &str =
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB, text BLOB)";

/// Past a run's lease on a file.
const STALL: u64 = 11 * 60;

/// Books with a cover fetched as it appears and a text fetched on demand.
fn registry() -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .file_fetched("cover", Fetch::Automatic)
            .file_fetched("text", Fetch::OnDemand),
    ])
    .unwrap()
}

async fn connect(path: &str) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap()
}

/// One device: two connections to one database, sharing one store.
struct Dev {
    path: String,
    conn: SqliteConnection,
    other: SqliteConnection,
    replica: Replica,
    credentials: Credentials,
    store: MemStore,
}

impl Dev {
    async fn at(path: &str, credentials: Credentials) -> Dev {
        let mut conn = connect(path).await;
        sqlx::query(SCHEMA).execute(&mut conn).await.unwrap();
        let replica = Replica::new(registry());
        replica.install(&mut conn).await.unwrap();
        Dev {
            path: path.to_string(),
            conn,
            other: connect(path).await,
            replica,
            credentials,
            store: MemStore::new(),
        }
    }

    async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            || server.time(),
        )
        .await
    }

    async fn upload(&mut self, server: &Server) -> Result<TransferReport, Error> {
        upload(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            100,
        )
        .await
    }

    /// The partial token `file`'s download row names, read on the second connection.
    async fn token(&mut self, file: &FileRef) -> Option<Vec<u8>> {
        sqlx::query_scalar("SELECT partial FROM fongo_client_downloads WHERE hash = ? AND size = ?")
            .bind(&file.hash.0[..])
            .bind(file.size as i64)
            .fetch_optional(&mut self.other)
            .await
            .unwrap()
            .flatten()
    }

    async fn status(&mut self, file: &FileRef) -> FileStatus {
        let library = self.credentials.library_id();
        file_status(&mut self.other, library, &[*file])
            .await
            .unwrap()[0]
    }

    /// Every token the store was asked to accept for `file`.
    fn accept_calls(&self, file: &FileRef) -> Vec<PartialToken> {
        self.store.with(|s| {
            s.accept_calls
                .iter()
                .filter(|(f, _)| f == file)
                .map(|(_, t)| *t)
                .collect()
        })
    }

    /// Asserts that the store took `file` exactly once, with its bytes, that no partial file was
    /// written through two handles, and that no partial file is left.
    fn holds_only_verified(&self, file: &FileRef, data: &[u8]) {
        self.store.with(|s| {
            let taken: Vec<bool> = s
                .accepted
                .iter()
                .map(|(f, b)| f == file && b == data)
                .collect();
            assert_eq!(taken, [true], "taken: {} times", s.accepted.len());
            assert_eq!(s.shared_writes, 0, "a partial file was written by two runs");
        });
        assert_eq!(self.store.get(file).as_deref(), Some(data));
        assert_eq!(self.store.partials_of(file), [], "a partial file was left");
    }
}

/// A download run on the device's first connection.
fn run_download<'a>(
    dev: &'a mut Dev,
    server: &'a Server,
) -> impl Future<Output = Result<TransferReport, Error>> + 'a {
    download(
        &mut dev.conn,
        &dev.replica,
        server,
        &dev.credentials,
        &dev.store,
        || server.time(),
        10,
    )
}

/// A fetch on the device's second connection.
async fn fetch_other(
    other: &mut SqliteConnection,
    store: &MemStore,
    credentials: &Credentials,
    server: &Server,
    file: FileRef,
) -> Result<FileStatus, Error> {
    let replica = Replica::new(registry());
    fetch(
        other,
        &replica,
        server,
        credentials,
        store,
        || server.time(),
        file,
    )
    .await
}

fn bytes(n: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i as u8).wrapping_mul(29) ^ n).collect()
}

/// A device that wrote an automatic file of `len` bytes and uploaded it, and a device on a
/// database file that has synced its reference, walked its references and not downloaded it.
async fn scene(name: &str, len: usize) -> (Server, Dev, FileRef, Vec<u8>) {
    scene_in(&support::scratch(name), name.len() as u8, len).await
}

async fn scene_in(dir: &std::path::Path, seed: u8, len: usize) -> (Server, Dev, FileRef, Vec<u8>) {
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut a = Dev::at(dir.join("a.db").to_str().unwrap(), made).await;
    let mut b = Dev::at(dir.join("b.db").to_str().unwrap(), joined).await;
    let data = bytes(seed, len);
    let file = a.store.put(&data);
    sqlx::query("INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)")
        .bind(file.encode())
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    // The first transfer walks the state's references into the queues: done here, so that the
    // runs below queue nothing again.
    b.upload(&server).await.unwrap();
    (server, b, file, data)
}

const ONE_CHUNK: usize = 3_000;
const TWO_CHUNKS: usize = FILE_CHUNK_LEN + 500;

fn chunk_gets(server: &Server, from: usize) -> usize {
    server.with(|s| {
        s.requests[from..]
            .iter()
            .filter(|(m, t)| *m == Method::Get && t.contains("/chunks/"))
            .count()
    })
}

/// A run that finds another run downloading the file leaves it to that run: a fetch beside a
/// download, either one first, returns at once saying another run has it, a download run passes
/// it by, and the file is taken once.
#[tokio::test]
async fn a_second_run_leaves_a_file_another_run_is_downloading() {
    for fetch_first in [false, true] {
        let (server, mut b, file, data) = scene("busy", ONE_CHUNK).await;
        let hold = server.hold_if(
            |r| r.method == Method::Get && r.target.ends_with("/chunks/0"),
            false,
        );
        let replica = Replica::new(registry());
        let ran = download(
            &mut b.conn,
            &replica,
            &server,
            &b.credentials,
            &b.store,
            || server.time(),
            10,
        );
        let asked = fetch_other(&mut b.other, &b.store, &b.credentials, &server, file);
        if fetch_first {
            let (asked, ran) = tokio::join!(asked, async {
                hold.reached().await;
                let ran = ran.await;
                hold.release();
                ran
            });
            assert_eq!(asked.unwrap(), FileStatus::Idle);
            assert_eq!(ran.unwrap().done, 0);
        } else {
            let (ran, asked) = tokio::join!(ran, async {
                hold.reached().await;
                let asked = asked.await;
                hold.release();
                asked
            });
            assert_eq!(ran.unwrap().done, 1);
            let busy = FileStatus::Downloading {
                chunks_done: 0,
                chunks: 1,
            };
            assert_eq!(asked.unwrap(), busy);
        }
        b.holds_only_verified(&file, &data);
        // A fetch during the run queued the file again: the next run finds it held.
        run_download(&mut b, &server).await.unwrap();
        assert_eq!(b.status(&file).await, FileStatus::Idle);
    }
}

/// A run that stalls past its lease after reading its partial file through and checking it, and
/// before it marks the row, while another run takes the file over: whether the other run is
/// still downloading or has finished when the stalled run comes back, the stalled run finds the
/// row naming another token, discards its partial file and asks the store to accept nothing.
/// The other run never touches the stalled run's partial file. One chunk and two.
#[tokio::test]
async fn a_run_stalled_past_its_lease_before_its_mark_accepts_nothing() {
    for len in [ONE_CHUNK, TWO_CHUNKS] {
        for other_done in [false, true] {
            let (server, mut b, file, data) = scene("stall-check", len).await;
            let checked = b.store.gate(Step::ReadToEnd);
            let last = (len / FILE_CHUNK_LEN) as u64;
            let replica = Replica::new(registry());
            let ran = download(
                &mut b.conn,
                &replica,
                &server,
                &b.credentials,
                &b.store,
                || server.time(),
                10,
            );
            let (store, credentials) = (b.store.clone(), b.credentials.clone());
            let other = &mut b.other;
            let stalled_done = Notify::new();
            let ran = async {
                let ran = ran.await;
                stalled_done.notify_one();
                ran
            };
            let meanwhile = async {
                checked.reached().await;
                let stalled: Vec<u8> =
                    sqlx::query_scalar("SELECT partial FROM fongo_client_downloads")
                        .fetch_one(&mut *other)
                        .await
                        .unwrap();
                server.advance(STALL);
                let taken = if other_done {
                    let status = fetch_other(other, &store, &credentials, &server, file).await;
                    assert_eq!(status.unwrap(), FileStatus::Idle);
                    checked.release();
                    None
                } else {
                    let hold = server.hold_if(
                        move |r| {
                            r.method == Method::Get
                                && r.target.ends_with(&format!("/chunks/{last}"))
                        },
                        false,
                    );
                    let asked = fetch_other(other, &store, &credentials, &server, file);
                    let (status, ()) = tokio::join!(asked, async {
                        hold.reached().await;
                        // The taking run waits for its last chunk, its partial file not whole.
                        checked.release();
                        stalled_done.notified().await;
                        hold.release();
                    });
                    Some(status)
                };
                (stalled, taken)
            };
            let (ran, (stalled, taken)) = tokio::join!(ran, meanwhile);
            let ran = ran.unwrap();
            assert_eq!(
                ran.done, 0,
                "{len} {other_done}: the stalled run took the file"
            );
            if let Some(status) = taken {
                assert_eq!(status.unwrap(), FileStatus::Idle);
            }
            let calls = b.accept_calls(&file);
            assert!(
                calls.iter().all(|t| t.as_bytes()[..] != stalled[..]),
                "{len} {other_done}: the stalled run asked the store to accept its file"
            );
            assert_eq!(calls.len(), 1);
            b.holds_only_verified(&file, &data);
        }
    }
}

/// A run that stalls past its lease after marking the row, waiting in the store's accept, while
/// another run takes the row up: the other run reads the marked partial file through, finds it
/// whole and accepts it, and the stalled run's accept then finds the file held. The store takes
/// the file once, the one partial file both name, which only the stalled run wrote.
#[tokio::test]
async fn a_run_stalled_past_its_lease_in_accept_leaves_the_file_to_the_next() {
    for len in [ONE_CHUNK, TWO_CHUNKS] {
        let (server, mut b, file, data) = scene("stall-accept", len).await;
        let accepting = b.store.gate(Step::Accept);
        let replica = Replica::new(registry());
        let ran = download(
            &mut b.conn,
            &replica,
            &server,
            &b.credentials,
            &b.store,
            || server.time(),
            10,
        );
        let (store, credentials) = (b.store.clone(), b.credentials.clone());
        let other = &mut b.other;
        let meanwhile = async {
            accepting.reached().await;
            server.advance(STALL);
            let status = fetch_other(other, &store, &credentials, &server, file).await;
            accepting.release();
            status
        };
        let (ran, status) = tokio::join!(ran, meanwhile);
        assert_eq!(status.unwrap(), FileStatus::Idle);
        assert_eq!(ran.unwrap().done, 1);
        let calls = b.accept_calls(&file);
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1], "both accepted the one marked token");
        b.holds_only_verified(&file, &data);
    }
}

/// A run dropped after marking the row and before the store accepts, as in a crash: the row
/// stays marked and held until the lease runs out, and the next run then accepts the marked
/// partial file after reading it through. One dropped after the store accepted and before the
/// row is forgotten leaves a file held, and the next run past the lease forgets the row.
#[tokio::test]
async fn a_run_dropped_around_the_accept_is_finished_by_the_next() {
    for len in [ONE_CHUNK, TWO_CHUNKS] {
        for step in [Step::Accept, Step::Accepted] {
            let (server, mut b, file, data) = scene("drop-accept", len).await;
            let gate = b.store.gate(step);
            tokio::select! {
                _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
                () = gate.reached() => {}
            }
            b.store.crash(false);
            let before = server.with(|s| s.requests.len());
            let report = run_download(&mut b, &server).await.unwrap();
            assert_eq!(report.done, 0, "the row is held until the lease runs out");
            server.advance(STALL);
            assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
            assert_eq!(chunk_gets(&server, before), 0, "nothing fetched again");
            b.holds_only_verified(&file, &data);
            assert_eq!(b.status(&file).await, FileStatus::Idle);
            assert_eq!(b.token(&file).await, None);
        }
    }
}

/// A late acknowledgement of publication must not clear the lease or
/// row of a recovery that already took over and needs to retry.
#[tokio::test]
async fn late_publication_keeps_the_recovery_lease_and_retry() {
    for renewed in [false, true] {
        let (server, mut b, file, data) = scene("late-publish", ONE_CHUNK).await;
        let library = b.credentials.library_id();
        let published = b.store.gate(Step::Accepted);
        let mut first = Box::pin(download(
            &mut b.conn,
            &b.replica,
            &server,
            &b.credentials,
            &b.store,
            || server.time(),
            1,
        ));
        tokio::select! {
            result = &mut first => panic!("download did not publish: {result:?}"),
            () = published.reached() => {}
        }
        assert!(b.store.holds(&file));
        b.store.evict(&file);
        server.advance(STALL);
        if renewed {
            let mut again = fongo_sync_client::sqlite::FileChanges::default();
            again.automatic.push(file);
            note_files(&mut b.other, library, &again, server.time())
                .await
                .unwrap();
        }
        let opening = b.store.gate(Step::Open);
        b.store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
        let mut recovery = Box::pin(fongo_sync_client::finish_download(
            &mut b.other,
            &b.replica,
            library,
            &b.store,
            || server.time(),
            file,
        ));
        tokio::select! {
            result = &mut recovery => panic!("recovery did not open: {result:?}"),
            () = opening.reached() => {}
        }
        published.release();
        first.await.unwrap();
        let held: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM fongo_client_downloads
             WHERE accepting = 1 AND lease_owner IS NOT NULL AND partial IS NOT NULL)",
        )
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
        assert!(held, "late publication cleared recovery, renewed={renewed}");
        opening.release();
        assert!(matches!(
            recovery.await.unwrap(),
            FileStatus::ToDownload { chunks_done: 0, .. }
        ));
        assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
        assert_eq!(b.store.get(&file), Some(data));
        assert_eq!(b.status(&file).await, FileStatus::Idle);
        assert!(b.store.partials_of(&file).is_empty());
    }
}

/// A marked file must still be wanted and owned after recovery reads it through.
#[tokio::test]
async fn marked_recovery_rechecks_the_reference_and_lease_after_verification() {
    for takeover in [false, true] {
        let (server, mut b, file, data) = scene("recheck-mark", ONE_CHUNK).await;
        let gate = b.store.gate(Step::Accept);
        tokio::select! {
            _ = run_download(&mut b, &server) => panic!("download did not reach acceptance"),
            () = gate.reached() => {}
        }
        b.store.crash(false);
        server.advance(STALL);
        let checked = b.store.gate(Step::ReadToEnd);
        let finish = |conn| {
            fongo_sync_client::finish_download(
                conn,
                &b.replica,
                b.credentials.library_id(),
                &b.store,
                || server.time(),
                file,
            )
        };
        let mut first = Box::pin(finish(&mut b.conn));
        tokio::select! {
            result = &mut first => panic!("recovery did not read the file: {result:?}"),
            () = checked.reached() => {}
        }
        if takeover {
            server.advance(STALL);
            let accepting = b.store.gate(Step::Accept);
            let mut second = Box::pin(finish(&mut b.other));
            tokio::select! {
                result = &mut second => panic!("replacement did not reach acceptance: {result:?}"),
                () = accepting.reached() => {}
            }
            checked.release();
            first.await.unwrap();
            assert!(!b.store.holds(&file));
            accepting.release();
            assert_eq!(second.await.unwrap(), FileStatus::Idle);
            b.holds_only_verified(&file, &data);
            assert_eq!(b.accept_calls(&file).len(), 1);
        } else {
            sqlx::query("UPDATE books SET cover = NULL")
                .execute(&mut b.other)
                .await
                .unwrap();
            b.replica.collect(&mut b.other).await.unwrap();
            checked.release();
            assert_eq!(first.await.unwrap(), FileStatus::Idle);
            assert!(b.accept_calls(&file).is_empty());
            assert!(!b.store.holds(&file));
        }
        assert_eq!(b.token(&file).await, None);
    }
}

/// The default reopen creates an empty partial after another run has
/// already published the marked file and removed its queue row.
#[tokio::test]
async fn marked_recovery_discards_a_partial_recreated_after_publication() {
    let (server, mut b, file, data) = scene("marked-reopen", ONE_CHUNK).await;
    let gate = b.store.gate(Step::Accept);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("download did not reach acceptance"),
        () = gate.reached() => {}
    }
    b.store.crash(false);
    server.advance(STALL);
    let opening = b.store.gate(Step::Partial);
    let finish = |conn| {
        fongo_sync_client::finish_download(
            conn,
            &b.replica,
            b.credentials.library_id(),
            &b.store,
            || server.time(),
            file,
        )
    };
    let mut first = Box::pin(finish(&mut b.conn));
    tokio::select! {
        result = &mut first => panic!("recovery did not reopen: {result:?}"),
        () = opening.reached() => {}
    }
    server.advance(STALL);
    assert_eq!(finish(&mut b.other).await.unwrap(), FileStatus::Idle);
    opening.release();
    assert_eq!(first.await.unwrap(), FileStatus::Idle);
    b.holds_only_verified(&file, &data);
}

#[tokio::test]
async fn offline_recovery_respects_the_lease_then_finishes_a_marked_download() {
    for step in [Step::Accept, Step::Accepted] {
        let (server, mut b, file, data) = scene("offline-accept", ONE_CHUNK).await;
        let gate = b.store.gate(step);
        tokio::select! {
            _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
            () = gate.reached() => {}
        }
        b.store.crash(false);
        // Simulate an older writer that verified all bytes but left the
        // saved count at zero. A live lease still prevents recovery.
        let changed =
            sqlx::query("UPDATE fongo_client_downloads SET chunks_done = 0 WHERE accepting = 1")
                .execute(&mut b.other)
                .await
                .unwrap();
        assert_eq!(changed.rows_affected(), 1);
        let token = b.token(&file).await.unwrap();
        let before = server.with(|s| s.requests.len());
        let candidates = async |b: &mut Dev| {
            fongo_sync_client::recoverable_downloads(
                &mut b.other,
                b.credentials.library_id(),
                server.time(),
                None,
                10,
            )
            .await
            .unwrap()
        };
        assert!(candidates(&mut b).await.is_empty());
        let finish = async |b: &mut Dev| {
            fongo_sync_client::finish_download(
                &mut b.other,
                &b.replica,
                b.credentials.library_id(),
                &b.store,
                || server.time(),
                file,
            )
            .await
            .unwrap()
        };
        assert_eq!(
            finish(&mut b).await,
            FileStatus::Downloading {
                chunks_done: 1,
                chunks: 1
            }
        );
        assert_eq!(b.token(&file).await, Some(token));
        server.advance(STALL);
        assert_eq!(candidates(&mut b).await, [file]);
        assert_eq!(finish(&mut b).await, FileStatus::Idle);
        assert!(candidates(&mut b).await.is_empty());
        assert_eq!(b.token(&file).await, None);
        assert_eq!(server.with(|s| s.requests.len()), before);
        assert_eq!(b.accept_calls(&file).len(), 1);
        b.holds_only_verified(&file, &data);
    }
}

/// A backup can contain a different length than the already verified
/// download. Never edit or publish that marked token in place.
#[tokio::test]
async fn marked_recovery_salvages_restored_bytes_under_a_new_token() {
    for short in [false, true] {
        let (server, mut b, file, data) = scene("marked-restore", TWO_CHUNKS).await;
        let gate = b.store.gate(Step::Accept);
        tokio::select! {
            _ = run_download(&mut b, &server) => panic!("download did not reach acceptance"),
            () = gate.reached() => {}
        }
        let original = b.store.partials_of(&file)[0].0;
        b.store.with(|s| {
            let durable = &mut s.partials.get_mut(&(file, original)).unwrap().0;
            if short {
                durable.truncate(FILE_CHUNK_LEN + 7);
            } else {
                durable.extend_from_slice(b"stale tail");
            }
        });
        b.store.crash(false);
        server.advance(STALL);
        let before = server.with(|s| s.requests.len());
        let finish = async |b: &mut Dev| {
            fongo_sync_client::finish_download(
                &mut b.other,
                &b.replica,
                b.credentials.library_id(),
                &b.store,
                || server.time(),
                file,
            )
            .await
            .unwrap()
        };
        // A bad local write must not lose the only surviving copy.
        b.store.with(|s| s.write_wrong = true);
        let _ = finish(&mut b).await;
        assert_eq!(
            b.token(&file).await.as_deref(),
            Some(original.as_bytes().as_slice())
        );
        assert_eq!(b.store.partials_of(&file).len(), 1);
        assert!(b.accept_calls(&file).is_empty());
        b.store.with(|s| s.write_wrong = false);
        let status = finish(&mut b).await;
        assert_eq!(server.with(|s| s.requests.len()), before);
        if short {
            assert!(
                matches!(status, FileStatus::ToDownload { chunks_done: 1, .. }),
                "{status:?}"
            );
            assert!(!b.store.holds(&file));
            b.store.crash(false);
            // The failed write parked this file for an hour. Offline
            // recovery must leave that deadline intact.
            server.advance(3599);
            assert_eq!(run_download(&mut b, &server).await.unwrap().done, 0);
            server.advance(1);
            assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
            assert_eq!(chunk_gets(&server, before), 1);
        } else {
            assert_eq!(status, FileStatus::Idle);
        }
        assert_ne!(b.accept_calls(&file)[0], original);
        b.holds_only_verified(&file, &data);
    }
}

#[tokio::test]
async fn a_damaged_marked_file_with_a_stale_tail_restarts_from_the_server() {
    let (server, mut b, file, data) = scene("marked-bad-tail", ONE_CHUNK).await;
    let gate = b.store.gate(Step::Accept);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("download did not reach acceptance"),
        () = gate.reached() => {}
    }
    b.store.with(|s| {
        let durable = &mut s.partials.values_mut().next().unwrap().0;
        durable[0] ^= 1;
        durable.push(42);
    });
    b.store.crash(false);
    server.advance(STALL);
    let before = server.with(|s| s.requests.len());
    let status = fongo_sync_client::finish_download(
        &mut b.other,
        &b.replica,
        b.credentials.library_id(),
        &b.store,
        || server.time(),
        file,
    )
    .await
    .unwrap();
    assert!(matches!(
        status,
        FileStatus::ToDownload { chunks_done: 0, .. }
    ));
    assert_eq!(server.with(|s| s.requests.len()), before);
    assert!(b.accept_calls(&file).is_empty());
    assert_eq!(b.token(&file).await, None);
    assert!(b.store.partials_of(&file).is_empty());
    assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
    assert_eq!(chunk_gets(&server, before), 1);
    b.holds_only_verified(&file, &data);
}

#[tokio::test]
async fn marked_repair_discards_its_copy_after_another_run_takes_over() {
    let (server, mut b, file, data) = scene("marked-repair-race", ONE_CHUNK).await;
    let gate = b.store.gate(Step::Accept);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("download did not reach acceptance"),
        () = gate.reached() => {}
    }
    b.store
        .with(|s| s.partials.values_mut().next().unwrap().0.push(42));
    b.store.crash(false);
    server.advance(STALL);
    let finish = |conn| {
        fongo_sync_client::finish_download(
            conn,
            &b.replica,
            b.credentials.library_id(),
            &b.store,
            || server.time(),
            file,
        )
    };
    let checked = b.store.gate(Step::ReadToEnd);
    let mut first = Box::pin(finish(&mut b.conn));
    tokio::select! {
        result = &mut first => panic!("copy was not checked: {result:?}"),
        () = checked.reached() => {}
    }
    server.advance(STALL);
    // Both runs still see the same marked token. Only the lease owner
    // may replace it, even if the first copy finishes sooner.
    let second_check = b.store.gate(Step::ReadToEnd);
    let mut second = Box::pin(finish(&mut b.other));
    tokio::select! {
        result = &mut second => panic!("replacement was not checked: {result:?}"),
        () = second_check.reached() => {}
    }
    checked.release();
    first.await.unwrap();
    assert!(!b.store.holds(&file));
    second_check.release();
    assert_eq!(second.await.unwrap(), FileStatus::Idle);
    b.holds_only_verified(&file, &data);
}

/// A crash or a slow reader can leave every byte durable but the row
/// unmarked. Only the recovering run's independent copy may be accepted.
#[tokio::test]
async fn offline_recovery_copies_a_complete_unmarked_download_after_expiry() {
    for len in [ONE_CHUNK, TWO_CHUNKS] {
        let (server, mut b, file, data) = scene("offline-copy", len).await;
        let checked = b.store.gate(Step::ReadToEnd);
        let ran = download(
            &mut b.conn,
            &b.replica,
            &server,
            &b.credentials,
            &b.store,
            || server.time(),
            10,
        );
        let other = &mut b.other;
        let finish = async |conn: &mut SqliteConnection| {
            fongo_sync_client::finish_download(
                conn,
                &b.replica,
                b.credentials.library_id(),
                &b.store,
                || server.time(),
                file,
            )
            .await
            .unwrap()
        };
        let meanwhile = async {
            checked.reached().await;
            let before = server.with(|s| s.requests.len());
            assert!(matches!(
                finish(other).await,
                FileStatus::Downloading { .. }
            ));
            let original: Vec<u8> =
                sqlx::query_scalar("SELECT partial FROM fongo_client_downloads")
                    .fetch_one(&mut *other)
                    .await
                    .unwrap();
            server.advance(STALL);
            let status = finish(other).await;
            checked.release();
            assert_eq!(status, FileStatus::Idle);
            assert_eq!(server.with(|s| s.requests.len()), before);
            original
        };
        let (result, original) = tokio::join!(ran, meanwhile);
        assert_eq!(result.unwrap().done, 0);
        b.holds_only_verified(&file, &data);
        assert_ne!(b.accept_calls(&file)[0].as_bytes().as_slice(), original);
    }
}

/// A writer stopped just before verifying the durable bytes. Correcting
/// a fast clock must not postpone offline recovery until that date.
#[tokio::test]
async fn a_clock_correction_releases_a_future_download_lease() {
    let (server, mut b, file, data) = scene("future-lease", ONE_CHUNK).await;
    let now = server.time();
    server.advance(10 * DAY);
    let gate = b.store.gate(Step::ReadToEnd);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("download did not stop"),
        () = gate.reached() => {}
    }
    let library = b.credentials.library_id();
    let original = b.token(&file).await.unwrap();
    let before = server.with(|s| s.requests.len());
    for (time, expected) in [(server.time(), vec![]), (now, vec![file])] {
        assert_eq!(
            fongo_sync_client::recoverable_downloads(&mut b.other, library, time, None, 1)
                .await
                .unwrap(),
            expected
        );
    }
    let status = fongo_sync_client::finish_download(
        &mut b.other,
        &b.replica,
        library,
        &b.store,
        || now,
        file,
    )
    .await
    .unwrap();
    assert_eq!(status, FileStatus::Idle);
    assert_eq!(server.with(|s| s.requests.len()), before);
    b.holds_only_verified(&file, &data);
    assert_ne!(b.accept_calls(&file)[0].as_bytes().as_slice(), original);
}

/// The original publishes after recovery saw the file missing but before
/// it reopens the marked partial. Keep the writer stopped until recovery
/// has reconciled the queue on its own.
#[tokio::test]
async fn offline_recovery_notices_publication_while_reopening_a_marked_file() {
    let (server, mut b, file, data) = scene("published-during-reopen", ONE_CHUNK).await;
    let accepting = b.store.gate(Step::Accept);
    let published = b.store.gate(Step::Accepted);
    let original = download(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        1,
    );
    let recovery = async {
        accepting.reached().await;
        server.advance(STALL);
        let opening = b.store.gate(Step::Partial);
        let finish = fongo_sync_client::finish_download(
            &mut b.other,
            &b.replica,
            b.credentials.library_id(),
            &b.store,
            || server.time(),
            file,
        );
        let (status, ()) = tokio::join!(finish, async {
            opening.reached().await;
            accepting.release();
            published.reached().await;
            opening.release();
        });
        assert_eq!(status.unwrap(), FileStatus::Idle);
        published.release();
    };
    let (result, ()) = tokio::join!(original, recovery);
    assert_eq!(result.unwrap().done, 1);
    assert_eq!(b.accept_calls(&file).len(), 1);
    b.holds_only_verified(&file, &data);
}

/// The original writer finishes while its replacement is copying.
#[tokio::test]
async fn offline_recovery_discards_its_copy_if_the_original_finishes_first() {
    for step in [Step::Partial, Step::Write] {
        let (server, mut b, file, data) = scene("offline-original", ONE_CHUNK).await;
        let checked = b.store.gate(Step::ReadToEnd);
        let original_done = Notify::new();
        let original = async {
            let report = download(
                &mut b.conn,
                &b.replica,
                &server,
                &b.credentials,
                &b.store,
                || server.time(),
                1,
            )
            .await
            .unwrap();
            original_done.notify_one();
            assert_eq!(report.done, 1);
        };
        let recovery = async {
            checked.reached().await;
            let token: Vec<u8> = sqlx::query_scalar("SELECT partial FROM fongo_client_downloads")
                .fetch_one(&mut b.other)
                .await
                .unwrap();
            server.advance(STALL);
            let copying = b.store.gate(step);
            let finish = fongo_sync_client::finish_download(
                &mut b.other,
                &b.replica,
                b.credentials.library_id(),
                &b.store,
                || server.time(),
                file,
            );
            let (status, ()) = tokio::join!(finish, async {
                copying.reached().await;
                checked.release();
                original_done.notified().await;
                copying.release();
            });
            assert_eq!(status.unwrap(), FileStatus::Idle);
            token
        };
        let ((), token) = tokio::join!(original, recovery);
        b.holds_only_verified(&file, &data);
        let calls = b.accept_calls(&file);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].as_bytes().as_slice(), token);
    }
}

#[tokio::test]
async fn offline_recovery_preserves_the_source_when_the_copy_fails_verification() {
    let (server, mut b, file, data) = scene("offline-copy-damaged", ONE_CHUNK).await;
    let gate = b.store.gate(Step::ReadToEnd);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
        () = gate.reached() => {}
    }
    b.store.crash(false);
    let original = b.token(&file).await.unwrap();
    server.advance(STALL);
    let finish = async |b: &mut Dev| {
        fongo_sync_client::finish_download(
            &mut b.other,
            &b.replica,
            b.credentials.library_id(),
            &b.store,
            || server.time(),
            file,
        )
        .await
        .unwrap()
    };
    b.store.with(|s| s.write_wrong = true);
    assert!(matches!(
        finish(&mut b).await,
        FileStatus::ToDownload { .. }
    ));
    assert_eq!(b.token(&file).await, Some(original));
    assert!(b.accept_calls(&file).is_empty());
    assert_eq!(b.store.partials_of(&file).len(), 1);
    b.store.with(|s| s.write_wrong = false);
    assert_eq!(finish(&mut b).await, FileStatus::Idle);
    b.holds_only_verified(&file, &data);
}

/// A backup left a stale tail on an expired writer's file. Never trim
/// the original in place, even if the independent copy fails verification.
#[tokio::test]
async fn offline_recovery_checks_only_the_expected_bytes_of_an_oversized_source() {
    for len in [ONE_CHUNK, TWO_CHUNKS] {
        let (server, mut b, file, data) = scene("offline-tail", len).await;
        let gate = b.store.gate(Step::ReadToEnd);
        tokio::select! {
            _ = run_download(&mut b, &server) => panic!("download did not stop"),
            () = gate.reached() => {}
        }
        let original = b.token(&file).await.unwrap();
        let key = (file, b.store.partials_of(&file)[0].0);
        let before = server.with(|s| s.requests.len());
        server.advance(STALL);
        let finish = async |b: &mut Dev| {
            fongo_sync_client::finish_download(
                &mut b.other,
                &b.replica,
                b.credentials.library_id(),
                &b.store,
                || server.time(),
                file,
            )
            .await
            .unwrap()
        };
        let mut restored = data.clone();
        restored.extend_from_slice(b"unrelated bytes");
        restored[len - 1] ^= 1;
        b.store
            .with(|s| s.partials.get_mut(&key).unwrap().0 = restored.clone());
        b.store.crash(false);
        assert!(matches!(
            finish(&mut b).await,
            FileStatus::ToDownload { .. }
        ));
        assert_eq!(b.token(&file).await, Some(original));
        assert!(b.accept_calls(&file).is_empty());
        b.store.with(|s| {
            assert_eq!(s.partials.len(), 1);
            let (durable, live) = s.partials.get_mut(&key).unwrap();
            assert_eq!(*live, restored);
            assert_eq!(*durable, restored);
            durable[len - 1] ^= 1;
        });
        b.store.crash(false);
        assert_eq!(finish(&mut b).await, FileStatus::Idle);
        assert_ne!(b.accept_calls(&file)[0], key.1);
        b.holds_only_verified(&file, &data);
        assert_eq!(server.with(|s| s.requests.len()), before);
    }
}

/// The expired lease still records a durable chunk, but a restore lost it.
/// A temporarily unavailable store must not be confused with that loss.
#[tokio::test]
async fn offline_recovery_forgets_missing_progress_and_restarts_online() {
    let (server, mut b, file, data) = scene("offline-missing", TWO_CHUNKS).await;
    let hold = server.hold_if(|r| r.target.ends_with("/chunks/1"), false);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
        () = hold.reached() => {}
    }
    server.behave();
    server.advance(STALL);
    let before = server.with(|s| s.requests.len());
    let original = b.token(&file).await.unwrap();
    let library = b.credentials.library_id();
    let finish = async |b: &mut Dev| {
        fongo_sync_client::finish_download(
            &mut b.other,
            &b.replica,
            library,
            &b.store,
            || server.time(),
            file,
        )
        .await
        .unwrap()
    };
    b.store.set_away(&file, true);
    assert!(matches!(
        finish(&mut b).await,
        FileStatus::ToDownload { chunks_done: 1, .. }
    ));
    assert_eq!(b.token(&file).await, Some(original));
    b.store.set_away(&file, false);
    b.store.with(|s| {
        s.partials
            .values_mut()
            .next()
            .unwrap()
            .0
            .truncate(FILE_CHUNK_LEN - 1)
    });
    b.store.crash(false);
    for _ in 0..2 {
        let status = finish(&mut b).await;
        assert!(
            matches!(
                status,
                FileStatus::ToDownload {
                    chunks_done: 0,
                    chunks: 2,
                    ..
                }
            ),
            "{status:?}"
        );
        assert_eq!(b.token(&file).await, None);
        assert!(b.store.partials_of(&file).is_empty());
        assert!(
            fongo_sync_client::recoverable_downloads(&mut b.other, library, server.time(), None, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(server.with(|s| s.requests.len()), before);
    assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
    assert_eq!(chunk_gets(&server, before), 2);
    b.holds_only_verified(&file, &data);
}

/// After a crash a new writer may resume from an independent copy of
/// complete chunks. No partial file is shown before the final check.
#[tokio::test]
async fn offline_recovery_preserves_durable_chunks_for_the_next_online_transfer() {
    let (server, mut b, file, data) = scene("offline-prefix", 2 * FILE_CHUNK_LEN + 9).await;
    let hold = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/2"),
        false,
    );
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
        () = hold.reached() => {}
    }
    server.behave();
    let original = b.token(&file).await.unwrap();
    // A restore left only the first complete chunk and part of the next.
    b.store.with(|s| {
        s.partials
            .values_mut()
            .next()
            .unwrap()
            .0
            .truncate(FILE_CHUNK_LEN + 13)
    });
    b.store.crash(false);
    server.advance(STALL);
    let before = server.with(|s| s.requests.len());
    let finish = async |b: &mut Dev| {
        fongo_sync_client::finish_download(
            &mut b.other,
            &b.replica,
            b.credentials.library_id(),
            &b.store,
            || server.time(),
            file,
        )
        .await
        .unwrap()
    };
    b.store.with(|s| s.write_wrong = true);
    let _ = finish(&mut b).await;
    assert_eq!(b.token(&file).await.as_deref(), Some(original.as_slice()));
    assert_eq!(b.store.partials_of(&file).len(), 1);
    b.store.with(|s| s.write_wrong = false);
    let status = finish(&mut b).await;
    assert!(
        matches!(
            status,
            FileStatus::ToDownload {
                chunks_done: 1,
                chunks: 3,
                ..
            }
        ),
        "{status:?}"
    );
    let recovered = b.token(&file).await.unwrap();
    assert_ne!(recovered, original);
    assert!(b.accept_calls(&file).is_empty());
    assert_eq!(server.with(|s| s.requests.len()), before);
    b.store.crash(false);
    assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
    assert_eq!(chunk_gets(&server, before), 2);
    assert_eq!(b.accept_calls(&file)[0].as_bytes().as_slice(), recovered);
    b.holds_only_verified(&file, &data);
}

#[tokio::test]
async fn offline_recovery_keeps_new_progress_even_if_the_renewed_lease_expires() {
    let (server, mut b, file, data) = scene("renewed-prefix", 2 * FILE_CHUNK_LEN + 9).await;
    let first = server.hold_if(|r| r.target.ends_with("/chunks/1"), true);
    let original = download(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        1,
    );
    let recovery = async {
        first.reached().await;
        server.advance(STALL);
        let copying = b.store.gate(Step::Write);
        let last = server.hold_if(|r| r.target.ends_with("/chunks/2"), true);
        let finish = fongo_sync_client::finish_download(
            &mut b.other,
            &b.replica,
            b.credentials.library_id(),
            &b.store,
            || server.time(),
            file,
        );
        let (status, ()) = tokio::join!(finish, async {
            copying.reached().await;
            first.release();
            last.reached().await;
            server.advance(STALL);
            copying.release();
        });
        last.release();
        assert!(matches!(
            status.unwrap(),
            FileStatus::ToDownload { chunks_done: 2, .. }
        ));
    };
    let (ran, ()) = tokio::join!(original, recovery);
    assert_eq!(ran.unwrap().done, 1);
    b.holds_only_verified(&file, &data);
}

/// Check the race detector itself against a read-only handle, repeated
/// writes by one handle and a second handle modifying the same token.
#[tokio::test]
async fn the_store_detects_a_second_writer_even_if_it_started_as_a_reader() {
    use fongo_sync_client::{FileStore, PartialFile};

    let (server, mut b, file, _) = scene("writer-check", ONE_CHUNK).await;
    let gate = b.store.gate(Step::ReadToEnd);
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
        () = gate.reached() => {}
    }
    let token = b.store.partials_of(&file)[0].0;
    let mut first = b.store.partial(&file, &token).await.unwrap();
    let mut second = b.store.partial(&file, &token).await.unwrap();
    first.write_at(0, &[1]).await.unwrap();
    first.write_at(0, &[2]).await.unwrap();
    let mut buf = [0];
    second.read_at(0, &mut buf).await.unwrap();
    assert_eq!(buf, [2]);
    assert_eq!(b.store.with(|s| s.shared_writes), 0);
    drop(first);
    second.truncate(0).await.unwrap();
    assert_eq!(b.store.with(|s| s.shared_writes), 1);
}

/// A two-chunk download dropped after its first chunk, as in a crash, and taken over once its
/// lease ran out: the next run starts a partial file of its own from the first chunk and
/// discards the dropped run's. One that ended with an error instead lets go of the file, and the
/// next run resumes its partial file after the last durable chunk.
#[tokio::test]
async fn a_dropped_run_is_taken_over_afresh_and_an_ended_one_resumed() {
    for dropped in [true, false] {
        let (server, mut b, file, data) = scene("takeover", TWO_CHUNKS).await;
        if dropped {
            let hold = server.hold_if(
                |r| r.method == Method::Get && r.target.ends_with("/chunks/1"),
                false,
            );
            tokio::select! {
                _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
                () = hold.reached() => {}
            }
            server.behave();
        } else {
            server.fail_if(|r| r.method == Method::Get && r.target.ends_with("/chunks/1"));
            assert!(run_download(&mut b, &server).await.is_err());
            server.behave();
        }
        let first = b.token(&file).await.unwrap();
        assert_eq!(b.store.partials_of(&file).len(), 1);
        if dropped {
            server.advance(STALL);
        }
        let before = server.with(|s| s.requests.len());
        assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
        assert_eq!(chunk_gets(&server, before), if dropped { 2 } else { 1 });
        let calls = b.accept_calls(&file);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].as_bytes()[..] == first[..], !dropped);
        b.holds_only_verified(&file, &data);
    }
}

/// A two-chunk run that stalls past its lease while the answer for its second chunk is on its
/// way, and comes back after another run took the file over and accepted it: it writes its chunk
/// to its own partial file, finds that the row no longer names it, and discards it.
#[tokio::test]
async fn a_run_that_comes_back_after_a_takeover_discards_its_partial_file() {
    let (server, mut b, file, data) = scene("comes-back", TWO_CHUNKS).await;
    let hold = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/1"),
        true,
    );
    let replica = Replica::new(registry());
    let ran = download(
        &mut b.conn,
        &replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        10,
    );
    let (store, credentials) = (b.store.clone(), b.credentials.clone());
    let other = &mut b.other;
    let meanwhile = async {
        hold.reached().await;
        server.advance(STALL);
        let status = fetch_other(other, &store, &credentials, &server, file).await;
        hold.release();
        status
    };
    let (ran, status) = tokio::join!(ran, meanwhile);
    assert_eq!(status.unwrap(), FileStatus::Idle);
    assert_eq!(ran.unwrap().done, 0);
    assert_eq!(b.accept_calls(&file).len(), 1);
    b.holds_only_verified(&file, &data);
}

/// A download run forgets a file nothing names any more; while it discards the partial file, a
/// sync on another connection applies an envelope that names the file again in an automatic
/// field. The file stays queued.
#[tokio::test]
async fn a_file_named_again_while_its_row_is_forgotten_stays_queued() {
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let dir = support::scratch("named-again");
    let mut a = Dev::at(dir.join("a.db").to_str().unwrap(), made).await;
    let mut b = Dev::at(dir.join("b.db").to_str().unwrap(), joined).await;
    let data = bytes(61, 300);
    let cover = a.store.put(&data);
    let set = |file: Option<FileRef>| {
        sqlx::query("UPDATE books SET cover = ?").bind(file.map(|f| f.encode()))
    };
    sqlx::query("INSERT INTO books (title) VALUES ('Middlemarch')")
        .execute(&mut a.conn)
        .await
        .unwrap();
    set(Some(cover)).execute(&mut a.conn).await.unwrap();
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert!(matches!(
        b.status(&cover).await,
        FileStatus::ToDownload { .. }
    ));
    set(None).execute(&mut a.conn).await.unwrap();
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    set(Some(cover)).execute(&mut a.conn).await.unwrap();
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    let discarding = b.store.gate(Step::Discard);
    let replica = Replica::new(registry());
    let ran = download(
        &mut b.conn,
        &replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        10,
    );
    let other = &mut b.other;
    let credentials = b.credentials.clone();
    let meanwhile = async {
        discarding.reached().await;
        sync(other, &replica, &server, &credentials, || server.time())
            .await
            .unwrap();
        discarding.release();
    };
    let (ran, ()) = tokio::join!(ran, meanwhile);
    ran.unwrap();
    let named = b
        .replica
        .fetch_of(&mut b.conn, &[cover.hash])
        .await
        .unwrap();
    assert_eq!(named, [Some(Fetch::Automatic)]);
    let status = b.status(&cover).await;
    assert!(
        b.store.holds(&cover) || matches!(status, FileStatus::ToDownload { .. }),
        "an automatic file the state names is neither held nor queued: {status:?}"
    );
    assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
    b.holds_only_verified(&cover, &data);
}

fn id_of(dev: &Dev, file: &FileRef) -> BlobId {
    dev.credentials
        .library()
        .file_name_key()
        .blob_id(&file.hash)
}

/// A two-chunk file under hostile serving: chunks swapped, cut, extended, taken from a chimera
/// sealed by a key holder from other bytes, served differently on a retry, with store crashes,
/// store failures and lost answers between runs, and fetches on a second connection. Nothing
/// accepted is ever other than the file; once honest, the file is accepted.
#[tokio::test]
async fn hostile_two_chunk_downloads_never_expose_bad_bytes() {
    use fongo_sync_client::protocol::FileSealer;
    let (server, mut b, cover, good) = scene("hostile", TWO_CHUNKS).await;
    let mut bad = good.clone();
    bad[10] ^= 0xff;
    // Chunk 0 sealed from other bytes under the reference: a sealer gives it out before it can
    // tell the bytes are wrong.
    let mut sealer = FileSealer::new(b.credentials.library(), cover).unwrap();
    let mut rest = &bad[..];
    let chimera0 = loop {
        if let Some(c) = sealer.next_chunk().unwrap() {
            break c.bytes;
        }
        let took = sealer.feed(rest).unwrap();
        rest = &rest[took..];
    };
    let library = b.credentials.library_id();
    let honest_blob = server.blob(library, id_of(&b, &cover)).unwrap();
    let h0 = honest_blob.chunks[&0].clone();
    let h1 = honest_blob.chunks[&1].clone();
    let mut seed = 0x1234_5678_u64;
    let mut next = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let (store, credentials) = (b.store.clone(), b.credentials.clone());
    for round in 0..40 {
        let mode = next(9);
        let (c0, h0b, h1b) = (chimera0.clone(), h0.clone(), h1.clone());
        let mut served = 0u32;
        server.tamper_chunk(move |_, n, c| {
            served += 1;
            match (mode, n) {
                (0, 0) => c0.clone(),
                (1, 0) => h1b.clone(),
                (1, 1) => h0b.clone(),
                (2, 1) => c[..c.len() - 5].to_vec(),
                (3, 1) => {
                    let mut c = c;
                    c.extend_from_slice(&[0; 16]);
                    c
                }
                // Wrong the first time it is served, right on the retry.
                (4, 0) if served == 1 => c0.clone(),
                (5, 0) if served % 2 == 1 => {
                    let mut c = c;
                    c[100] ^= 1;
                    c
                }
                _ => c,
            }
        });
        if mode == 6 {
            server.lose_at(1 + next(4) as usize);
        }
        if mode == 7 {
            store.fail_at(Some(1 + next(12) as usize));
        }
        let _ = run_download(&mut b, &server).await;
        if next(2) == 0 {
            store.crash(next(2) == 0);
        }
        server.behave();
        store.fail_at(None);
        let wrong = store.with(|s| s.accepted.iter().filter(|(_, x)| *x != good).count());
        assert_eq!(wrong, 0, "round {round} mode {mode}");
        if store.holds(&cover) {
            store.evict(&cover);
            sqlx::query("UPDATE books SET title = title")
                .execute(&mut b.conn)
                .await
                .unwrap();
            fetch_other(&mut b.other, &store, &credentials, &server, cover)
                .await
                .ok();
            store.evict(&cover);
            fetch_other(&mut b.other, &store, &credentials, &server, cover)
                .await
                .ok();
        }
        server.advance(8 * DAY);
    }
    server.behave();
    store.evict(&cover);
    fetch_other(&mut b.other, &store, &credentials, &server, cover)
        .await
        .unwrap();
    assert!(store.holds(&cover));
    let wrong = store.with(|s| s.accepted.iter().filter(|(_, x)| *x != good).count());
    assert_eq!(wrong, 0);
    assert_eq!(store.with(|s| s.shared_writes), 0);
}

/// Transfers beside a sync on a second connection to one database, as an application runs them:
/// neither ever fails because the other holds the database. A download beside a sync that
/// applies and collects, and an upload beside a sync that sends what the device wrote.
#[tokio::test]
async fn transfers_beside_a_sync_never_find_the_database_locked() {
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let dir = support::scratch("beside-a-sync");
    let mut a = Dev::at(dir.join("a.db").to_str().unwrap(), made).await;
    let mut b = Dev::at(dir.join("b.db").to_str().unwrap(), joined).await;
    let replica = Replica::new(registry());
    let mut errors = Vec::new();
    for i in 0..30u32 {
        for j in 0..20u32 {
            let data = bytes((i * 20 + j) as u8, 300 + (i * 20 + j) as usize);
            let file = a.store.put(&data);
            sqlx::query("INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)")
                .bind(file.encode())
                .execute(&mut a.conn)
                .await
                .unwrap();
        }
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        for j in 0..5 {
            sqlx::query("INSERT INTO books (title) VALUES (?)")
                .bind(format!("Romola {i} {j}"))
                .execute(&mut b.other)
                .await
                .unwrap();
        }
        let ran = download(
            &mut b.conn,
            &b.replica,
            &server,
            &b.credentials,
            &b.store,
            || server.time(),
            100,
        );
        let synced = sync(&mut b.other, &replica, &server, &b.credentials, || {
            server.time()
        });
        let (ran, synced) = tokio::join!(ran, synced);
        if let Err(error) = ran {
            errors.push(format!("download {i}: {error:?}"));
        }
        if let Err(error) = synced {
            errors.push(format!("sync beside a download {i}: {error:?}"));
        }
        for j in 0..5u32 {
            let file = a
                .store
                .put(&bytes(j as u8 ^ 0x55, 900 + (i * 5 + j) as usize));
            sqlx::query("INSERT INTO books (title, cover) VALUES ('Emma', ?)")
                .bind(file.encode())
                .execute(&mut a.other)
                .await
                .unwrap();
        }
        let ran = upload(
            &mut a.conn,
            &a.replica,
            &server,
            &a.credentials,
            &a.store,
            || server.time(),
            100,
        );
        let synced = sync(&mut a.other, &replica, &server, &a.credentials, || {
            server.time()
        });
        let (ran, synced) = tokio::join!(ran, synced);
        if let Err(error) = ran {
            errors.push(format!("upload {i}: {error:?}"));
        }
        if let Err(error) = synced {
            errors.push(format!("sync beside an upload {i}: {error:?}"));
        }
    }
    assert!(errors.is_empty(), "{} failures: {errors:#?}", errors.len());
}

/// Has each write of `conn` to the client's `queue` take 100 ms, holding the write lock.
async fn slow_writes(conn: &mut SqliteConnection, queue: &str) {
    unsafe extern "C" fn slow(
        _: *mut ffi::sqlite3_context,
        _: c_int,
        _: *mut *mut ffi::sqlite3_value,
    ) {
        std::thread::sleep(Duration::from_millis(100));
    }
    {
        let mut handle = conn.lock_handle().await.unwrap();
        // SAFETY: the handle is open and locked for this call; the function reads nothing.
        let status = unsafe {
            ffi::sqlite3_create_function_v2(
                handle.as_raw_handle().as_ptr(),
                c"slow".as_ptr(),
                0,
                ffi::SQLITE_UTF8,
                std::ptr::null_mut(),
                Some(slow),
                None,
                None,
                None,
            )
        };
        assert_eq!(status, ffi::SQLITE_OK);
    }
    for on in ["UPDATE", "DELETE"] {
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TEMP TRIGGER slow_{on} AFTER {on} ON main.{queue} BEGIN SELECT slow(); END"
        )))
        .execute(&mut *conn)
        .await
        .unwrap();
    }
}

/// Runs `transfer` while `other` writes a row every 160 ms, which is longer than a transfer
/// leaves the lock free at once; how many rows it wrote before the transfer ended.
async fn writes_beside(
    other: &mut SqliteConnection,
    transfer: impl Future<Output = Result<TransferReport, Error>>,
) -> (TransferReport, usize) {
    let ended = AtomicBool::new(false);
    let mut written = 0;
    let transfer = async {
        let report = transfer.await;
        ended.store(true, Ordering::Relaxed);
        report.unwrap()
    };
    let writer = async {
        loop {
            sqlx::query("INSERT INTO books (title) VALUES ('Romola')")
                .execute(&mut *other)
                .await
                .unwrap();
            if ended.load(Ordering::Relaxed) {
                break;
            }
            written += 1;
            tokio::time::sleep(Duration::from_millis(160)).await;
        }
    };
    let (report, ()) = tokio::join!(transfer, writer);
    (report, written)
}

/// A transfer of many files writes to its queue several times a file with next to nothing between
/// where the files are small. SQLite's busy handler sleeps up to 100 ms between tries, so it
/// would find the lock free only by chance until the transfer ended, or its timeout did. A
/// transfer leaves room for it, as a sync does, once it has held the lock for 250 ms: here after
/// each file of the download, which writes three times a file, and every other one of the upload.
#[tokio::test]
async fn a_transfer_of_many_files_leaves_room_for_another_writer() {
    const FILES: usize = 12;
    let server = Server::new();
    server.set_blobs(true);
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let dir = support::scratch("leaves-room");
    let mut a = Dev::at(dir.join("a.db").to_str().unwrap(), made).await;
    let mut b = Dev::at(dir.join("b.db").to_str().unwrap(), joined).await;
    for i in 0..FILES {
        let file = a.store.put(&bytes(i as u8, 300 + i));
        sqlx::query("INSERT INTO books (title, cover) VALUES ('Middlemarch', ?)")
            .bind(file.encode())
            .execute(&mut a.conn)
            .await
            .unwrap();
    }
    a.sync(&server).await.unwrap();
    slow_writes(&mut a.conn, "fongo_client_uploads").await;
    let ran = upload(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        &a.store,
        || server.time(),
        100,
    );
    let (report, beside_upload) = writes_beside(&mut a.other, ran).await;
    assert_eq!(report.done, FILES);

    b.sync(&server).await.unwrap();
    slow_writes(&mut b.conn, "fongo_client_downloads").await;
    let ran = download(
        &mut b.conn,
        &b.replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        100,
    );
    let (report, beside_download) = writes_beside(&mut b.other, ran).await;
    assert_eq!(report.done, FILES);
    assert!(
        beside_upload >= FILES / 4 && beside_download >= FILES / 2,
        "the other writer got in {beside_upload} times beside the upload of {FILES} files and \
         {beside_download} beside the download"
    );
}

/// A three-chunk run that stalls past its lease after its first chunk while another run takes the
/// file over, and comes back while that run is still downloading: its progress is not recorded,
/// since the row names another partial file, so it takes no lease, and lets go of none when it
/// ends; a third
/// run then finds the file held by the run that took it over, and never writes that run's
/// partial file beside it.
#[tokio::test]
async fn a_run_that_comes_back_records_no_progress_on_a_row_taken_over() {
    let (server, mut b, file, data) = scene("no-progress", 2 * FILE_CHUNK_LEN + 500).await;
    let mut third = connect(&b.path).await;
    let first = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/1"),
        true,
    );
    let replica = Replica::new(registry());
    let stalled = download(
        &mut b.conn,
        &replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        10,
    );
    let (store, credentials) = (b.store.clone(), b.credentials.clone());
    let other = &mut b.other;
    let (taking_waits, stalled_done, third_done) = (Notify::new(), Notify::new(), Notify::new());
    let stalled = async {
        let ran = stalled.await;
        stalled_done.notify_one();
        ran
    };
    let taking = async {
        first.reached().await;
        server.advance(STALL);
        let second = server.hold_if(
            |r| r.method == Method::Get && r.target.ends_with("/chunks/2"),
            true,
        );
        let asked = fetch_other(other, &store, &credentials, &server, file);
        let (asked, ()) = tokio::join!(asked, async {
            second.reached().await;
            taking_waits.notify_one();
            third_done.notified().await;
            second.release();
        });
        asked
    };
    let later = async {
        taking_waits.notified().await;
        // Were the stalled run to go on, its next chunk fails and it ends, letting go of what it
        // holds.
        let mut once = true;
        server.fail_if(move |r| {
            r.method == Method::Get && r.target.ends_with("/chunks/2") && std::mem::take(&mut once)
        });
        first.release();
        stalled_done.notified().await;
        let ran = download(
            &mut third,
            &replica,
            &server,
            &credentials,
            &store,
            || server.time(),
            10,
        )
        .await;
        third_done.notify_one();
        ran
    };
    let (stalled, asked, later) = tokio::join!(stalled, taking, later);
    server.behave();
    assert_eq!(
        b.store.with(|s| s.shared_writes),
        0,
        "two runs wrote one partial file"
    );
    assert_eq!(stalled.unwrap().done, 0);
    assert_eq!(later.unwrap().done, 0, "the file is the taking run's");
    assert_eq!(asked.unwrap(), FileStatus::Idle);
    b.holds_only_verified(&file, &data);
}

/// A run that takes a file over from a run whose lease ran out discards the old partial file
/// only once the row names its own: while the old one is discarded, the row no longer names it.
#[tokio::test]
async fn a_takeover_discards_the_old_partial_file_only_after_the_switch() {
    let (server, mut b, file, data) = scene("switch-first", TWO_CHUNKS).await;
    let hold = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/1"),
        false,
    );
    tokio::select! {
        _ = run_download(&mut b, &server) => panic!("the run was not stopped"),
        () = hold.reached() => {}
    }
    server.behave();
    let old = b.token(&file).await.unwrap();
    server.advance(STALL);
    let discarding = b.store.gate(Step::Discard);
    let replica = Replica::new(registry());
    let ran = download(
        &mut b.conn,
        &replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        10,
    );
    let other = &mut b.other;
    let ended = Notify::new();
    let ran = async {
        let ran = ran.await;
        ended.notify_one();
        ran
    };
    let meanwhile = async {
        tokio::select! {
            () = discarding.reached() => {}
            // A run that discards nothing.
            () = ended.notified() => return None,
        }
        let named: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT partial FROM fongo_client_downloads")
                .fetch_one(&mut *other)
                .await
                .unwrap();
        discarding.release();
        Some(named)
    };
    let (ran, named) = tokio::join!(ran, meanwhile);
    assert_eq!(ran.unwrap().done, 1);
    let named = named.expect("the old partial file was discarded");
    assert!(
        named.is_some_and(|t| t != old),
        "the row named the discarded file"
    );
    b.holds_only_verified(&file, &data);
}

/// A file found unwanted at the last step of its download while it was queued again keeps its
/// row, and the run lets go of it: the next run takes it up at once and forgets it.
#[tokio::test]
async fn a_row_kept_for_a_file_queued_again_is_let_go() {
    let (server, mut b, file, _) = scene("let-go", ONE_CHUNK).await;
    let hold = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/0"),
        false,
    );
    let replica = Replica::new(registry());
    let library = b.credentials.library_id();
    let ran = download(
        &mut b.conn,
        &replica,
        &server,
        &b.credentials,
        &b.store,
        || server.time(),
        10,
    );
    let other = &mut b.other;
    let meanwhile = async {
        hold.reached().await;
        sqlx::query("UPDATE books SET cover = NULL")
            .execute(&mut *other)
            .await
            .unwrap();
        replica.collect(&mut *other).await.unwrap();
        let mut again = fongo_sync_client::sqlite::FileChanges::default();
        again.automatic.push(file);
        note_files(&mut *other, library, &again, now())
            .await
            .unwrap();
        hold.release();
    };
    let (ran, ()) = tokio::join!(ran, meanwhile);
    assert_eq!(ran.unwrap().done, 1);
    assert!(!b.store.holds(&file));
    assert!(matches!(
        b.status(&file).await,
        FileStatus::ToDownload { .. }
    ));
    assert_eq!(run_download(&mut b, &server).await.unwrap().done, 1);
    assert_eq!(b.status(&file).await, FileStatus::Idle);
}
