//! Moving files' bytes: the queues a sync fills, uploads and downloads with their resumption,
//! fetching on demand, and what the queues say of a file, against the in-memory server.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::api::{
    BlobDigest, BlobIds, BlobInfo, BlobState, CompleteBlob, ErrorBody, ErrorCode, HaveChunk, Route,
};
use fongo_sync_client::protocol::{
    BlobId, ContentHash, DeviceId, FILE_CHUNK_LEN, FileRef, SEALED_CHUNK_LEN, random_request_nonce,
    sign_request,
};
use fongo_sync_client::sqlite::{Collection, Fetch, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, FileRefusal, FileStatus, FileStore, Method, PartialToken, Request,
    Response, StoreError, SyncReport, TransferReport, Transport, create_library,
    create_library_with, download, fetch, file_status, join_library, library_status, list_devices,
    may_drop, note_files, queued_downloads_page, queued_uploads, queued_uploads_page,
    recoverable_downloads, remove_device, sync, upload,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use std::collections::HashSet;
use std::sync::{Arc, Mutex as StdMutex};
use support::blobs::DAY;
use support::store::{MemStore, Refusal, Step};
use support::{Server, now, sealed};

const SCHEMA: &str =
    "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, cover BLOB, text BLOB)";

/// Books with a cover fetched as it appears and a text fetched on demand.
fn registry(cover: Fetch) -> Registry {
    Registry::new(vec![
        Collection::minted("books", "books", "id")
            .field("title")
            .file_fetched("cover", cover)
            .file_fetched("text", Fetch::OnDemand),
    ])
    .unwrap()
}

struct Dev {
    conn: SqliteConnection,
    replica: Replica,
    credentials: Credentials,
    store: MemStore,
}

impl Dev {
    async fn new(credentials: Credentials) -> Dev {
        Dev::at(":memory:", credentials).await
    }

    async fn at(path: &str, credentials: Credentials) -> Dev {
        let mut conn = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap();
        sqlx::query(SCHEMA).execute(&mut conn).await.unwrap();
        let replica = Replica::new(registry(Fetch::Automatic));
        replica.install(&mut conn).await.unwrap();
        Dev {
            conn,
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

    /// Writes a book whose `field` names `file`.
    async fn book(&mut self, title: &str, field: &str, file: FileRef) {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO books (title, {field}) VALUES (?, ?)"
        )))
        .bind(title)
        .bind(file.encode())
        .execute(&mut self.conn)
        .await
        .unwrap();
    }

    async fn upload(&mut self, server: &Server) -> Result<TransferReport, Error> {
        self.upload_up_to(server, 100).await
    }

    async fn upload_up_to(&mut self, server: &Server, max: usize) -> Result<TransferReport, Error> {
        upload(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            max,
        )
        .await
    }

    /// Puts `bytes` in the store and writes a book naming them in `field`.
    async fn write(&mut self, title: &str, field: &str, bytes: &[u8]) -> FileRef {
        let file = self.store.put(bytes);
        self.book(title, field, file).await;
        file
    }

    async fn download(&mut self, server: &Server) -> Result<TransferReport, Error> {
        self.download_up_to(server, 100).await
    }

    async fn download_up_to(
        &mut self,
        server: &Server,
        max: usize,
    ) -> Result<TransferReport, Error> {
        download(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            max,
        )
        .await
    }

    /// The files of `table`'s rows in the order a run takes them, each with its tries, when it is
    /// due, its refusal, its progress and whether a run holds it. The upload table's records of files
    /// found neither on the server nor in the store, which no run takes, are left out.
    async fn queue(&mut self, table: &str) -> Vec<QueueRow> {
        let (order, progress, of) = match table {
            "fongo_client_uploads" => ("queued_at, hash, size", "0", "refusal IS NOT 5"),
            _ => ("requested DESC, size, queued_at, hash", "chunks_done", "1"),
        };
        let rows: Vec<RawRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT hash, size, tries, retry_at, refusal, {progress}, lease_owner IS NOT NULL
               FROM {table} WHERE {of} ORDER BY {order}"
        )))
        .fetch_all(&mut self.conn)
        .await
        .unwrap();
        rows.into_iter()
            .map(
                |(hash, size, tries, retry_at, refusal, progress, held)| QueueRow {
                    file: FileRef {
                        hash: ContentHash(hash.try_into().unwrap()),
                        size: size as u64,
                    },
                    tries,
                    retry_at,
                    refusal,
                    progress,
                    held,
                },
            )
            .collect()
    }

    async fn offline(&mut self, file: FileRef, at: u64) -> FileStatus {
        fongo_sync_client::finish_download(
            &mut self.conn,
            &self.replica,
            self.credentials.library_id(),
            &self.store,
            || at,
            file,
        )
        .await
        .unwrap()
    }

    async fn fetch(&mut self, server: &Server, file: FileRef) -> Result<FileStatus, Error> {
        fetch(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            &self.store,
            || server.time(),
            file,
        )
        .await
    }

    async fn may_drop(&mut self, server: &Server, files: &[FileRef]) -> Vec<bool> {
        let hashes: Vec<_> = files.iter().map(|f| f.hash).collect();
        may_drop(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            || server.time(),
            &hashes,
        )
        .await
        .unwrap()
    }

    /// Every file the store accepted, with whether its bytes are what it names.
    fn accepted(&self) -> Vec<(FileRef, bool)> {
        self.store.with(|s| {
            s.accepted
                .iter()
                .map(|(f, b)| (*f, FileRef::of(b) == *f))
                .collect()
        })
    }

    /// Count SQLite virtual machine instructions independent of machine speed.
    async fn sqlite_cost<T>(&mut self, op: impl AsyncFnOnce(&mut Self) -> T) -> (T, usize) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let ticks = Arc::new(AtomicUsize::new(0));
        let counter = ticks.clone();
        self.conn
            .lock_handle()
            .await
            .unwrap()
            .set_progress_handler(1, move || {
                counter.fetch_add(1, Ordering::Relaxed);
                true
            });
        let result = op(self).await;
        self.conn
            .lock_handle()
            .await
            .unwrap()
            .remove_progress_handler();
        (result, ticks.load(Ordering::Relaxed))
    }

    async fn status(&mut self, files: &[FileRef]) -> Vec<FileStatus> {
        let library = self.credentials.library_id();
        file_status(&mut self.conn, library, files).await.unwrap()
    }
}

type RawRow = (Vec<u8>, i64, i64, i64, Option<i64>, i64, bool);

/// A row of a transfer queue, as [`Dev::queue`] reads it.
#[derive(Debug, Clone, Copy, PartialEq)]
struct QueueRow {
    file: FileRef,
    tries: i64,
    retry_at: i64,
    refusal: Option<i64>,
    progress: i64,
    held: bool,
}

async fn pair(server: &Server) -> [Dev; 2] {
    let made = create_library(server, now).await.unwrap();
    let joined = join_library(server, &made.recovery_code(), now)
        .await
        .unwrap();
    [Dev::new(made).await, Dev::new(joined).await]
}

fn bytes(n: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i as u8).wrapping_mul(31) ^ n).collect()
}

fn to_download(requested: bool, refused: Option<FileRefusal>) -> FileStatus {
    FileStatus::ToDownload {
        chunks_done: 0,
        chunks: 1,
        requested,
        refused,
    }
}

/// Sealing an envelope queues every file it names for upload; a device that receives the
/// references queues the automatic one for download and leaves the on-demand one alone.
#[tokio::test]
async fn a_sync_queues_what_it_seals_for_upload_and_what_arrives_automatic_for_download() {
    let server = Server::new();
    server.set_blobs(true);
    let [mut a, mut b] = pair(&server).await;
    let (cover, text) = (FileRef::of(&bytes(1, 100)), FileRef::of(&bytes(2, 200)));
    a.book("Middlemarch", "cover", cover).await;
    a.book("Romola", "text", text).await;
    assert_eq!(a.status(&[cover, text]).await, [FileStatus::Idle; 2]);
    a.sync(&server).await.unwrap();
    let to_upload = FileStatus::ToUpload { refused: None };
    assert_eq!(a.status(&[cover, text]).await, [to_upload; 2]);
    let report = b.sync(&server).await.unwrap();
    assert_eq!(report.applied.files.added.len(), 2, "{report:?}");
    assert_eq!(
        b.status(&[cover, text]).await,
        [to_download(false, None), FileStatus::Idle]
    );

    let id = b.credentials.library_id();
    assert_eq!(
        queued_downloads_page(&mut b.conn, id, None, 10)
            .await
            .unwrap(),
        [(cover, to_download(false, None))]
    );

    // While the server does not offer files, every queued file says so.
    server.set_blobs(false);
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.status(&[cover]).await,
        [to_download(false, Some(FileRefusal::NotOffered))]
    );
    assert_eq!(
        queued_downloads_page(&mut b.conn, id, None, 10)
            .await
            .unwrap(),
        [(cover, to_download(false, Some(FileRefusal::NotOffered)))]
    );
}

/// Many visible rows can share one attachment. Queue entries distinguish
/// sizes even when two references have the same hash.
#[tokio::test]
async fn file_status_checks_each_reference_once_per_call() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", b"cover").await;
    a.sync(&server).await.unwrap();
    let text = b.write("Romola", "text", b"text").await;
    b.sync(&server).await.unwrap();
    let other = FileRef {
        size: cover.size + 1,
        ..cover
    };
    let mut costs = Vec::new();
    for copies in [1, 1, 512] {
        let files = [cover, other, text].repeat(copies);
        let (status, cost) = b
            .sqlite_cost(async |device| device.status(&files).await)
            .await;
        assert_eq!(
            status,
            [
                to_download(false, None),
                FileStatus::Idle,
                FileStatus::ToUpload { refused: None }
            ]
            .repeat(copies)
        );
        costs.push(cost);
    }
    eprintln!("SQLite instructions for warmup, three statuses and 1536 statuses: {costs:?}");
    assert!(costs[2] <= costs[1] + 100, "{costs:?}");
    b.upload(&server).await.unwrap();
    assert_eq!(b.status(&[text, text]).await, [FileStatus::Idle; 2]);
}

#[tokio::test]
async fn file_status_matches_both_queues_across_pages() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    sqlx::query("CREATE TABLE json_each (value TEXT)")
        .execute(&mut a.conn)
        .await
        .unwrap();
    sqlx::query("CREATE TEMP VIEW json_each AS SELECT 1 AS value")
        .execute(&mut a.conn)
        .await
        .unwrap();
    let library = a.credentials.library_id();
    let mut files: Vec<_> = (0..1025u32)
        .map(|n| FileRef::of(&n.to_be_bytes()))
        .collect();
    let mut expected = vec![FileStatus::Idle; files.len()];
    files[1] = FileRef {
        size: 5,
        ..files[0]
    };
    for i in [0, 127, 128, 511, 1024] {
        let file = files[i];
        sqlx::query("INSERT INTO fongo_client_downloads (library, hash, size, queued_at, requested) VALUES (?, ?, ?, 0, 1)")
            .bind(&library.0[..]).bind(&file.hash.0[..]).bind(file.size as i64)
            .execute(&mut a.conn).await.unwrap();
        expected[i] = to_download(true, None);
    }
    // An upload takes precedence over a download for the same reference.
    for i in [128, 255, 256, 512, 1023] {
        let file = files[i];
        sqlx::query(
            "INSERT INTO fongo_client_uploads (library, hash, size, queued_at) VALUES (?, ?, ?, 0)",
        )
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(file.size as i64)
        .execute(&mut a.conn)
        .await
        .unwrap();
        expected[i] = FileStatus::ToUpload { refused: None };
    }
    let mut downloads = [0, 127, 128, 511, 1024].map(|i| (files[i], to_download(true, None)));
    downloads.sort_by_key(|(file, _)| (file.hash, file.size));
    assert_eq!(
        queued_downloads_page(&mut a.conn, library, None, usize::MAX)
            .await
            .unwrap(),
        downloads
    );
    files.extend_from_within(126..130);
    expected.extend_from_within(126..130);
    let start = std::time::Instant::now();
    assert_eq!(a.status(&files).await, expected);
    eprintln!("Attachment status took {:?}", start.elapsed());
}

/// An operation the application runs itself queues its automatic files through `note_files`.
#[tokio::test]
async fn note_files_queues_what_an_operation_added_that_is_fetched_automatically() {
    let server = Server::new();
    server.set_blobs(true);
    let [mut a, _b] = pair(&server).await;
    a.sync(&server).await.unwrap();
    let (cover, text) = (FileRef::of(&bytes(3, 10)), FileRef::of(&bytes(4, 10)));
    a.book("Middlemarch", "cover", cover).await;
    a.book("Romola", "text", text).await;
    let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
    assert_eq!(collected.files.added.len(), 2);
    let library = a.credentials.library_id();
    note_files(&mut a.conn, library, &collected.files, now())
        .await
        .unwrap();
    assert_eq!(
        a.status(&[cover, text]).await,
        [to_download(false, None), FileStatus::Idle]
    );
}

/// Sends one request signed by `dev`'s key: the status and body of the answer, or the error code.
async fn raw(
    server: &Server,
    dev: &Dev,
    method: Method,
    path: String,
    body: Vec<u8>,
) -> Result<Vec<u8>, ErrorCode> {
    let target = format!(
        "/v1/libraries/{}/{path}",
        dev.credentials.library_id().to_hex()
    );
    let nonce = random_request_nonce().unwrap();
    let auth = sign_request(
        dev.credentials.device(),
        method.as_str(),
        &target,
        &body,
        server.time(),
        nonce,
    );
    let response = server
        .send(Request {
            method,
            target,
            headers: auth.headers().into(),
            body,
        })
        .await
        .unwrap();
    if (200..300).contains(&response.status) {
        return Ok(response.body);
    }
    Err(serde_json::from_slice::<ErrorBody>(&response.body)
        .unwrap()
        .code)
}

fn digest(chunks: &std::collections::BTreeMap<u64, Vec<u8>>) -> Vec<u8> {
    let mut digest = BlobDigest::new(chunks.len() as u64);
    for (n, c) in chunks {
        digest.add(*n, HaveChunk::of(*n, c).sha256).unwrap();
    }
    serde_json::to_vec(&CompleteBlob {
        digest: digest.finish().unwrap(),
    })
    .unwrap()
}

fn info(info: BlobInfo) -> Vec<u8> {
    serde_json::to_vec(&info).unwrap()
}

/// The in-memory server answers each blob route as the protocol's table of edges says.
#[tokio::test]
async fn the_servers_blob_routes_answer_at_their_edges_as_the_protocol_says() {
    let server = Server::new();
    server.set_blobs(true);
    server.with(|s| s.caps.max_blob_bytes = Some(3 * SEALED_CHUNK_LEN as u64));
    let [a, _b] = pair(&server).await;
    let keys = a.credentials.library();
    let large = bytes(5, FILE_CHUNK_LEN + 10);
    let (id, blob) = sealed(keys, FileRef::of(&large), &large, server.time());
    let shape = blob.info;
    assert_eq!(shape.chunks, 2);
    let path = |rest: &str| format!("blobs/{}{rest}", id.to_hex());
    let post = |rest: &str, body: Vec<u8>| raw(&server, &a, Method::Post, path(rest), body);

    // Never begun.
    for rest in ["/chunks/0", "/complete"] {
        assert_eq!(
            post(rest, digest(&blob.chunks)).await,
            Err(ErrorCode::BlobNotFound)
        );
    }
    for rest in ["", "/chunks/0"] {
        let got = raw(&server, &a, Method::Get, path(rest), Vec::new()).await;
        assert_eq!(got, Err(ErrorCode::BlobNotFound), "{rest}");
    }
    // Begin: a shape no file has, one too large, then the file's, then another.
    let bad = BlobInfo {
        size: shape.size + 1,
        chunks: 2,
    };
    assert_eq!(post("", info(bad)).await, Err(ErrorCode::MalformedRequest));
    let huge = BlobInfo {
        size: 4 * SEALED_CHUNK_LEN as u64,
        chunks: 4,
    };
    assert!(huge.is_valid());
    assert_eq!(post("", info(huge)).await, Err(ErrorCode::BlobTooLarge));
    let begun: BlobState = serde_json::from_slice(&post("", info(shape)).await.unwrap()).unwrap();
    assert_eq!(
        begun,
        BlobState {
            complete: false,
            have: Vec::new()
        }
    );
    let other = BlobInfo::from(FileRef::of(&bytes(9, 1000)).layout().unwrap());
    assert_eq!(post("", info(other)).await, Err(ErrorCode::BlobMismatch));
    // Chunks: too long, the wrong length, past the last.
    let long = vec![0; SEALED_CHUNK_LEN + 1];
    assert_eq!(post("/chunks/0", long).await, Err(ErrorCode::TooLarge));
    assert_eq!(
        post("/chunks/1", vec![0; 10]).await,
        Err(ErrorCode::MalformedRequest)
    );
    let first = blob.chunks[&0].clone();
    assert_eq!(
        post("/chunks/2", first.clone()).await,
        Err(ErrorCode::MalformedRequest)
    );
    assert_eq!(post("/chunks/0", first.clone()).await, Ok(Vec::new()));
    // Not yet complete: `complete` and reads say so.
    assert_eq!(
        post("/complete", digest(&blob.chunks)).await,
        Err(ErrorCode::BlobIncomplete)
    );
    let got = raw(&server, &a, Method::Get, path("/chunks/0"), Vec::new()).await;
    assert_eq!(got, Err(ErrorCode::BlobIncomplete));
    // A wrong last chunk: the digest of the right ones does not match, and it stays incomplete.
    let mut wrong = blob.chunks[&1].clone();
    wrong[0] ^= 1;
    assert_eq!(post("/chunks/1", wrong).await, Ok(Vec::new()));
    assert_eq!(
        post("/complete", digest(&blob.chunks)).await,
        Err(ErrorCode::BlobMismatch)
    );
    let resumed: BlobState = serde_json::from_slice(&post("", info(shape)).await.unwrap()).unwrap();
    assert_eq!(resumed.have.len(), 2);
    assert!(
        !resumed.have[1].holds(&fongo_sync_client::protocol::SealedChunk {
            index: 1,
            bytes: blob.chunks[&1].clone()
        })
    );
    assert_eq!(
        post("/chunks/1", blob.chunks[&1].clone()).await,
        Ok(Vec::new())
    );
    let done: BlobInfo =
        serde_json::from_slice(&post("/complete", digest(&blob.chunks)).await.unwrap()).unwrap();
    assert_eq!(done, shape);
    // Complete: idempotent, and it never changes.
    let again: BlobState = serde_json::from_slice(&post("", info(shape)).await.unwrap()).unwrap();
    assert!(again.complete && again.have.len() == 2);
    assert_eq!(post("/chunks/0", first.clone()).await, Ok(Vec::new()));
    let mut changed = first.clone();
    changed[5] ^= 1;
    assert_eq!(
        post("/chunks/0", changed).await,
        Err(ErrorCode::BlobMismatch)
    );
    assert!(post("/complete", digest(&blob.chunks)).await.is_ok());
    let got = raw(&server, &a, Method::Get, path("/chunks/0"), Vec::new()).await;
    assert_eq!(got, Ok(first));
    let got = raw(&server, &a, Method::Get, path(""), Vec::new()).await;
    assert_eq!(
        serde_json::from_slice::<BlobInfo>(&got.unwrap()).unwrap(),
        shape
    );

    // `whole`: a body no one-chunk blob has; then a one-chunk file, and the same again.
    let small = bytes(6, 100);
    let (small_id, small_blob) = sealed(keys, FileRef::of(&small), &small, server.time());
    let whole = |body: Vec<u8>| {
        raw(
            &server,
            &a,
            Method::Post,
            format!("blobs/{}/whole", small_id.to_hex()),
            body,
        )
    };
    assert_eq!(whole(vec![0; 39]).await, Err(ErrorCode::MalformedRequest));
    let one = small_blob.chunks[&0].clone();
    assert!(whole(one.clone()).await.is_ok());
    assert!(whole(one.clone()).await.is_ok());
    let mut other_one = one.clone();
    other_one[0] ^= 1;
    assert_eq!(whole(other_one).await, Err(ErrorCode::BlobMismatch));

    // Not entitled: what stores nothing on a complete blob works, every new write is refused.
    server.with(|s| s.entitled = false);
    assert!(post("", info(shape)).await.is_ok());
    assert!(whole(one.clone()).await.is_ok());
    let fresh = bytes(7, 50);
    let (fresh_id, fresh_blob) = sealed(keys, FileRef::of(&fresh), &fresh, server.time());
    let fresh_path = format!("blobs/{}", fresh_id.to_hex());
    let begin_fresh = || {
        raw(
            &server,
            &a,
            Method::Post,
            fresh_path.clone(),
            info(fresh_blob.info),
        )
    };
    assert_eq!(begin_fresh().await, Err(ErrorCode::NotEntitled));
    // Over the allowance, a begin is refused; `complete` works.
    server.with(|s| {
        s.entitled = true;
        s.allowance = Some(0);
    });
    assert_eq!(begin_fresh().await, Err(ErrorCode::QuotaExceeded));
    server.with(|s| s.allowance = None);
    assert!(begin_fresh().await.is_ok());

    // An incomplete upload left idle past `blob_incomplete_days` is dropped by a sweep.
    server.with(|s| s.caps.blob_incomplete_days = Some(2));
    server.advance(3 * DAY);
    server.sweep(a.credentials.library_id());
    let got = raw(
        &server,
        &a,
        Method::Get,
        format!("{fresh_path}/chunks/0"),
        Vec::new(),
    )
    .await;
    assert_eq!(got, Err(ErrorCode::BlobNotFound));
}

fn id_of(dev: &Dev, file: &FileRef) -> BlobId {
    dev.credentials
        .library()
        .file_name_key()
        .blob_id(&file.hash)
}

/// The blob `file` is stored as when sealed honestly.
fn honest(dev: &Dev, bytes: &[u8]) -> support::blobs::Blob {
    sealed(dev.credentials.library(), FileRef::of(bytes), bytes, 0).1
}

fn complete(server: &Server, dev: &Dev, file: &FileRef) -> bool {
    server
        .files(dev.credentials.library_id())
        .is_complete(&id_of(dev, file))
}

fn uploaded(report: &TransferReport) -> (usize, usize, Option<FileRefusal>) {
    (report.done, report.parked, report.stopped)
}

async fn blob_server() -> (Server, [Dev; 2]) {
    let server = Server::new();
    server.set_blobs(true);
    let devs = pair(&server).await;
    (server, devs)
}

/// A file of one chunk goes up in one request; one of three, chunk by chunk; each ends complete,
/// stored exactly as an honest sealing gives it, and leaves the queue.
#[tokio::test]
async fn files_of_one_and_of_three_chunks_are_uploaded_and_leave_the_queue() {
    let (server, [mut a, _b]) = blob_server().await;
    let small = bytes(1, 1000);
    let large = bytes(2, 2 * FILE_CHUNK_LEN + 10);
    let (s, l) = (
        a.write("Middlemarch", "cover", &small).await,
        a.write("Romola", "text", &large).await,
    );
    a.sync(&server).await.unwrap();
    let before = server.with(|s| s.requests.len());
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (2, 0, None), "{report:?}");
    assert_eq!(report.waiting, 0);
    let requests = server.with(|s| s.requests[before..].to_vec());
    let posts = |suffix: &str| {
        requests
            .iter()
            .filter(|(m, t)| *m == Method::Post && t.ends_with(suffix))
            .count()
    };
    assert_eq!((posts("/whole"), posts("/complete")), (1, 1));
    assert_eq!(
        requests
            .iter()
            .filter(|(m, t)| *m == Method::Post && t.contains("/chunks/"))
            .count(),
        3
    );
    let library = a.credentials.library_id();
    for (file, bytes) in [(s, &small), (l, &large)] {
        assert!(complete(&server, &a, &file));
        let stored = server.blob(library, id_of(&a, &file)).unwrap();
        assert_eq!(stored.chunks, honest(&a, bytes).chunks);
    }
    // The writer's own collect reported the files added, so the automatic one waits in the
    // download queue until a download run finds it held.
    assert_eq!(
        a.status(&[s, l]).await,
        [to_download(false, None), FileStatus::Idle]
    );
    // Nothing is due, so a second run sends nothing.
    let before = server.with(|s| s.requests.len());
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 0, None));
    assert_eq!(
        server.with(|s| s.requests.len()) - before,
        1,
        "capabilities only"
    );
}

/// A file the server already holds complete is done by the look's query, without a begin.
#[tokio::test]
async fn a_file_the_server_holds_is_done_without_sending_it() {
    let (server, [mut a, _b]) = blob_server().await;
    let small = bytes(3, 500);
    let file = a.write("Middlemarch", "cover", &small).await;
    server.complete_with(a.credentials.library_id(), a.credentials.library(), &small);
    a.sync(&server).await.unwrap();
    let before = server.with(|s| s.requests.len());
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    let sent: Vec<String> =
        server.with(|s| s.requests[before..].iter().map(|r| r.1.clone()).collect());
    assert!(
        sent.iter().all(|t| !t.contains(&id_of(&a, &file).to_hex())),
        "{sent:?}"
    );
}

/// A reference written before its bytes are in the store parks as not held; once the bytes
/// arrive, a later run uploads it. One this device sent and no longer names still waits, since
/// another device may name it.
#[tokio::test]
async fn a_file_not_yet_in_the_store_waits_even_once_nothing_here_names_it() {
    let (server, [mut a, _b]) = blob_server().await;
    let late = bytes(4, 300);
    let file = FileRef::of(&late);
    a.book("Middlemarch", "cover", file).await;
    a.sync(&server).await.unwrap();
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (0, 1, None));
    assert_eq!(
        a.status(&[file]).await,
        [FileStatus::ToUpload {
            refused: Some(FileRefusal::NotHeld)
        }]
    );
    a.store.put(&late);
    assert_eq!(
        uploaded(&a.upload(&server).await.unwrap()),
        (0, 0, None),
        "not due yet"
    );
    server.advance(3_600);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &a, &file));

    let gone = FileRef::of(&bytes(5, 300));
    a.book("Romola", "cover", gone).await;
    a.sync(&server).await.unwrap();
    sqlx::query("UPDATE books SET cover = NULL WHERE title = 'Romola'")
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 1, None));
    assert_eq!(
        a.status(&[gone]).await,
        [FileStatus::ToUpload {
            refused: Some(FileRefusal::NotHeld)
        }]
    );
    assert!(!complete(&server, &a, &gone));
}

/// Bytes in the store that are not what the reference names are never completed, whether of one
/// chunk or of several, and the file waits as not held; the device holding the right bytes
/// completes it.
#[tokio::test]
async fn bytes_that_are_not_the_referenced_file_are_never_completed() {
    let (server, [mut a, mut b]) = blob_server().await;
    for len in [700, FILE_CHUNK_LEN + 700] {
        let right = bytes(6, len);
        let file = FileRef::of(&right);
        let mut wrong = right.clone();
        *wrong.last_mut().unwrap() ^= 1;
        a.store.with(|s| s.held.insert(file, wrong));
        a.book("Middlemarch", "cover", file).await;
        a.sync(&server).await.unwrap();
        let report = a.upload(&server).await.unwrap();
        assert_eq!(uploaded(&report), (0, 1, None), "{len}");
        assert!(!complete(&server, &a, &file));
        let posted = server.count(
            Method::Post,
            &format!(
                "/v1/libraries/{}/blobs/{}/complete",
                a.credentials.library_id().to_hex(),
                id_of(&a, &file).to_hex()
            ),
        );
        assert_eq!(posted, 0);
        // The other device holds the file and completes it.
        b.store.put(&right);
        b.sync(&server).await.unwrap();
        let library = b.credentials.library_id();
        sqlx::query(
            "INSERT INTO fongo_client_uploads (library, hash, size, queued_at) VALUES (?, ?, ?, 0)",
        )
        .bind(&library.0[..])
        .bind(&file.hash.0[..])
        .bind(file.size as i64)
        .execute(&mut b.conn)
        .await
        .unwrap();
        b.upload(&server).await.unwrap();
        assert!(complete(&server, &a, &file), "{len}");
        assert_eq!(
            server
                .blob(a.credentials.library_id(), id_of(&a, &file))
                .unwrap()
                .chunks,
            honest(&a, &right).chunks
        );
    }
}

/// Once the initial reference walk is complete, uploading a queued file
/// should use the reader that established it was available.
#[tokio::test]
async fn queued_uploads_open_each_file_once_per_attempt() {
    let (server, [mut a, _]) = blob_server().await;
    let small = a.write("Romola", "text", b"small").await;
    let large = a
        .write("Middlemarch", "text", &bytes(71, FILE_CHUNK_LEN + 17))
        .await;
    a.sync(&server).await.unwrap();
    a.upload_up_to(&server, 0).await.unwrap();
    a.store.with(|s| {
        s.opened.clear();
        s.read = 0;
    });
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (2, 0, None));
    for file in [small, large] {
        assert!(complete(&server, &a, &file));
        assert_eq!(
            a.store
                .with(|s| s.opened.iter().filter(|f| **f == file).count()),
            1
        );
    }
    assert_eq!(a.store.with(|s| s.read), small.size + large.size);
}

/// A server whose `have` names chunks it does not hold gets one mismatch at `complete`; the
/// uploader begins again sending every chunk, and completes. One that keeps lying is set aside,
/// and every digest sent is the honest one.
#[tokio::test]
async fn a_server_lying_about_what_it_holds_gets_every_chunk_and_the_honest_digest() {
    let (server, [mut a, _b]) = blob_server().await;
    let large = bytes(7, FILE_CHUNK_LEN + 99);
    let honest_chunks = honest(&a, &large).chunks;
    let claim = HaveChunk::of(0, &honest_chunks[&0]);
    server.lie_have(move |_, state| {
        if state.have.is_empty() {
            state.have.push(claim);
        }
    });
    let file = a.write("Middlemarch", "text", &large).await;
    a.sync(&server).await.unwrap();
    a.upload_up_to(&server, 0).await.unwrap();
    a.store.with(|s| s.opened.clear());
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (1, 0, None), "{report:?}");
    // The second attempt must start with a fresh reader at offset zero.
    assert_eq!(a.store.with(|s| s.opened.clone()), [file, file]);
    let stored = server
        .blob(a.credentials.library_id(), id_of(&a, &file))
        .unwrap();
    assert_eq!(stored.chunks, honest_chunks);

    // Always lying, about a chunk it holds wrongly: set aside after two attempts.
    let other = bytes(8, FILE_CHUNK_LEN + 99);
    let other_chunks = honest(&a, &other).chunks;
    let claim = HaveChunk::of(0, &other_chunks[&0]);
    server.store_wrong(|_, n, bytes| {
        if n == 0 {
            bytes[0] ^= 1;
        }
    });
    server.lie_have(move |_, state| {
        state.have.retain(|h| h.n != 0);
        state.have.push(claim);
    });
    let file = a.write("Romola", "text", &other).await;
    a.sync(&server).await.unwrap();
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (0, 1, None), "{report:?}");
    assert!(!complete(&server, &a, &file));
    assert_eq!(
        a.status(&[file]).await,
        [FileStatus::ToUpload { refused: None }]
    );
}

/// Refusals for the whole library stop the run with the refusal noted, and rows still sync; a
/// file too large for the server waits a day.
#[tokio::test]
async fn refusals_for_the_library_stop_uploads_and_rows_still_sync() {
    let (server, [mut a, mut b]) = blob_server().await;
    let file = a.write("Middlemarch", "cover", &bytes(9, 100)).await;
    a.sync(&server).await.unwrap();
    for (set, refusal) in [
        (0, FileRefusal::NotEntitled),
        (1, FileRefusal::OverAllowance),
        (2, FileRefusal::LibraryFull),
    ] {
        server.with(|s| match set {
            0 => s.entitled = false,
            1 => s.allowance = Some(0),
            _ => {
                s.max_records = Some(0);
                for library in s.libraries.values_mut() {
                    library.files.claims.clear();
                }
            }
        });
        let report = a.upload(&server).await.unwrap();
        assert_eq!(report.stopped, Some(refusal));
        assert_eq!(
            a.status(&[file]).await,
            [FileStatus::ToUpload {
                refused: Some(refusal)
            }]
        );
        server.with(|s| {
            s.entitled = true;
            s.allowance = None;
            s.max_records = None;
        });
    }
    b.sync(&server).await.unwrap();
    assert_eq!(b.status(&[file]).await, [to_download(false, None)]);
    server.with(|s| s.caps.max_blob_bytes = Some(10));
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (0, 1, None));
    assert_eq!(
        a.status(&[file]).await,
        [FileStatus::ToUpload {
            refused: Some(FileRefusal::TooLarge)
        }]
    );
    server.with(|s| s.caps.max_blob_bytes = None);
    server.advance(86_400);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
}

/// `queued_uploads` lists each content still to be sent from here, queued or parked after a
/// refusal, until it is uploaded; nothing before the client's tables exist, and nothing of another
/// library.
#[tokio::test]
async fn queued_uploads_lists_what_is_still_to_send_queued_or_parked() {
    let (server, [mut a, _b]) = blob_server().await;
    let library = a.credentials.library_id();
    let queued = async |a: &mut Dev| queued_uploads(&mut a.conn, library).await.unwrap();
    assert!(queued(&mut a).await.is_empty());
    let cover = a.write("Middlemarch", "cover", &bytes(1, 100)).await;
    let text = a.write("Romola", "text", &bytes(2, 200)).await;
    a.book("Felix Holt", "cover", cover).await;
    a.sync(&server).await.unwrap();
    let mut both = vec![cover.hash, text.hash];
    both.sort();
    assert_eq!(queued(&mut a).await, both);
    let other = fongo_sync_client::protocol::LibraryId([9; 16]);
    assert!(queued_uploads(&mut a.conn, other).await.unwrap().is_empty());

    server.with(|s| s.caps.max_blob_bytes = Some(10));
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 2, None));
    assert_eq!(queued(&mut a).await, both);
    assert_eq!(
        queued_uploads_page(&mut a.conn, library, None, 1)
            .await
            .unwrap(),
        both[..1]
    );
    assert_eq!(
        queued_uploads_page(&mut a.conn, library, Some(both[0]), 1)
            .await
            .unwrap(),
        both[1..]
    );
    server.with(|s| s.caps.max_blob_bytes = None);
    server.advance(86_400);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (2, 0, None));
    assert!(queued(&mut a).await.is_empty());
}

#[tokio::test]
async fn upload_pages_seek_past_earlier_hashes_and_group_sizes() {
    let (server, [mut a, _]) = blob_server().await;
    let id = a.credentials.library_id();
    let page = async |a: &mut Dev, after, limit| {
        queued_uploads_page(&mut a.conn, id, after, limit)
            .await
            .unwrap()
    };
    assert!(page(&mut a, None, 2).await.is_empty());
    a.sync(&server).await.unwrap();
    let last = ContentHash([255; 32]);
    let cursor = ContentHash([254; 32]);
    for hash in [cursor, last] {
        sqlx::query(
            "INSERT INTO fongo_client_uploads (library, hash, size, queued_at)
            VALUES (?1, ?2, 1, 0), (?1, ?2, 2, 0)",
        )
        .bind(&id.0[..])
        .bind(&hash.0[..])
        .execute(&mut a.conn)
        .await
        .unwrap();
    }
    assert!(page(&mut a, None, 0).await.is_empty());
    assert_eq!(page(&mut a, None, usize::MAX).await, [cursor, last]);
    assert!(page(&mut a, Some(last), 1).await.is_empty());
    let tail = async |a: &mut Dev| {
        assert_eq!(page(a, Some(cursor), 1).await, [last]);
    };
    tail(&mut a).await;
    let (_, small) = a.sqlite_cost(tail).await;
    sqlx::query(
        "WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<4096)
        INSERT INTO fongo_client_uploads (library, hash, size, queued_at)
        SELECT ?, CAST(printf('%032d', n) AS BLOB), 1, 0 FROM ids",
    )
    .bind(&id.0[..])
    .execute(&mut a.conn)
    .await
    .unwrap();
    let (_, large) = a.sqlite_cost(tail).await;
    assert!(large <= small + 100, "{small}, {large}");
    assert_eq!(queued_uploads(&mut a.conn, id).await.unwrap().len(), 4098);
}

fn rate_limited(error: &Error) -> bool {
    error.is_temporary()
        && error.standing().is_none()
        && matches!(
            error,
            Error::Server {
                code: ErrorCode::RateLimited,
                ..
            }
        )
}

/// A server over a temporary limit mid-run stops the run as temporary: no file is parked or
/// marked, nothing reads as over the allowance, and the next run finishes every file at once.
#[tokio::test]
async fn a_rate_limited_upload_stops_and_the_next_run_finishes() {
    let (server, [mut a, _b]) = blob_server().await;
    let files = [
        a.write("Middlemarch", "cover", &bytes(31, 300)).await,
        a.write("Romola", "cover", &bytes(32, 400)).await,
        a.write("Felix Holt", "text", &bytes(33, 2 * FILE_CHUNK_LEN + 5))
            .await,
    ];
    a.sync(&server).await.unwrap();
    // The first run's walk of the state's references opens each file: walk it first.
    a.download(&server).await.unwrap();
    // Once one file is complete, every later write of a blob is over the limit.
    let mut finished = false;
    server.rate_limit_if(move |r| {
        let write = r.method == Method::Post
            && r.target.contains("/blobs/")
            && !r.target.ends_with("/query");
        let limited = write && finished;
        finished |= r.target.ends_with("/whole") || r.target.ends_with("/complete");
        limited
    });
    let error = a.upload(&server).await.unwrap_err();
    assert!(rate_limited(&error), "{error:?}");
    server.behave();
    let held = files.map(|f| complete(&server, &a, &f));
    assert_eq!(held.iter().filter(|h| **h).count(), 1, "{held:?}");
    for (file, held) in files.iter().zip(held) {
        if !held {
            assert_eq!(
                a.status(&[*file]).await,
                [FileStatus::ToUpload { refused: None }]
            );
        }
    }
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (2, 0, None), "{report:?}");
    assert!(files.iter().all(|f| complete(&server, &a, f)));
}

/// A download run stopped by a temporary limit parks nothing, and the next one finishes.
#[tokio::test]
async fn a_rate_limited_download_stops_and_the_next_run_finishes() {
    let (server, [mut a, mut b]) = blob_server().await;
    let small = bytes(34, 300);
    let large = bytes(35, 2 * FILE_CHUNK_LEN + 9);
    let files = [
        a.write("Middlemarch", "cover", &small).await,
        a.write("Romola", "cover", &large).await,
    ];
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    server.rate_limit_if(|r| r.method == Method::Get && r.target.ends_with("/chunks/1"));
    let error = b.download(&server).await.unwrap_err();
    assert!(rate_limited(&error), "{error:?}");
    server.behave();
    for status in b.status(&files).await {
        assert!(
            matches!(
                status,
                FileStatus::ToDownload { refused: None, .. } | FileStatus::Idle
            ),
            "{status:?}"
        );
    }
    assert!(!b.store.holds(&files[1]));
    let report = b.download(&server).await.unwrap();
    assert_eq!(report.parked, 0, "{report:?}");
    assert_eq!(b.store.get(&files[0]), Some(small));
    assert_eq!(b.store.get(&files[1]), Some(large));
}

/// A gateway's answers where the server behind it is down or too slow for it, and a server's own
/// failure.
fn outages() -> [Response; 4] {
    let answer = |status, kind: &str, body: Vec<u8>| Response {
        status,
        headers: vec![("content-type".into(), kind.into())],
        body,
    };
    let internal = serde_json::to_vec(&ErrorBody::new(ErrorCode::Internal)).unwrap();
    [
        answer(502, "text/html", b"<h1>Bad gateway</h1>".to_vec()),
        answer(408, "text/html", b"<h1>Request timeout</h1>".to_vec()),
        answer(425, "text/html", b"<h1>Too early</h1>".to_vec()),
        answer(500, "application/json", internal),
    ]
}

/// Whether a request is about one file's bytes, and not which files the server holds.
fn moves_a_file(r: &Request) -> bool {
    r.target.contains("/blobs/") && !r.target.ends_with("/query")
}

/// A server that fails at every file stops the run at the first: none is set aside, and the next
/// run finishes every file at once.
#[tokio::test]
async fn an_upload_the_server_fails_at_stops_and_the_next_run_finishes() {
    for outage in outages() {
        let (server, [mut a, _b]) = blob_server().await;
        let files = [
            a.write("Middlemarch", "cover", &bytes(31, 300)).await,
            a.write("Romola", "cover", &bytes(32, 400)).await,
            a.write("Felix Holt", "text", &bytes(33, 2 * FILE_CHUNK_LEN + 5))
                .await,
        ];
        a.sync(&server).await.unwrap();
        let status = outage.status;
        server.respond(move |r| moves_a_file(r).then(|| outage.clone()));
        let error = a.upload(&server).await;
        assert!(
            matches!(error, Err(Error::Server { status: s, .. }) if s == status),
            "{error:?}"
        );
        server.behave();
        let report = a.upload(&server).await.unwrap();
        assert_eq!(uploaded(&report), (3, 0, None), "{report:?}");
        assert!(files.iter().all(|f| complete(&server, &a, f)));
    }
}

/// The same of downloads, one of which had failed on its own before.
#[tokio::test]
async fn a_download_the_server_fails_at_stops_and_the_next_run_finishes() {
    for outage in outages() {
        let (server, [mut a, mut b]) = blob_server().await;
        let small = a.write("Middlemarch", "cover", &bytes(34, 300)).await;
        let large = bytes(35, 2 * FILE_CHUNK_LEN + 9);
        let large = a.write("Romola", "cover", &large).await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        // Not on the server yet: each is set aside, and is due again a day later.
        for _ in 0..4 {
            assert_eq!(b.download(&server).await.unwrap().parked, 2);
            server.with(|s| s.now += DAY);
        }
        a.upload(&server).await.unwrap();
        let status = outage.status;
        server.respond(move |r| moves_a_file(r).then(|| outage.clone()));
        let error = b.download(&server).await;
        assert!(
            matches!(error, Err(Error::Server { status: s, .. }) if s == status),
            "{error:?}"
        );
        server.behave();
        let report = b.download(&server).await.unwrap();
        assert_eq!((report.done, report.parked), (2, 0), "{report:?}");
        assert!(b.store.holds(&small) && b.store.holds(&large));
    }
}

/// A rate limit a gateway answers for the server, in a body that is not the protocol's.
fn gateway_limit() -> Response {
    Response {
        status: 429,
        headers: vec![("content-type".into(), "text/html".into())],
        body: b"<h1>Too many requests</h1>".to_vec(),
    }
}

/// A gateway over its rate limit stops an upload run as the server's own limit does: it says
/// nothing about the file, so none is set aside, and the next run finishes every file at once.
#[tokio::test]
async fn an_upload_a_gateway_rate_limits_stops_and_the_next_run_finishes() {
    let (server, [mut a, _b]) = blob_server().await;
    let files = [
        a.write("Middlemarch", "cover", &bytes(31, 300)).await,
        a.write("Felix Holt", "text", &bytes(33, 2 * FILE_CHUNK_LEN + 5))
            .await,
    ];
    a.sync(&server).await.unwrap();
    server.respond(|r| moves_a_file(r).then(gateway_limit));
    // More runs than set aside a file the server fails at.
    for _ in 0..4 {
        let result = a.upload(&server).await;
        assert!(result.as_ref().is_err_and(rate_limited), "{result:?}");
    }
    server.behave();
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (2, 0, None), "{report:?}");
    assert!(files.iter().all(|f| complete(&server, &a, f)));
}

/// The same of downloads.
#[tokio::test]
async fn a_download_a_gateway_rate_limits_stops_and_the_next_run_finishes() {
    let (server, [mut a, mut b]) = blob_server().await;
    let small = a.write("Middlemarch", "cover", &bytes(34, 300)).await;
    let large = bytes(35, 2 * FILE_CHUNK_LEN + 9);
    let large = a.write("Romola", "cover", &large).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    server.respond(|r| moves_a_file(r).then(gateway_limit));
    for _ in 0..4 {
        let result = b.download(&server).await;
        assert!(result.as_ref().is_err_and(rate_limited), "{result:?}");
    }
    server.behave();
    let report = b.download(&server).await.unwrap();
    assert_eq!((report.done, report.parked), (2, 0), "{report:?}");
    assert!(b.store.holds(&small) && b.store.holds(&large));
}

/// A refusal with a code this build does not know is not the server failing: it sets the file it
/// answers aside, and the run goes on.
#[tokio::test]
async fn a_refusal_of_no_known_code_parks_only_the_affected_upload() {
    let (server, [mut a, _b]) = blob_server().await;
    let refused = a.write("Middlemarch", "cover", &bytes(44, 300)).await;
    a.write("Romola", "cover", &bytes(45, 400)).await;
    a.sync(&server).await.unwrap();
    let id = id_of(&a, &refused).to_hex();
    server.respond(move |r| {
        (moves_a_file(r) && r.target.contains(&id)).then(|| Response {
            status: 422,
            headers: Vec::new(),
            body: br#"{"code":"from_a_later_version"}"#.to_vec(),
        })
    });
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (1, 1, None), "{report:?}");
}

/// A code the server states is acted on whatever the status: here a request timeout's.
#[tokio::test]
async fn a_known_code_sent_with_a_request_timeout_is_the_one_acted_on() {
    let (server, [mut a, _b]) = blob_server().await;
    a.write("Middlemarch", "cover", &bytes(46, 300)).await;
    a.sync(&server).await.unwrap();
    server.respond(|r| {
        moves_a_file(r).then(|| Response {
            status: 408,
            headers: Vec::new(),
            body: serde_json::to_vec(&ErrorBody::new(ErrorCode::QuotaExceeded)).unwrap(),
        })
    });
    let report = a.upload(&server).await.unwrap();
    assert_eq!(report.stopped, Some(FileRefusal::OverAllowance));
}

/// One file the server fails at every time is set aside by the third run that comes to it, which
/// goes on to the files behind it.
#[tokio::test]
async fn a_file_the_server_always_fails_at_holds_the_others_up_for_two_runs() {
    let (server, [mut a, mut b]) = blob_server().await;
    let covers = [(41, 300), (42, 400), (43, 500)].map(|(n, len)| bytes(n, len));
    let mut files = Vec::new();
    for cover in &covers {
        files.push(a.write("Middlemarch", "cover", cover).await);
        a.sync(&server).await.unwrap();
        server.with(|s| s.now += 1);
    }
    let fails_at = |file: &FileRef| {
        let [.., internal] = outages();
        let id = id_of(&a, file).to_hex();
        move |r: &Request| (moves_a_file(r) && r.target.contains(&id)).then(|| internal.clone())
    };
    let (first, second) = (fails_at(&files[0]), fails_at(&files[0]));

    server.respond(first);
    for _ in 0..2 {
        assert!(a.upload(&server).await.is_err());
        assert_eq!(a.queue("fongo_client_uploads").await[0].tries, 0);
    }
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (2, 1, None), "{report:?}");
    assert_eq!(a.upload(&server).await.unwrap().waiting, 0);
    server.behave();
    server.with(|s| s.now += 3_600);
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (1, 0, None), "{report:?}");

    b.sync(&server).await.unwrap();
    server.respond(second);
    for _ in 0..2 {
        assert!(b.download(&server).await.is_err());
        assert_eq!(b.queue("fongo_client_downloads").await[0].tries, 0);
    }
    let report = b.download(&server).await.unwrap();
    assert_eq!((report.done, report.parked), (2, 1), "{report:?}");
    server.behave();
    server.with(|s| s.now += 3_600);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(files.iter().all(|f| b.store.holds(f)));
}

/// A temporary limit met while settling, after the rows went through, is noted as a failure that
/// the next sync tries again, never as a refusal of the library, and the next sync settles.
#[tokio::test]
async fn a_rate_limited_settle_waits_for_the_next_sync() {
    let (server, [mut a, _b]) = blob_server().await;
    a.write("Middlemarch", "cover", &bytes(36, 300)).await;
    server.rate_limit_if(|r| r.target.ends_with("/settled"));
    let report = a.sync(&server).await.unwrap();
    assert_eq!(
        (report.files.refused, report.files.settled),
        (None, None),
        "{report:?}"
    );
    assert!(report.files.failed.is_some(), "{report:?}");
    server.behave();
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.refused, None, "{report:?}");
    assert!(report.files.settled.is_some(), "{report:?}");
}

/// A file uploaded that nothing refers to becomes a candidate to retire, so it is retired.
#[tokio::test]
async fn an_upload_nothing_refers_to_becomes_a_candidate_to_retire() {
    let (server, [mut a, _b]) = blob_server().await;
    let file = a.write("Middlemarch", "cover", &bytes(10, 100)).await;
    a.sync(&server).await.unwrap();
    sqlx::query("UPDATE books SET cover = NULL")
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    sqlx::query("DELETE FROM fongo_client_retiring")
        .execute(&mut a.conn)
        .await
        .unwrap();
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    let kept: Vec<Vec<u8>> = sqlx::query_scalar("SELECT hash FROM fongo_client_retiring")
        .fetch_all(&mut a.conn)
        .await
        .unwrap();
    assert_eq!(kept, [file.hash.0.to_vec()]);
}

/// An upload left part-way, with one chunk stored rightly and one wrongly, is resumed: the chunk
/// whose stored hash is that of the chunk sealed here is skipped, the other sent again, and one
/// `complete` finishes it.
#[tokio::test]
async fn a_resumed_upload_skips_exactly_the_chunks_the_server_holds_byte_for_byte() {
    let (server, [mut a, _b]) = blob_server().await;
    let large = bytes(11, FILE_CHUNK_LEN + 300);
    let blob = honest(&a, &large);
    let file = FileRef::of(&large);
    let id = id_of(&a, &file).to_hex();
    let post = |rest: String, body: Vec<u8>| raw(&server, &a, Method::Post, rest, body);
    post(format!("blobs/{id}"), info(blob.info)).await.unwrap();
    let mut wrong = blob.chunks[&0].clone();
    wrong[9] ^= 1;
    post(format!("blobs/{id}/chunks/0"), wrong).await.unwrap();
    post(format!("blobs/{id}/chunks/1"), blob.chunks[&1].clone())
        .await
        .unwrap();
    a.write("Middlemarch", "text", &large).await;
    a.sync(&server).await.unwrap();
    let before = server.with(|s| s.requests.len());
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (1, 0, None));
    let sent: Vec<String> = server.with(|s| {
        s.requests[before..]
            .iter()
            .filter(|(m, _)| *m == Method::Post)
            .map(|(_, t)| t.rsplit(&id).next().unwrap().to_string())
            .filter(|t| !t.contains("/query"))
            .collect()
    });
    assert_eq!(sent, ["", "/chunks/0", "/complete"]);
    assert_eq!(report.bytes, blob.chunks[&0].len() as u64);
    let library = a.credentials.library_id();
    assert_eq!(
        server.blob(library, id_of(&a, &file)).unwrap().chunks,
        blob.chunks
    );
}

/// The device that lacks a file downloads the automatic one as it appears, and the on-demand one
/// only when asked; each is accepted with exactly the bytes it names.
#[tokio::test]
async fn automatic_files_download_as_they_appear_and_on_demand_ones_when_asked() {
    let (server, [mut a, mut b]) = blob_server().await;
    let (small, large) = (bytes(20, 2000), bytes(21, FILE_CHUNK_LEN + 5));
    let cover = a.write("Middlemarch", "cover", &small).await;
    let text = a.write("Middlemarch", "text", &large).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let report = b.download(&server).await.unwrap();
    assert_eq!((report.done, report.parked, report.waiting), (1, 0, 0));
    assert_eq!(b.store.get(&cover), Some(small));
    assert!(!b.store.holds(&text));
    assert_eq!(b.status(&[cover, text]).await, [FileStatus::Idle; 2]);
    assert_eq!(b.fetch(&server, text).await.unwrap(), FileStatus::Idle);
    assert_eq!(b.store.get(&text), Some(large));
    assert_eq!(b.accepted(), [(cover, true), (text, true)]);
    // A file nothing refers to is not fetched, and nothing is recorded.
    let other = FileRef::of(&bytes(22, 10));
    assert_eq!(b.fetch(&server, other).await.unwrap(), FileStatus::Idle);
    assert_eq!(b.status(&[other]).await, [FileStatus::Idle]);
    // The writer's own row is dropped once a run finds the file held.
    assert_eq!(a.download(&server).await.unwrap().done, 1);
    assert_eq!(a.status(&[cover]).await, [FileStatus::Idle]);
}

/// A server that adds fields a later version of the protocol may to every object of every JSON
/// answer, error bodies included, is understood throughout: creating and joining, syncing,
/// uploading, downloading and fetching, the device list and the library's status.
#[tokio::test]
async fn answers_with_fields_from_a_later_version_are_understood() {
    let server = Server::new();
    server.set_blobs(true);
    server.with(|s| s.widen = true);
    let [mut a, mut b] = pair(&server).await;
    let (small, large) = (bytes(30, 2000), bytes(31, FILE_CHUNK_LEN + 5));
    let cover = a.write("Middlemarch", "cover", &small).await;
    let text = a.write("Middlemarch", "text", &large).await;
    a.sync(&server).await.unwrap();
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (2, 0, None));
    b.sync(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.fetch(&server, text).await.unwrap(), FileStatus::Idle);
    assert_eq!(b.accepted(), [(cover, true), (text, true)]);
    assert_eq!(b.may_drop(&server, &[cover]).await, [false]);
    let devices = list_devices(&server, &a.credentials, now).await.unwrap();
    assert_eq!(devices.live().count(), 2);
    assert!(
        library_status(&server, &a.credentials, now)
            .await
            .unwrap()
            .entitled
    );
    // A refusal's body is widened too, and still read by its code.
    server.with(|s| s.caps.device_removal = true);
    let recovery = DeviceId::of(
        &a.credentials
            .library()
            .recovery_signing_key()
            .verifying_key(),
    );
    let refused = remove_device(&server, &a.credentials, recovery, now).await;
    assert!(
        matches!(
            refused,
            Err(Error::Server {
                code: ErrorCode::Forbidden,
                ..
            })
        ),
        "{refused:?}"
    );
}

/// A file asked for before it is on the server waits as not on the server, with the request
/// kept; once uploaded, a later download run fetches it, whatever its mode.
#[tokio::test]
async fn a_request_for_a_file_not_on_the_server_is_finished_by_a_later_run() {
    let (server, [mut a, mut b]) = blob_server().await;
    let large = bytes(23, 900);
    let text = a.write("Middlemarch", "text", &large).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(
        b.fetch(&server, text).await.unwrap(),
        FileStatus::ToDownload {
            chunks_done: 0,
            chunks: 1,
            requested: true,
            refused: Some(FileRefusal::NotOnServer)
        }
    );
    a.upload(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 0, "backing off");
    server.advance(3_600);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.store.get(&text), Some(large));
}

/// The times `dev` asks the server for a file, with a run at each time one is due, for `days` after
/// the first, in seconds after it: each asks for the file once.
async fn asks_until_given_up(
    server: &Server,
    dev: &mut Dev,
    file: &FileRef,
    days: u64,
) -> Vec<u64> {
    let (start, id) = (server.time(), id_of(dev, file).to_hex());
    let mut asks = Vec::new();
    while server.time() < start + days * DAY {
        let before = server.with(|s| s.requests.len());
        assert_eq!(dev.download(server).await.unwrap().parked, 1);
        let asked = server.with(|s| {
            let sent = &s.requests[before..];
            sent.iter().filter(|(_, t)| t.contains(&id)).count()
        });
        assert_eq!(asked, 1);
        asks.push(server.time() - start);
        let due = dev.queue("fongo_client_downloads").await[0].retry_at;
        server.with(|s| s.now = due as u64);
    }
    asks
}

/// A device that reads an envelope before the device that sent it has uploaded the file it names
/// has the file a quarter of a minute later, having asked for it once in vain.
#[tokio::test]
async fn a_file_asked_for_just_before_its_upload_comes_within_seconds() {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(26, 900);
    let cover = a.write("Middlemarch", "cover", &data).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let before = server.with(|s| s.requests.len());
    assert_eq!(b.download(&server).await.unwrap().parked, 1);
    let id = id_of(&b, &cover).to_hex();
    let asked = move |s: &Server| {
        s.with(|s| {
            let sent = &s.requests[before..];
            sent.iter()
                .filter(|(m, t)| *m == Method::Get && t.contains(&id))
                .count()
        })
    };
    assert_eq!(asked(&server), 1);
    a.upload(&server).await.unwrap();
    server.advance(14);
    assert_eq!(b.download(&server).await.unwrap().done, 0, "not due yet");
    assert_eq!(asked(&server), 1);
    server.advance(1);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(asked(&server), 3, "its description again, and its chunk");
    assert_eq!(b.store.get(&cover), Some(data));
}

/// A file whose uploader never comes back is asked for nine times on the first day, five of them
/// in the first half hour, and soon once a day.
#[tokio::test]
async fn a_file_that_never_comes_is_soon_asked_for_once_a_day() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(27, 900)).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let asks = asks_until_given_up(&server, &mut b, &cover, 5).await;
    let waits: Vec<u64> = asks.windows(2).map(|w| w[1] - w[0]).collect();
    let hours = [1, 2, 4, 8, 16, 24, 24, 24].map(|h| h * 3_600);
    assert_eq!(waits, [&[15, 60, 240, 960][..], &hours].concat());
    assert_eq!(asks.iter().filter(|&&at| at < DAY).count(), 9);
}

/// The short waits for a file that is not there yet do not count towards the wait after a failure
/// of another kind, nor does such a failure bring them back.
#[tokio::test]
async fn short_waits_for_a_file_not_there_yet_lengthen_no_other_wait() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(28, 900)).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let wait = async |b: &mut Dev| {
        assert_eq!(b.download(&server).await.unwrap().parked, 1);
        let wait = b.queue("fongo_client_downloads").await[0].retry_at as u64 - server.time();
        server.advance(wait);
        wait
    };
    for expected in [15, 60, 240, 960] {
        assert_eq!(wait(&mut b).await, expected);
    }
    b.store.fail_at(Some(1));
    assert_eq!(wait(&mut b).await, 3_600, "the store's first failure");
    b.store.fail_at(None);
    for expected in [2, 4] {
        assert_eq!(wait(&mut b).await, expected * 3_600);
    }
    b.store.fail_at(Some(1));
    assert_eq!(wait(&mut b).await, 8 * 3_600);
    b.store.fail_at(None);
    a.upload(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&cover));
}

/// A download that stops after a chunk resumes after the last chunk made durable; one whose
/// unsynced writes a crash lost, or turned to zeros, is still never accepted wrongly.
#[tokio::test]
async fn a_download_resumes_after_the_last_durable_chunk() {
    let (server, [mut a, mut b]) = blob_server().await;
    let large = bytes(24, 2 * FILE_CHUNK_LEN + 77);
    let cover = a.write("Middlemarch", "cover", &large).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    server.fail_if(|r| r.method == Method::Get && r.target.ends_with("/chunks/2"));
    assert!(matches!(
        b.download(&server).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    assert_eq!(
        b.status(&[cover]).await,
        [FileStatus::ToDownload {
            chunks_done: 2,
            chunks: 3,
            requested: false,
            refused: None
        }]
    );
    let before = server.with(|s| s.requests.len());
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    let chunks = server.with(|s| {
        s.requests[before..]
            .iter()
            .filter(|(_, t)| t.contains("/chunks/"))
            .count()
    });
    assert_eq!(chunks, 1);
    assert_eq!(b.store.with(|s| s.syncs), 3, "one sync per chunk");
    assert_eq!(b.store.get(&cover), Some(large.clone()));

    // A crash that turns unsynced writes into zeros behind a recorded progress: the final check
    // finds it, and a later run fetches the file again.
    let other = bytes(25, 2 * FILE_CHUNK_LEN + 9);
    let second = a.write("Romola", "cover", &other).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    server.fail_if(|r| r.method == Method::Get && r.target.ends_with("/chunks/2"));
    assert!(b.download(&server).await.is_err());
    server.behave();
    b.store.with(|s| {
        let (_, (durable, _)) = s.partials.iter_mut().find(|(k, _)| k.0 == second).unwrap();
        durable[5] ^= 1;
    });
    b.store.crash(false);
    let report = b.download(&server).await.unwrap();
    assert_eq!((report.done, report.parked), (0, 1));
    assert!(!b.store.holds(&second));
    server.advance(3_600);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.store.get(&second), Some(other));
    assert!(b.accepted().iter().all(|(_, right)| *right));
}

/// A restored partial can be shorter than the queue remembers. Reuse
/// complete chunks only, including across a second interruption.
#[tokio::test]
async fn a_shortened_partial_keeps_its_complete_chunks() {
    let (server, [mut a, mut b]) = blob_server().await;
    let bytes = bytes(31, 2 * FILE_CHUNK_LEN + 17);
    let file = a.write("Romola", "cover", &bytes).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();

    server.fail_if(|r| r.method == Method::Get && r.target.ends_with("/chunks/2"));
    assert!(matches!(
        b.download(&server).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    b.store.with(|s| {
        let (durable, _) = s.partials.values_mut().next().unwrap();
        assert_eq!(durable.len(), 2 * FILE_CHUNK_LEN);
        durable.truncate(FILE_CHUNK_LEN + 13);
    });
    b.store.crash(false);

    // Even a metadata request can fail. Progress must already describe
    // the restored bytes, without waiting for a successful response.
    server.fail_if(|r| r.target.contains("/blobs/"));
    assert!(matches!(
        b.download(&server).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    assert_eq!(b.queue("fongo_client_downloads").await[0].progress, 1);

    server.fail_if(|r| r.method == Method::Get && r.target.ends_with("/chunks/1"));
    assert!(matches!(
        b.download(&server).await,
        Err(Error::Transport(_))
    ));
    server.behave();
    assert!(!b.store.holds(&file));
    assert_eq!(b.queue("fongo_client_downloads").await[0].progress, 1);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.store.get(&file), Some(bytes));
    assert_eq!(
        server.with(|s| s
            .requests
            .iter()
            .filter(|(method, t)| *method == Method::Get && t.ends_with("/chunks/0"))
            .count()),
        1
    );
}

#[tokio::test]
async fn a_lost_partial_is_not_reported_as_complete_while_the_server_lacks_it() {
    let (server, [mut a, mut b]) = blob_server().await;
    let content = bytes(38, 127);
    let file = a.write("Romola", "cover", &content).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.with(|s| s.away_on_read = true);
    assert_eq!(b.download(&server).await.unwrap().away, 1);
    assert_eq!(b.queue("fongo_client_downloads").await[0].progress, 1);
    b.store.with(|s| {
        s.away_on_read = false;
        s.partials.clear();
    });
    let library = a.credentials.library_id();
    let id = id_of(&a, &file);
    server.with(|s| {
        let files = &mut s.libraries.get_mut(&library).unwrap().files;
        files.complete.remove(&id);
        files.uploads.remove(&id);
    });
    assert_eq!(b.download(&server).await.unwrap().parked, 1);
    assert_eq!(
        b.status(&[file]).await,
        [to_download(false, Some(FileRefusal::NotOnServer))]
    );
    assert!(!b.store.holds(&file));

    server.complete_with(library, a.credentials.library(), &content);
    assert_eq!(b.fetch(&server, file).await.unwrap(), FileStatus::Idle);
    assert_eq!(b.store.get(&file), Some(content));
}

/// The store synced the last chunk, then SQLite refused the progress
/// update or the single-chunk acceptance mark. The run released its lease.
#[tokio::test]
async fn durable_bytes_outlive_a_failed_final_download_update() {
    for (size, offline, damaged) in [
        (127, true, false),
        (FILE_CHUNK_LEN + 17, true, false),
        (127, false, false),
        (FILE_CHUNK_LEN + 17, false, false),
        (FILE_CHUNK_LEN + 17, true, true),
    ] {
        let (server, [mut a, mut b]) = blob_server().await;
        let content = bytes(73, size);
        let file = a.write("Romola", "cover", &content).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        sqlx::query(
            "CREATE TEMP TRIGGER interrupt BEFORE UPDATE ON main.fongo_client_downloads
            WHEN NEW.chunks_done = 2 OR NEW.accepting = 1
            BEGIN SELECT raise(ABORT, 'interrupted'); END",
        )
        .execute(&mut b.conn)
        .await
        .unwrap();
        assert!(matches!(b.download(&server).await, Err(Error::Database(_))));
        sqlx::query("DROP TRIGGER temp.interrupt")
            .execute(&mut b.conn)
            .await
            .unwrap();
        let row = b.queue("fongo_client_downloads").await[0];
        assert_eq!(
            (row.progress, row.held),
            (i64::from(size > FILE_CHUNK_LEN), false)
        );
        b.store.with(|s| {
            let (durable, _) = s.partials.values_mut().next().unwrap();
            assert_eq!(durable, &content);
            if damaged {
                durable[size - 1] ^= 1;
            }
        });
        b.store.crash(false);
        let library = b.credentials.library_id();
        let at = server.time();
        let before = server.with(|s| s.requests.len());
        server.fail_if(|r| r.target.contains("/blobs/"));
        if offline {
            assert_eq!(
                recoverable_downloads(&mut b.conn, library, at, None, 1)
                    .await
                    .unwrap(),
                [file]
            );
            let status = b.offline(file, at).await;
            assert_eq!(server.with(|s| s.requests.len()), before);
            if damaged {
                assert!(matches!(
                    status,
                    FileStatus::ToDownload { chunks_done: 1, .. }
                ));
                assert!(b.accepted().is_empty());
                server.behave();
                let report = b.download(&server).await.unwrap();
                assert_eq!(
                    report.bytes,
                    file.layout().unwrap().stored_chunk_len(1).unwrap()
                );
            } else {
                assert_eq!(status, FileStatus::Idle);
            }
        } else {
            let report = b.download(&server).await.unwrap();
            assert_eq!((report.done, report.bytes), (1, 0));
        }
        assert_eq!(b.accepted(), [(file, true)]);
        assert_eq!(b.store.get(&file), Some(content));
    }
}

/// Verification can be interrupted after the final durable write. Even
/// if the server loses the blob, the store can still finish a sound copy.
#[tokio::test]
async fn a_complete_partial_is_verified_even_after_the_server_loses_the_blob() {
    for (size, damaged) in [(127, false), (FILE_CHUNK_LEN + 5, false), (127, true)] {
        let (server, [mut a, mut b]) = blob_server().await;
        let content = bytes(37, size);
        let file = a.write("Romola", "cover", &content).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.store.with(|s| s.away_on_read = true);
        assert_eq!(b.download(&server).await.unwrap().away, 1);
        assert!(!b.store.holds(&file));
        b.store.with(|s| {
            s.away_on_read = false;
            let (durable, _) = s.partials.values_mut().next().unwrap();
            assert_eq!(durable, &content);
            if damaged {
                durable[0] ^= 1;
            }
        });
        b.store.crash(false);
        let library = a.credentials.library_id();
        let id = id_of(&a, &file);
        server.with(|s| {
            let files = &mut s.libraries.get_mut(&library).unwrap().files;
            files.complete.remove(&id);
            files.uploads.remove(&id);
        });
        server.fail_if(|r| r.target.contains("/blobs/"));
        let report = b.download(&server).await.unwrap();
        assert_eq!(report.bytes, 0);
        if damaged {
            assert!(b.accepted().is_empty());
            assert_eq!(
                b.status(&[file]).await,
                [to_download(false, Some(FileRefusal::Damaged))]
            );
        } else {
            assert_eq!(report.done, 1, "{size}: {report:?}");
            assert_eq!(b.store.get(&file), Some(content));
            assert_eq!(b.status(&[file]).await, [FileStatus::Idle]);
        }
    }
}

#[tokio::test]
async fn partial_scans_skip_downloads_that_never_started() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let id = a.credentials.library_id();
    let now = server.time();
    let file = FileRef {
        hash: ContentHash([1; 32]),
        size: 4097,
    };
    sqlx::query(
        "INSERT INTO fongo_client_downloads
        (library, hash, size, queued_at, partial) VALUES (?, ?, 4097, 0, zeroblob(16))",
    )
    .bind(&id.0[..])
    .bind(&file.hash.0[..])
    .execute(&mut a.conn)
    .await
    .unwrap();

    let scan = async |a: &mut Dev| {
        let page = recoverable_downloads(&mut a.conn, id, now, None, 1)
            .await
            .unwrap();
        assert_eq!(page, [file]);
        let cursor = FileRef { size: 0, ..file };
        let later = recoverable_downloads(&mut a.conn, id, now, Some(cursor), 1)
            .await
            .unwrap();
        assert_eq!(later, [file]);
        let queued = fongo_sync_client::queued_partials(&mut a.conn, id)
            .await
            .unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].0, file);
    };
    scan(&mut a).await;
    let (_, small) = a.sqlite_cost(scan).await;
    // Every unstarted file sorts before the one interrupted download.
    sqlx::query(
        "WITH RECURSIVE sizes(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM sizes WHERE n<4096)
        INSERT INTO fongo_client_downloads (library, hash, size, queued_at)
        SELECT ?, ?, n, 0 FROM sizes",
    )
    .bind(&id.0[..])
    .bind(&file.hash.0[..])
    .execute(&mut a.conn)
    .await
    .unwrap();
    let (_, large) = a.sqlite_cost(scan).await;
    eprintln!(
        "SQLite instructions for partial scans with 0 and 4096 unstarted files: {small}, {large}"
    );
    assert!(large <= small + 100, "{small}, {large}");

    // A database from a previous build supports both reads without a
    // schema write. The next download adds the index to its populated queue.
    sqlx::query("DROP INDEX fongo_client_downloads_partials")
        .execute(&mut a.conn)
        .await
        .unwrap();
    sqlx::query("PRAGMA query_only = ON")
        .execute(&mut a.conn)
        .await
        .unwrap();
    scan(&mut a).await;
    sqlx::query("PRAGMA query_only = OFF")
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.download_up_to(&server, 0).await.unwrap();
    scan(&mut a).await;
    let (_, upgraded) = a.sqlite_cost(scan).await;
    assert!(upgraded <= small + 100, "{small}, {upgraded}");
}

#[tokio::test]
async fn recoverable_downloads_page_by_hash_and_size_without_writing() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let id = a.credentials.library_id();
    let other = fongo_sync_client::protocol::LibraryId([9; 16]);
    let file = |byte, size| FileRef {
        hash: ContentHash([byte; 32]),
        size,
    };
    let first = file(1, 3);
    let second = file(1, 4);
    let third = file(2, 1);
    let token = Some(vec![7u8; 16]);
    for (library, f, partial, accepting, chunks, leased) in [
        (id, third, &token, false, 0, true),
        (id, second, &token, true, 0, false),
        (id, first, &token, false, 1, false),
        (id, file(3, 1), &token, false, 0, false),
        (id, file(4, 1), &None, false, 0, true),
        (other, file(5, 1), &token, true, 0, false),
    ] {
        sqlx::query("INSERT INTO fongo_client_downloads
            (library, hash, size, queued_at, partial, accepting, chunks_done, lease_owner, lease_until, retry_at)
            VALUES (?, ?, ?, 0, ?, ?, ?, ?, 100, 200)")
            .bind(&library.0[..]).bind(&f.hash.0[..]).bind(i64::try_from(f.size).unwrap())
            .bind(partial.as_deref()).bind(accepting).bind(chunks).bind(leased.then(|| vec![8u8;16]))
            .execute(&mut a.conn).await.unwrap();
    }
    for legacy in [false, true] {
        if legacy {
            as_layout_six(&mut a).await;
            sqlx::query("DROP TABLE fongo_client_moved")
                .execute(&mut a.conn)
                .await
                .unwrap();
        }
        sqlx::query("PRAGMA query_only = ON")
            .execute(&mut a.conn)
            .await
            .unwrap();
        let downloads = async |a: &mut Dev, after, limit| {
            queued_downloads_page(&mut a.conn, id, after, limit)
                .await
                .unwrap()
        };
        assert!(downloads(&mut a, None, 0).await.is_empty());
        let complete = FileStatus::ToDownload {
            chunks_done: 1,
            chunks: 1,
            requested: false,
            refused: None,
        };
        // Older builds marked the second file verified without saving its
        // last chunk count. Both views must agree without a schema write.
        assert_eq!(downloads(&mut a, None, 1).await, [(first, complete)]);
        assert_eq!(
            downloads(&mut a, Some(first), 2).await,
            [(second, complete), (third, to_download(false, None))]
        );
        assert_eq!(
            a.status(&[first, second, third]).await,
            [complete, complete, to_download(false, None)]
        );
        assert_eq!(
            downloads(&mut a, Some(third), 10).await,
            [
                (file(3, 1), to_download(false, None)),
                (file(4, 1), to_download(false, None))
            ]
        );
        assert!(downloads(&mut a, Some(file(4, 1)), 1).await.is_empty());
        let keep = fongo_sync_client::queued_partials(&mut a.conn, id)
            .await
            .unwrap();
        assert_eq!(
            keep.iter().map(|(f, _)| *f).collect::<Vec<_>>(),
            [first, second, third, file(3, 1)]
        );
        assert!(keep.iter().all(|(_, token)| token.as_bytes() == &[7; 16]));
        let page = async |a: &mut Dev, time, after, limit| {
            recoverable_downloads(&mut a.conn, id, time, after, limit)
                .await
                .unwrap()
        };
        assert!(page(&mut a, 100, None, 0).await.is_empty());
        assert_eq!(
            page(&mut a, 99, None, usize::MAX).await,
            [first, second, file(3, 1)]
        );
        assert_eq!(page(&mut a, 100, None, 1).await, [first]);
        assert_eq!(page(&mut a, 100, Some(first), 2).await, [second, third]);
        assert_eq!(page(&mut a, 100, Some(third), 2).await, [file(3, 1)]);
        assert!(page(&mut a, 100, Some(file(3, 1)), 2).await.is_empty());
        sqlx::query("PRAGMA query_only = OFF")
            .execute(&mut a.conn)
            .await
            .unwrap();
    }
    sqlx::query("DELETE FROM fongo_client_meta")
        .execute(&mut a.conn)
        .await
        .unwrap();
    assert!(
        fongo_sync_client::queued_partials(&mut a.conn, id)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn offline_recovery_without_a_queue_needs_no_write_or_new_library_state() {
    let (server, [mut a, _]) = blob_server().await;
    let file = FileRef::of(b"unqueued");
    let tables = async |a: &mut Dev| {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE name LIKE 'fongo_client_%'",
        )
        .fetch_one(&mut a.conn)
        .await
        .unwrap()
    };
    assert!(
        recoverable_downloads(
            &mut a.conn,
            a.credentials.library_id(),
            server.time(),
            None,
            10
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(tables(&mut a).await, 0);
    assert_eq!(a.offline(file, server.time()).await, FileStatus::Idle);
    assert_eq!(tables(&mut a).await, 0);

    a.sync(&server).await.unwrap();
    sqlx::query("PRAGMA query_only = ON")
        .execute(&mut a.conn)
        .await
        .unwrap();
    assert_eq!(a.offline(file, server.time()).await, FileStatus::Idle);
    let other = fongo_sync_client::protocol::LibraryId([9; 16]);
    assert_eq!(
        fongo_sync_client::finish_download(&mut a.conn, &a.replica, other, &a.store, now, file,)
            .await
            .unwrap(),
        FileStatus::Idle
    );
}

#[tokio::test]
async fn online_file_operations_refuse_an_open_transaction_before_any_request() {
    let (server, [mut a, _]) = blob_server().await;
    let file = FileRef::of(b"unqueued");
    let before = server.with(|s| s.requests.len());
    sqlx::query("BEGIN").execute(&mut a.conn).await.unwrap();
    let refused = |result: Result<_, Error>| {
        assert!(
            matches!(result, Err(Error::ConnectionUnsound { .. })),
            "{result:?}"
        );
    };
    refused(a.upload(&server).await);
    refused(a.download(&server).await);
    assert!(matches!(
        a.fetch(&server, file).await,
        Err(Error::ConnectionUnsound { .. })
    ));
    assert!(matches!(
        may_drop(
            &mut a.conn,
            &a.replica,
            &server,
            &a.credentials,
            now,
            &[file.hash]
        )
        .await,
        Err(Error::ConnectionUnsound { .. })
    ));
    sqlx::query("ROLLBACK").execute(&mut a.conn).await.unwrap();
    assert_eq!(server.with(|s| s.requests.len()), before);
    assert_eq!(a.store.with(|s| s.ops), 0);
    assert!(a.download(&server).await.is_ok());
}

#[tokio::test]
async fn offline_recovery_cannot_accept_before_the_callers_transaction_commits() {
    use sqlx::Connection;
    let (server, [mut a, mut b]) = blob_server().await;
    let file = a.write("Romola", "cover", &bytes(41, 123)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.with(|s| s.away_on_read = true);
    assert_eq!(b.download(&server).await.unwrap().away, 1);
    b.store.with(|s| s.away_on_read = false);
    let mut tx = b.conn.begin().await.unwrap();
    let result = fongo_sync_client::finish_download(
        &mut tx,
        &b.replica,
        b.credentials.library_id(),
        &b.store,
        || server.time(),
        file,
    )
    .await;
    tx.rollback().await.unwrap();
    assert!(b.accepted().is_empty());
    assert!(
        matches!(result, Err(Error::ConnectionUnsound { .. })),
        "{result:?}"
    );
    assert_eq!(b.offline(file, server.time()).await, FileStatus::Idle);
    assert_eq!(b.accepted(), [(file, true)]);
}

#[tokio::test]
async fn offline_recovery_does_not_request_an_on_demand_file() {
    let (server, [mut a, mut b]) = blob_server().await;
    let file = a.write("Romola", "text", &bytes(40, 123)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.offline(file, server.time()).await, FileStatus::Idle);
    assert!(b.queue("fongo_client_downloads").await.is_empty());
    assert!(!b.store.holds(&file));

    // An explicit request remains queued if the store goes away during
    // verification. The same offline call can now finish it.
    b.store.with(|s| s.away_on_read = true);
    assert!(matches!(
        b.fetch(&server, file).await.unwrap(),
        FileStatus::ToDownload {
            requested: true,
            chunks_done: 1,
            ..
        }
    ));
    b.store.with(|s| s.away_on_read = false);
    assert_eq!(b.offline(file, server.time()).await, FileStatus::Idle);
    assert_eq!(b.accepted(), [(file, true)]);
}

#[tokio::test]
async fn offline_recovery_verifies_the_file_and_leaves_missing_chunks_for_later() {
    for case in ["complete", "damaged", "short"] {
        let (server, [mut a, mut b]) = blob_server().await;
        let content = bytes(
            39,
            if case == "short" {
                FILE_CHUNK_LEN + 75
            } else {
                127
            },
        );
        let file = a.write("Romola", "cover", &content).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.store.with(|s| s.away_on_read = true);
        assert_eq!(b.download(&server).await.unwrap().away, 1);
        b.store.with(|s| {
            s.away_on_read = false;
            let (durable, _) = s.partials.values_mut().next().unwrap();
            match case {
                "damaged" => durable[1] ^= 1,
                "short" => durable.truncate(FILE_CHUNK_LEN + 3),
                _ => {}
            }
        });
        b.store.crash(false);
        let before = server.with(|s| s.requests.len());
        let status = b.offline(file, server.time()).await;
        assert_eq!(server.with(|s| s.requests.len()), before);
        match case {
            "damaged" => {
                assert_eq!(status, to_download(false, Some(FileRefusal::Damaged)));
                assert!(b.accepted().is_empty());
            }
            "short" => {
                assert!(matches!(
                    status,
                    FileStatus::ToDownload {
                        chunks_done: 1,
                        chunks: 2,
                        ..
                    }
                ));
                let row = b.queue("fongo_client_downloads").await[0];
                assert_eq!((row.tries, row.held), (0, false));
                assert!(!b.store.holds(&file));
                assert_eq!(b.download(&server).await.unwrap().done, 1);
                assert_eq!(b.store.get(&file), Some(content));
            }
            _ => {
                assert_eq!(status, FileStatus::Idle);
                assert_eq!(b.store.get(&file), Some(content));
                assert_eq!(b.offline(file, server.time()).await, FileStatus::Idle);
                assert_eq!(b.accepted(), [(file, true)]);
            }
        }
    }
}

/// Chunks served damaged in any way are never accepted: the file waits as damaged, its row kept,
/// a download run waits out the backoff, and a fetch tries at once.
#[tokio::test]
async fn damaged_chunks_are_never_accepted_and_the_row_stays() {
    for mode in 0..5u8 {
        let (server, [mut a, mut b]) = blob_server().await;
        let cover = a.write("Middlemarch", "cover", &bytes(26, 5000)).await;
        let other = a.write("Romola", "text", &bytes(27, 4000)).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        let library = a.credentials.library_id();
        let other_chunk = server.blob(library, id_of(&a, &other)).unwrap().chunks[&0].clone();
        server.tamper_chunk(move |_, _, mut c| match mode {
            0 => {
                c[50] ^= 1;
                c
            }
            1 => c[..c.len() - 1].to_vec(),
            2 => other_chunk.clone(),
            3 => Vec::new(),
            _ => {
                c.push(0);
                c
            }
        });
        b.sync(&server).await.unwrap();
        let report = b.download(&server).await.unwrap();
        assert_eq!((report.done, report.parked), (0, 1), "{mode}");
        let damaged = [to_download(false, Some(FileRefusal::Damaged))];
        assert_eq!(b.status(&[cover]).await, damaged);
        assert!(b.accepted().is_empty());
        server.advance(3_600);
        assert_eq!(b.download(&server).await.unwrap().parked, 1);
        assert_eq!(b.download(&server).await.unwrap().parked, 0, "backing off");
        server.behave();
        assert_eq!(b.download(&server).await.unwrap().done, 0, "backing off");
        assert_eq!(b.fetch(&server, cover).await.unwrap(), FileStatus::Idle);
        assert_eq!(b.accepted(), [(cover, true)]);
    }
}

/// A store that writes other bytes than it is given is caught by the final check of the stored
/// partial file; a wrong shape from the server is damage too.
#[tokio::test]
async fn bytes_stored_wrongly_or_a_wrong_shape_are_damage() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(28, 3000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.with(|s| s.write_wrong = true);
    assert_eq!(b.download(&server).await.unwrap().parked, 1);
    assert!(b.accepted().is_empty());
    assert_eq!(b.store.partials_of(&cover), [], "discarded");
    b.store.with(|s| s.write_wrong = false);
    server.lie_info(|_| {
        Some(BlobInfo {
            size: 40,
            chunks: 1,
        })
    });
    assert!(matches!(
        b.fetch(&server, cover).await.unwrap(),
        FileStatus::ToDownload {
            refused: Some(FileRefusal::Damaged),
            ..
        }
    ));
    server.behave();
    assert_eq!(b.fetch(&server, cover).await.unwrap(), FileStatus::Idle);
    assert_eq!(b.accepted(), [(cover, true)]);
}

/// A file nothing wants any more is never accepted: dropped before its download, or turned on
/// demand by a later registry and never asked for.
#[tokio::test]
async fn a_file_no_longer_wanted_is_never_accepted() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(29, 3000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    sqlx::query("UPDATE books SET cover = NULL")
        .execute(&mut b.conn)
        .await
        .unwrap();
    b.replica.collect(&mut b.conn).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.accepted().is_empty());
    assert_eq!(b.status(&[cover]).await, [FileStatus::Idle]);

    let second = a.write("Romola", "cover", &bytes(30, 3000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.status(&[second]).await, [to_download(false, None)]);
    b.replica = Replica::new(registry(Fetch::OnDemand));
    b.replica.install(&mut b.conn).await.unwrap();
    let before = server.with(|s| s.requests.len());
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(
        server.with(|s| s.requests.len()) - before,
        1,
        "capabilities only"
    );
    assert!(b.accepted().is_empty());
    assert_eq!(b.status(&[second]).await, [FileStatus::Idle]);
}

/// A library that is not entitled stops uploads but still downloads.
#[tokio::test]
async fn a_library_not_entitled_still_downloads() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(34, 100)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    server.with(|s| s.entitled = false);
    b.sync(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&cover));
}

/// A file dropped while its download is in flight is never accepted: the state is asked again
/// just before the store would take it.
#[tokio::test]
async fn a_download_that_finishes_after_its_file_was_dropped_is_not_accepted() {
    let (server, [mut a, joined]) = blob_server().await;
    let credentials = joined.credentials;
    let path = support::scratch("dropped-in-flight").join("b.db");
    let path = path.to_str().unwrap().to_string();
    let mut b = Dev::at(&path, credentials).await;
    let mut other = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let cover = a.write("Middlemarch", "cover", &bytes(35, 3000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let hold = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/0"),
        true,
    );
    let replica = Replica::new(registry(Fetch::Automatic));
    let (report, ()) = tokio::join!(b.download(&server), async {
        hold.reached().await;
        sqlx::query("UPDATE books SET cover = NULL")
            .execute(&mut other)
            .await
            .unwrap();
        replica.collect(&mut other).await.unwrap();
        hold.release();
    });
    assert_eq!(report.unwrap().done, 1);
    assert!(b.accepted().is_empty());
    assert_eq!(b.store.partials_of(&cover), []);
}

/// Tables upgraded from a layout that kept no queues walk the state's references into them: a
/// held file is uploaded and an automatic one lacked is downloaded.
#[tokio::test]
async fn the_walk_after_an_upgrade_fills_both_queues() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(40, 3000)).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    for dev in [&mut a, &mut b] {
        for sql in [
            "DELETE FROM fongo_client_uploads",
            "DELETE FROM fongo_client_downloads",
            "UPDATE fongo_client_state SET rescan = 1",
        ] {
            sqlx::query(sql).execute(&mut dev.conn).await.unwrap();
        }
        assert_eq!(dev.status(&[cover]).await, [FileStatus::Idle]);
    }
    assert_eq!(a.upload(&server).await.unwrap().done, 1);
    assert!(complete(&server, &a, &cover));
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&cover));
    let rescan: Vec<i64> = sqlx::query_scalar("SELECT rescan FROM fongo_client_state")
        .fetch_all(&mut b.conn)
        .await
        .unwrap();
    assert_eq!(rescan, [0]);
}

/// A field turned from on demand to automatic by a later registry has the files it names queued
/// by the walk the changed modes call for.
#[tokio::test]
async fn a_field_turned_automatic_has_its_files_downloaded() {
    let (server, [mut a, mut b]) = blob_server().await;
    let text = a.write("Middlemarch", "text", &bytes(41, 3000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 0);
    assert!(!b.store.holds(&text));
    b.replica = Replica::new(
        Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .file("cover")
                .file("text"),
        ])
        .unwrap(),
    );
    b.replica.install(&mut b.conn).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&text));
}

async fn changing_fetch_modes(cover_mode: Fetch) -> (Server, Dev, Dev, FileRef, FileRef) {
    let (server, [mut a, joined]) = blob_server().await;
    let path = support::scratch("interrupted-walk").join("b.db");
    let mut b = Dev::at(path.to_str().unwrap(), joined.credentials).await;
    let cover = a.write("Middlemarch", "cover", &bytes(41, 1000)).await;
    let text = a.write("Daniel Deronda", "text", &bytes(42, 3000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let newer = Dev {
        conn: SqliteConnectOptions::new()
            .filename(path)
            .connect()
            .await
            .unwrap(),
        replica: Replica::new(
            Registry::new(vec![
                Collection::minted("books", "books", "id")
                    .field("title")
                    .file_fetched("cover", cover_mode)
                    .file("text"),
            ])
            .unwrap(),
        ),
        credentials: b.credentials.clone(),
        store: b.store.clone(),
    };
    (server, b, newer, cover, text)
}

/// The server replies to an old transfer after another connection switches
/// the automatic field. Response order must not determine the download policy.
#[tokio::test]
async fn late_capabilities_cannot_restore_obsolete_fetch_modes() {
    for uploading in [false, true] {
        let (server, mut old, mut newer, cover, text) = changing_fetch_modes(Fetch::OnDemand).await;
        let hold = server.hold_if(|r| r.target.ends_with("/capabilities"), true);
        let delayed = async {
            if uploading {
                old.upload(&server).await
            } else {
                old.download(&server).await
            }
        };
        tokio::pin!(delayed);
        tokio::select! {
            _ = hold.reached() => {}
            result = &mut delayed => panic!("transfer did not stop: {result:?}"),
        }
        newer.replica.install(&mut newer.conn).await.unwrap();
        assert_eq!(newer.download_up_to(&server, 1).await.unwrap().done, 1);
        let wanted = [FileStatus::Idle, to_download(false, None)];
        assert_eq!(newer.status(&[cover, text]).await, wanted);
        hold.release();
        delayed.await.unwrap();
        assert_eq!(
            newer.status(&[cover, text]).await,
            wanted,
            "uploading={uploading}"
        );
        assert!(!newer.store.holds(&cover));
        assert_eq!(newer.download(&server).await.unwrap().done, 1);
        assert!(newer.store.holds(&text));
    }
}

/// Neither a failed capabilities request nor a server without file support
/// should touch the queue or lose the walk needed on the next successful run.
#[tokio::test]
async fn unavailable_capabilities_leave_a_changed_registry_pending() {
    let (server, mut old, mut newer, cover, text) = changing_fetch_modes(Fetch::OnDemand).await;
    old.download_up_to(&server, 0).await.unwrap();
    newer.replica.install(&mut newer.conn).await.unwrap();
    let original = [to_download(false, None), FileStatus::Idle];
    server.fail_if(|r| r.target.ends_with("/capabilities"));
    assert!(matches!(
        newer.download(&server).await,
        Err(Error::Transport(_))
    ));
    assert_eq!(newer.status(&[cover, text]).await, original);
    server.behave();
    server.set_blobs(false);
    assert!(!newer.upload(&server).await.unwrap().offered);
    assert_eq!(newer.status(&[cover, text]).await, original);
    server.set_blobs(true);
    assert_eq!(newer.download(&server).await.unwrap().done, 2);
    assert!(!newer.store.holds(&cover));
    assert!(newer.store.holds(&text));
}

/// An older walk finishes after a second connection starts walking a new
/// registry and is cancelled. The next run must still find the new automatic field.
#[tokio::test]
async fn an_older_walk_cannot_finish_an_interrupted_change_of_fetch_modes() {
    let (server, mut b, mut newer, cover, text) = changing_fetch_modes(Fetch::Automatic).await;
    let store = b.store.clone();
    store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let first = store.gate(Step::Open);
    let old = b.download_up_to(&server, 0);
    tokio::pin!(old);
    tokio::select! {
        _ = first.reached() => {}
        result = &mut old => panic!("older walk did not stop: {result:?}"),
    }
    newer.replica.install(&mut newer.conn).await.unwrap();
    store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let second = store.gate(Step::Open);
    tokio::select! {
        _ = second.reached() => {}
        result = newer.download_up_to(&server, 0) => panic!("newer walk did not stop: {result:?}"),
    }
    first.release();
    old.await.unwrap();
    assert_eq!(newer.download(&server).await.unwrap().done, 2);
    assert!(store.holds(&cover));
    assert!(store.holds(&text));
}

/// A completed change of modes has removed the old automatic cover and queued
/// the newly automatic text. A delayed walk must neither restore the cover nor
/// consume the text under its old on-demand policy.
#[tokio::test]
async fn a_superseded_walk_leaves_the_new_download_queue_alone() {
    let (server, mut b, mut newer, cover, text) = changing_fetch_modes(Fetch::OnDemand).await;
    let store = b.store.clone();
    store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let first = store.gate(Step::Open);
    let old = b.download(&server);
    tokio::pin!(old);
    tokio::select! {
        _ = first.reached() => {}
        result = &mut old => panic!("older walk did not stop: {result:?}"),
    }
    newer.replica.install(&mut newer.conn).await.unwrap();
    assert_eq!(newer.download_up_to(&server, 1).await.unwrap().done, 1);
    let wanted = [FileStatus::Idle, to_download(false, None)];
    assert_eq!(newer.status(&[cover, text]).await, wanted);
    let before = server.with(|s| s.requests.len());
    first.release();
    let report = old.await.unwrap();
    assert_eq!(newer.status(&[cover, text]).await, wanted);
    assert_eq!(report.done, 0);
    assert_eq!(server.with(|s| s.requests.len()), before);
    assert_eq!(newer.download(&server).await.unwrap().done, 1);
    assert!(!store.holds(&cover));
    assert!(store.holds(&text));
}

/// A change after the queue was read leaves the current file to its writer,
/// but the next file must be claimed under the new modes.
#[tokio::test]
async fn a_download_stops_before_claiming_another_file_under_old_modes() {
    let (server, mut demand, mut auto, cover, text) = changing_fetch_modes(Fetch::Automatic).await;
    auto.replica.install(&mut auto.conn).await.unwrap();
    auto.download_up_to(&server, 0).await.unwrap();
    let store = auto.store.clone();
    store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let first = store.gate(Step::Open);
    let old = auto.download(&server);
    tokio::pin!(old);
    tokio::select! {
        _ = first.reached() => {}
        result = &mut old => panic!("first download did not stop: {result:?}"),
    }
    demand.replica.install(&mut demand.conn).await.unwrap();
    demand.download_up_to(&server, 0).await.unwrap();
    first.release();
    let report = old.await.unwrap();
    assert!(store.holds(&cover));
    assert!(!store.holds(&text));
    // The new walk queued the missing cover again while its writer was
    // stopped. Both that entry and the old text entry remain due.
    assert_eq!((report.done, report.waiting), (1, 2));
    let before = server.with(|s| s.requests.len());
    assert_eq!(demand.download(&server).await.unwrap().done, 2);
    assert_eq!(
        server.with(|s| s.requests.len()) - before,
        1,
        "capabilities only"
    );
    assert_eq!(
        demand.status(&[cover, text]).await,
        [FileStatus::Idle, FileStatus::Idle]
    );
    assert!(!store.holds(&text));
}

/// A store that cannot open one file: the walk of the state's references after the tables were
/// made sets that file aside and goes on, and every other file is uploaded or downloaded.
#[tokio::test]
async fn one_unreadable_file_during_the_walk_holds_up_no_other() {
    let (server, [mut a, mut b]) = blob_server().await;
    let unreadable = a.write("Middlemarch", "cover", &bytes(63, 1000)).await;
    let other = a.write("Romola", "cover", &bytes(64, 2000)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let mine = b.write("Felix Holt", "text", &bytes(65, 300)).await;
    b.sync(&server).await.unwrap();
    b.store.with(|s| s.fail_open = Some(unreadable));
    for _ in 0..2 {
        b.download(&server).await.unwrap();
        b.upload(&server).await.unwrap();
        server.advance(2 * DAY);
    }
    assert!(b.store.holds(&other));
    assert!(complete(&server, &b, &mine));
    let rescan: Vec<i64> = sqlx::query_scalar("SELECT rescan FROM fongo_client_state")
        .fetch_all(&mut b.conn)
        .await
        .unwrap();
    assert_eq!(rescan, [0], "the walk finished");
    b.store.with(|s| s.fail_open = None);
    b.download(&server).await.unwrap();
    assert!(b.store.holds(&unreadable));
}

/// How a cut lands.
#[derive(Debug, Clone, Copy)]
enum Cut {
    /// The request never reaches the server.
    Fail,
    /// The server handles it and the answer is lost.
    Lose,
    /// It never gets an answer, handled or not, and the run is dropped.
    Hang(bool),
    /// The store's n-th operation fails.
    Store,
}

const CUTS: [Cut; 5] = [
    Cut::Fail,
    Cut::Lose,
    Cut::Hang(false),
    Cut::Hang(true),
    Cut::Store,
];

/// Runs `op` with `cut` at its `n`-th request or store operation; whether the cut was reached.
async fn cut_at<F: std::future::Future>(
    server: &Server,
    store: &MemStore,
    cut: Cut,
    n: usize,
    op: F,
) -> bool {
    match cut {
        Cut::Fail => server.fail_at(n),
        Cut::Lose => server.lose_at(n),
        Cut::Hang(handled) => server.hang_at(n, handled),
        Cut::Store => store.fail_at(Some(n)),
    }
    let reached = tokio::select! {
        _ = op => match cut {
            Cut::Store => store.with(|s| s.ops >= s.fail_at.unwrap_or(0)),
            _ => server.with(|s| s.counted >= n),
        },
        () = server.hung() => true,
    };
    server.behave();
    store.fail_at(None);
    reached
}

/// Chunks of `file` posted, by index.
fn chunk_posts(
    server: &Server,
    dev: &Dev,
    file: &FileRef,
) -> std::collections::BTreeMap<String, usize> {
    let id = id_of(dev, file).to_hex();
    let mut out = std::collections::BTreeMap::new();
    server.with(|s| {
        for (m, t) in &s.requests {
            if *m == Method::Post && t.contains(&id) && t.contains("/chunks/") {
                *out.entry(t.rsplit('/').next().unwrap().to_string())
                    .or_default() += 1;
            }
        }
    });
    out
}

/// An upload cut at every request and every store operation, by a failure, a lost answer or a
/// dropped run, finishes on the next runs with the honest blob, sending no chunk more than
/// twice.
#[tokio::test]
async fn an_upload_cut_anywhere_finishes_with_the_honest_blob() {
    // One library, on a new server each time, so that the file is hashed and sealed honestly once.
    let made = Credentials::for_new_library().unwrap();
    for len in [700, 2 * FILE_CHUNK_LEN + 3] {
        let data = bytes(50, len);
        let file = FileRef::of(&data);
        let whole = sealed(made.library(), file, &data, 0).1;
        for cut in CUTS {
            for n in 1.. {
                let server = Server::new();
                server.set_blobs(true);
                create_library_with(&server, &made, now).await.unwrap();
                join_library(&server, &made.recovery_code(), now)
                    .await
                    .unwrap();
                let mut a = Dev::new(made.clone()).await;
                a.store.with(|s| s.held.insert(file, data.clone()));
                a.book("Middlemarch", "text", file).await;
                a.sync(&server).await.unwrap();
                let store = a.store.clone();
                if !cut_at(&server, &store, cut, n, a.upload(&server)).await {
                    break;
                }
                for _ in 0..4 {
                    server.advance(86_400);
                    a.upload(&server).await.unwrap();
                }
                assert!(complete(&server, &a, &file), "{len} {cut:?} {n}");
                let library = a.credentials.library_id();
                let stored = server.blob(library, id_of(&a, &file)).unwrap();
                assert_eq!(stored.chunks, whole.chunks, "{cut:?} {n}");
                let posts = chunk_posts(&server, &a, &file);
                assert!(posts.values().all(|&p| p <= 2), "{cut:?} {n} {posts:?}");
                assert!(!matches!(
                    a.status(&[file]).await[0],
                    FileStatus::ToUpload { .. }
                ));
            }
        }
    }
}

/// A reference written before its bytes reach the store, sent, then replaced on the writer before
/// the bytes arrive, while another device keeps it: the bytes are still uploaded once they arrive.
#[tokio::test]
async fn bytes_that_arrive_after_their_reference_was_replaced_are_still_uploaded() {
    let (server, [mut a, mut b]) = {
        let server = Server::new();
        server.set_blobs(true);
        let devs = pair(&server).await;
        (server, devs)
    };
    let body = bytes(91, 700);
    let cover = FileRef::of(&body);
    a.book("Middlemarch", "cover", cover).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    sqlx::query("UPDATE books SET cover = NULL WHERE title = 'Middlemarch'")
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    // b keeps the reference in a row of its own.
    b.book("Romola", "cover", cover).await;
    b.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    a.store.put(&body);
    a.upload(&server).await.unwrap();
    let advice = a.may_drop(&server, &[cover]).await;
    for _ in 0..3 {
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        server.advance(2 * DAY);
    }
    let on_server = complete(&server, &a, &cover);
    let refers = b.replica.refers(&mut b.conn, &[cover.hash]).await.unwrap();
    assert_eq!(refers, [true], "b still names the file");
    assert!(
        on_server,
        "a holds the bytes b's state names, and never uploads them"
    );
    assert_eq!(advice, [false], "may_drop advised dropping the only copy");
}

/// A worker taking one file at a time can make progress while a different
/// worker owns the head of the queue, even across a page boundary.
#[tokio::test]
async fn live_leases_do_not_consume_the_transfer_limit() {
    let (server, [mut a, mut b]) = blob_server().await;
    for (n, title) in [(17, "Middlemarch"), (18, "Romola"), (19, "Adam Bede")] {
        a.write(title, "cover", &bytes(n, 400)).await;
    }
    a.sync(&server).await.unwrap();
    a.download(&server).await.unwrap();
    for (device, table, sending) in [
        (&mut a, "fongo_client_uploads", true),
        (&mut b, "fongo_client_downloads", false),
    ] {
        if !sending {
            device.sync(&server).await.unwrap();
            device.upload(&server).await.unwrap();
        }
        let first = device.queue(table).await[0].file;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET lease_owner = ?, lease_until = ? WHERE hash = ?"
        )))
        .bind(&[9u8; 16][..])
        .bind((server.time() + 600) as i64)
        .bind(&first.hash.0[..])
        .execute(&mut device.conn)
        .await
        .unwrap();
        let before = device.queue(table).await;
        assert_eq!(before.len(), 3);
        let report = if sending {
            device.upload_up_to(&server, 1).await.unwrap()
        } else {
            device.download_up_to(&server, 1).await.unwrap()
        };
        assert_eq!((report.done, report.waiting), (1, 2), "{table}: {report:?}");
        assert_eq!(device.queue(table).await, [before[0], before[2]]);
        server.advance(600);
        let rest = if sending {
            device.upload(&server).await.unwrap()
        } else {
            device.download(&server).await.unwrap()
        };
        assert_eq!((rest.done, rest.waiting), (2, 0));
    }
}

/// A file another run holds is left alone, neither sent nor set aside, until that run's hold
/// runs out; then it is uploaded.
#[tokio::test]
async fn a_file_another_run_holds_is_left_to_it_until_its_hold_runs_out() {
    let (server, [mut a, _b]) = blob_server().await;
    let file = a.write("Middlemarch", "cover", &bytes(12, 400)).await;
    a.sync(&server).await.unwrap();
    sqlx::query("UPDATE fongo_client_uploads SET lease_owner = ?, lease_until = ?")
        .bind(&[9u8; 16][..])
        .bind((server.time() + 600) as i64)
        .execute(&mut a.conn)
        .await
        .unwrap();
    let report = a.upload(&server).await.unwrap();
    assert_eq!(uploaded(&report), (0, 0, None), "{report:?}");
    assert!(!complete(&server, &a, &file));
    assert_eq!(
        a.status(&[file]).await,
        [FileStatus::ToUpload { refused: None }]
    );
    server.advance(600);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &a, &file));
}

/// Correcting a fast clock restarts the wait once. The next poll must not
/// move the deadline again, even when the server now advertises a shorter wait.
#[tokio::test]
async fn a_clock_correction_preserves_upload_retry_delays() {
    for delay in [3_600, 4 * DAY] {
        let (server, [mut a, _]) = blob_server().await;
        let data = bytes(12, 400);
        let file = FileRef::of(&data);
        a.book("Middlemarch", "cover", file).await;
        a.sync(&server).await.unwrap();
        if delay == 4 * DAY {
            a.store.put(&data);
            server.with(|s| s.caps.blob_incomplete_days = Some(4));
            server.respond(|r| {
                r.target.ends_with("/whole").then(|| {
                    let code = ErrorCode::BlobMismatch;
                    fongo_sync_client::Response {
                        status: code.status(),
                        headers: vec![("content-type".into(), "application/json".into())],
                        body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
                    }
                })
            });
        }
        let now = server.time();
        server.advance(10 * DAY);
        assert_eq!(a.upload(&server).await.unwrap().parked, 1);
        let mut parked = a.queue("fongo_client_uploads").await;
        assert_eq!(parked[0].retry_at, (server.time() + delay) as i64);
        server.behave();
        server.with(|s| {
            s.now = now;
            s.caps.blob_incomplete_days = Some(1);
        });
        a.store.put(&data);
        assert_eq!(a.upload(&server).await.unwrap().done, 0);
        parked[0].retry_at = (now + delay) as i64;
        assert_eq!(a.queue("fongo_client_uploads").await, parked);
        server.advance(delay - 1);
        assert_eq!(a.upload(&server).await.unwrap().done, 0);
        server.advance(1);
        assert_eq!(a.upload(&server).await.unwrap().done, 1);
        assert!(complete(&server, &a, &file));
    }
}

#[tokio::test]
async fn a_clock_correction_preserves_a_requested_download_retry() {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(13, 500);
    let file = a.write("Middlemarch", "text", &data).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let now = server.time();
    server.advance(10 * DAY);
    let waiting = b.fetch(&server, file).await.unwrap();
    assert_eq!(waiting, to_download(true, Some(FileRefusal::NotOnServer)));
    server.with(|s| s.now = now);
    a.upload(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 0);
    server.advance(14);
    assert_eq!(b.download(&server).await.unwrap().done, 0);
    assert_eq!(b.status(&[file]).await, [waiting]);
    server.advance(1);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.store.get(&file), Some(data));
}

/// An online retry consumed its wait before sending the request. After
/// cancellation and a clock correction, only a live lease can block it.
#[tokio::test]
async fn a_cancelled_download_retry_stays_due_after_reopen_and_clock_correction() {
    use sqlx::Connection;

    let (server, [mut a, joined]) = blob_server().await;
    let path = support::scratch("cancelled-download-retry").join("b.db");
    let mut b = Dev::at(path.to_str().unwrap(), joined.credentials).await;
    let data = bytes(13, 500);
    let file = a.write("Middlemarch", "cover", &data).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let now = server.time();
    server.advance(10 * DAY);
    assert_eq!(b.download(&server).await.unwrap().parked, 1);
    assert_eq!(
        b.queue("fongo_client_downloads").await[0].retry_at,
        (server.time() + 15) as i64
    );
    a.upload(&server).await.unwrap();
    server.advance(15);
    let due = b.queue("fongo_client_downloads").await;
    b.store.set_away(&file, true);
    assert_eq!(b.download(&server).await.unwrap().away, 1);
    assert_eq!(b.queue("fongo_client_downloads").await, due);
    b.store.set_away(&file, false);
    let hold = server.hold_if(
        |r| r.method == Method::Get && r.target.ends_with("/chunks/0"),
        true,
    );
    tokio::select! {
        result = b.download(&server) => panic!("retry did not stop: {result:?}"),
        () = hold.reached() => {}
    }
    hold.release();
    b.conn.close().await.unwrap();
    b.conn = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let row = b.queue("fongo_client_downloads").await[0];
    assert!(row.held);
    assert_eq!(row.tries, 1);
    assert_eq!(b.download(&server).await.unwrap().done, 0);
    server.with(|s| s.now = now);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.store.get(&file), Some(data));
    assert!(b.queue("fongo_client_downloads").await.is_empty());
}

/// Offline recovery renews the lease before an online run gets a chance
/// to notice the clock change. Keep the saved prefix and the retry together.
#[tokio::test]
async fn a_clock_correction_preserves_a_retry_across_offline_recovery() {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(14, FILE_CHUNK_LEN + 10);
    let file = a.write("Middlemarch", "cover", &data).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let now = server.time();
    server.advance(10 * DAY);
    server.tamper_chunk(|_, n, chunk| if n == 1 { vec![] } else { chunk });
    assert_eq!(b.download(&server).await.unwrap().parked, 1);
    let mut parked = b.queue("fongo_client_downloads").await;
    assert_eq!(parked[0].progress, 1);
    server.behave();
    server.with(|s| s.now = now);
    let before = server.with(|s| s.requests.len());
    b.store.set_away(&file, true);
    b.offline(file, now).await;
    b.store.set_away(&file, false);
    b.offline(file, now + 10).await;
    assert_eq!(server.with(|s| s.requests.len()), before);
    parked[0].retry_at = (now + 3_600) as i64;
    assert_eq!(b.queue("fongo_client_downloads").await, parked);
    server.advance(3_600);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert_eq!(b.store.get(&file), Some(data));
    assert!(!server.with(|s| {
        s.requests[before..]
            .iter()
            .any(|(_, target)| target.ends_with("/chunks/0"))
    }));
}

/// A local check halfway through a retry must not become the start of
/// that wait when the clock moves back. A cancelled check must not leave
/// the online queue waiting for the wrong date either.
#[tokio::test]
async fn checking_a_partial_does_not_shift_the_start_of_its_retry() {
    for check_result in ["finished", "cancelled", "recovered"] {
        let (server, [mut a, mut b]) = blob_server().await;
        let data = bytes(15, FILE_CHUNK_LEN + 10);
        let file = a.write("Middlemarch", "cover", &data).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        let now = server.time();
        server.advance(10 * DAY);
        server.tamper_chunk(|_, n, chunk| if n == 1 { vec![] } else { chunk });
        assert_eq!(b.download(&server).await.unwrap().parked, 1);
        server.behave();
        let check = server.time() + 1_800;
        if check_result != "finished" {
            b.store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
            let gate = b.store.gate(Step::Open);
            tokio::select! {
                result = b.offline(file, check) => panic!("recovery did not stop: {result:?}"),
                () = gate.reached() => {}
            }
        } else {
            b.offline(file, check).await;
        }
        server.with(|s| s.now = now);
        if check_result == "recovered" {
            b.offline(file, now).await;
            assert_eq!(
                b.queue("fongo_client_downloads").await[0].retry_at,
                (now + 3_600) as i64
            );
        }
        assert_eq!(b.download(&server).await.unwrap().done, 0);
        let row = b.queue("fongo_client_downloads").await[0];
        assert_eq!(row.retry_at, (now + 3_600) as i64, "{check_result}");
        assert_eq!((row.progress, row.tries), (1, 1));
        server.advance(3_599);
        assert_eq!(b.download(&server).await.unwrap().done, 0);
        server.advance(1);
        assert_eq!(b.download(&server).await.unwrap().done, 1);
        assert_eq!(b.store.get(&file), Some(data));
    }
}

/// Clock correction must match each download wait, including the two
/// different exponential caps, the short waits for a file not on the
/// server and the fixed delay for files too large.
#[tokio::test]
async fn download_retry_clock_uses_the_failure_and_attempt_count() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    let now = server.time() as i64;
    let day = DAY as i64;
    let mut expected = Vec::new();
    for (tries, refusal, wait) in [
        (1, None, 3600),
        (2, Some(5), 60),
        (4, Some(5), 960),
        (5, Some(5), 3600),
        (1, Some(4), day),
        (10, Some(5), day),
        (7, Some(6), 64 * 3600),
        (100, Some(6), 7 * day),
    ] {
        let size = expected.len() as i64 + 1;
        sqlx::query(
            "INSERT INTO fongo_client_downloads
             (library, hash, size, queued_at, tries, refusal, retry_at)
             VALUES (?, zeroblob(32), ?, 1, ?, ?, ?)",
        )
        .bind(&library.0[..])
        .bind(size)
        .bind(tries)
        .bind(refusal)
        .bind(now + 10 * day + wait)
        .execute(&mut a.conn)
        .await
        .unwrap();
        expected.push(now + wait);
    }
    for _ in 0..2 {
        a.download_up_to(&server, 0).await.unwrap();
        let deadlines: Vec<_> = a
            .queue("fongo_client_downloads")
            .await
            .into_iter()
            .map(|row| row.retry_at)
            .collect();
        assert_eq!(deadlines, expected);
        server.advance(10);
    }
}

/// An earlier build waited an hour for a file that was not on the server yet, and kept an index
/// of waits so computed. The first run of this build asks for the file as soon as it would have,
/// and keeps no more than its own index.
#[tokio::test]
async fn an_hour_an_earlier_build_set_a_file_not_there_yet_aside_for_is_cut_short() {
    let (server, [mut a, mut b]) = blob_server().await;
    let file = a.write("Middlemarch", "cover", &bytes(29, 400)).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().parked, 1);
    a.upload(&server).await.unwrap();
    for sql in [
        "UPDATE fongo_client_downloads SET retry_at = retry_at - 15 + 3600",
        "CREATE INDEX fongo_client_downloads_retry_start
            ON fongo_client_downloads (library, retry_at - (3600 << (tries - 1)))
            WHERE retry_at > 0",
    ] {
        sqlx::query(sql).execute(&mut b.conn).await.unwrap();
    }
    assert_eq!(b.download(&server).await.unwrap().done, 0);
    server.advance(15);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&file));
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE name LIKE 'fongo_client_downloads_retry%'",
    )
    .fetch_all(&mut b.conn)
    .await
    .unwrap();
    assert_eq!(indexes, ["fongo_client_downloads_retry_began"]);
}

/// The retry index can be installed on an already populated queue. A
/// correction leaves a wait that started after a lease was taken alone.
#[tokio::test]
async fn retry_clock_respects_the_selected_queue_and_pending_waits() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    let other = [99u8; 16];
    let now = server.time() as i64;
    let later = now + 10 * DAY as i64;
    let tables = ["fongo_client_uploads", "fongo_client_downloads"];
    for table in tables {
        for (size, id, owner, start) in [
            (1, library.0, None, later),
            (2, other, None, later),
            (3, library.0, Some(vec![9u8; 16]), later),
            (4, library.0, None, now - 1),
        ] {
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {table} (library, hash, size, queued_at, lease_owner, lease_until, retry_at)
                 VALUES (?, zeroblob(32), ?, 1, ?, ?, ?)"
            )))
            .bind(&id[..]).bind(size).bind(owner).bind(start + 600).bind(start + 3600)
            .execute(&mut a.conn).await.unwrap();
        }
    }
    let times = async |a: &mut Dev, table: &str| -> Vec<i64> {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT retry_at FROM {table} ORDER BY size"
        )))
        .fetch_all(&mut a.conn)
        .await
        .unwrap()
    };
    let original = [later + 3600, later + 3600, later + 3600, now + 3599];
    let adjusted = [now + 3600, later + 3600, later + 3600, now + 3599];
    a.upload_up_to(&server, 0).await.unwrap();
    assert_eq!(times(&mut a, tables[0]).await, adjusted);
    assert_eq!(times(&mut a, tables[1]).await, original);
    a.download_up_to(&server, 0).await.unwrap();
    assert_eq!(times(&mut a, tables[1]).await, adjusted);
}

/// A dropped upload taken while the clock was fast must not prevent a
/// later run sending the file after the clock has been corrected.
#[tokio::test]
async fn a_clock_correction_releases_a_future_upload_lease() {
    let (server, [mut a, _]) = blob_server().await;
    let file = a.write("Middlemarch", "cover", &bytes(12, 400)).await;
    a.sync(&server).await.unwrap();
    a.download_up_to(&server, 0).await.unwrap();
    let now = server.time();
    server.advance(10 * DAY);
    a.store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let gate = a.store.gate(Step::Open);
    tokio::select! {
        result = a.upload(&server) => panic!("upload did not stop: {result:?}"),
        () = gate.reached() => {}
    }
    assert!(a.queue("fongo_client_uploads").await[0].held);
    assert_eq!(a.upload(&server).await.unwrap().done, 0);
    server.with(|s| s.now = now);
    assert_eq!(a.upload(&server).await.unwrap().done, 1);
    assert!(complete(&server, &a, &file));
    assert!(a.queue("fongo_client_uploads").await.is_empty());
}

/// The retry was already due when a second run took the lease. Its
/// cancellation must not revive the old wait on a corrected clock.
#[tokio::test]
async fn a_clock_correction_releases_a_cancelled_upload_retry() {
    let (server, [mut a, _]) = blob_server().await;
    let data = bytes(12, 400);
    let file = FileRef::of(&data);
    a.book("Middlemarch", "cover", file).await;
    a.sync(&server).await.unwrap();
    let now = server.time();
    server.advance(10 * DAY);
    assert_eq!(a.upload(&server).await.unwrap().parked, 1);
    let retry = server.time() + 3600;
    assert_eq!(
        a.queue("fongo_client_uploads").await[0].retry_at,
        retry as i64
    );
    server.advance(3600);
    a.store.put(&data);
    a.store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
    let gate = a.store.gate(Step::Open);
    tokio::select! {
        result = a.upload(&server) => panic!("retry did not stop: {result:?}"),
        () = gate.reached() => {}
    }
    assert!(a.queue("fongo_client_uploads").await[0].held);
    assert_eq!(a.upload(&server).await.unwrap().done, 0);
    server.with(|s| s.now = now);
    a.upload_up_to(&server, 0).await.unwrap();
    let row = &a.queue("fongo_client_uploads").await[0];
    assert!(row.held, "only takeover can replace the owner");
    assert_eq!(row.retry_at, 0);
    assert_eq!(a.upload(&server).await.unwrap().done, 1);
    assert!(complete(&server, &a, &file));
    assert!(a.queue("fongo_client_uploads").await.is_empty());
}

/// The report counts every due file even at a zero limit. Compare with
/// that baseline to isolate the SQLite cost of selecting the first file.
#[tokio::test]
async fn selecting_one_file_does_not_sort_the_whole_ready_queue() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let mut costs = Vec::new();
    for table in ["fongo_client_uploads", "fongo_client_downloads"] {
        sqlx::query(AssertSqlSafe(format!(
            "WITH RECURSIVE files(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM files WHERE n < 20000)
             INSERT INTO {table} (library, hash, size, queued_at, lease_owner, lease_until)
             SELECT ?1, CAST(printf('%032x', n) AS BLOB), 100, 1, zeroblob(16), ?2 FROM files"
        )))
        .bind(&a.credentials.library_id().0[..])
        .bind((server.time() + 600) as i64)
        .execute(&mut a.conn)
        .await
        .unwrap();
        let mut ticks = Vec::new();
        for limit in [0, 0, 1] {
            let work = Arc::new(AtomicUsize::new(0));
            let count = work.clone();
            a.conn
                .lock_handle()
                .await
                .unwrap()
                .set_progress_handler(100, move || {
                    count.fetch_add(1, Ordering::Relaxed);
                    true
                });
            let report = if table == "fongo_client_uploads" {
                a.upload_up_to(&server, limit).await.unwrap()
            } else {
                a.download_up_to(&server, limit).await.unwrap()
            };
            a.conn
                .lock_handle()
                .await
                .unwrap()
                .remove_progress_handler();
            assert_eq!(report.waiting, 20000);
            ticks.push(work.load(Ordering::Relaxed));
        }
        costs.push((table, ticks[1], ticks[2]));
    }
    eprintln!("SQLite ticks for counting and taking one file: {costs:?}");
    assert!(costs.iter().all(|(_, baseline, one)| *one < baseline + 100));
}

/// Even a run taking the whole queue should open its first file after
/// a bounded read. Stop before the final count of files still waiting.
#[tokio::test]
async fn an_unlimited_transfer_starts_before_reading_the_whole_queue() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    a.upload_up_to(&server, 0).await.unwrap();
    a.download_up_to(&server, 0).await.unwrap();
    let mut costs = Vec::new();
    for table in ["fongo_client_uploads", "fongo_client_downloads"] {
        sqlx::query(AssertSqlSafe(format!(
            "WITH RECURSIVE files(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM files WHERE n < 20000)
             INSERT INTO {table} (library, hash, size, queued_at)
             SELECT ?1, CAST(printf('%032x', n) AS BLOB), 100, 1 FROM files"
        )))
        .bind(&a.credentials.library_id().0[..])
        .execute(&mut a.conn)
        .await
        .unwrap();
        for mix in [
            "new",
            "all due",
            "last 101",
            "one in three",
            "expired",
            "clock reset",
            "few expired",
        ] {
            if matches!(mix, "expired" | "clock reset" | "few expired") {
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {table} SET lease_owner = zeroblob(16), retry_at = 0,
                       lease_until = CASE
                         WHEN ?2 = 'clock reset' THEN ?1 + 601
                         WHEN ?2 = 'few expired' AND hash <= CAST(printf('%032x', 19899) AS BLOB)
                           THEN ?1 + 600
                         ELSE ?1 END"
                )))
                .bind(server.time() as i64)
                .bind(mix)
                .execute(&mut a.conn)
                .await
                .unwrap();
            } else if mix != "new" {
                // The last 101 exceed a page but sit behind 19,899 waiting
                // rows. Interleaved retries should still use transfer order.
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {table} SET lease_owner = NULL, tries = 1,
                       retry_at = CASE
                         WHEN ?2 = 'last 101' AND hash <= CAST(printf('%032x', 19899) AS BLOB)
                           THEN ?1 + 1800
                         WHEN ?2 = 'one in three' AND CAST(hash AS INTEGER) % 3 != 0
                           THEN ?1 + 1800
                         ELSE ?1 END"
                )))
                .bind(server.time() as i64)
                .bind(mix)
                .execute(&mut a.conn)
                .await
                .unwrap();
            }
            let work = Arc::new(AtomicUsize::new(0));
            let count = work.clone();
            a.conn
                .lock_handle()
                .await
                .unwrap()
                .set_progress_handler(100, move || {
                    count.fetch_add(1, Ordering::Relaxed);
                    true
                });
            a.store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
            let gate = a.store.gate(Step::Open);
            let run = async {
                if table == "fongo_client_uploads" {
                    a.upload_up_to(&server, usize::MAX).await
                } else {
                    a.download_up_to(&server, usize::MAX).await
                }
            };
            tokio::select! {
                result = run => panic!("did not reach store: {result:?}"),
                () = gate.reached() => {}
            }
            a.conn
                .lock_handle()
                .await
                .unwrap()
                .remove_progress_handler();
            costs.push((table, mix, work.load(Ordering::Relaxed)));
        }
    }
    eprintln!("SQLite ticks before first open: {costs:?}");
    assert!(costs.iter().all(|(_, _, ticks)| *ticks < 150));
}

/// Exercise page boundaries within and between download priorities, with
/// tied timestamps, ready files and retries interleaved in both queues.
#[tokio::test]
async fn an_unlimited_transfer_visits_every_due_file_once_in_order() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    for table in ["fongo_client_uploads", "fongo_client_downloads"] {
        let uploading = table == "fongo_client_uploads";
        let flag = if uploading { "heal" } else { "requested" };
        sqlx::query(AssertSqlSafe(format!(
            "WITH RECURSIVE files(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM files WHERE n < 437)
             INSERT INTO {table} (library, hash, size, queued_at, retry_at, {flag})
             SELECT ?1, CAST(printf('%032x', n) AS BLOB), n % 5, n % 3, n % 2, ?2 AND n % 4 < 2
             FROM files"
        )))
        .bind(&a.credentials.library_id().0[..])
        .bind(!uploading)
        .execute(&mut a.conn)
        .await
        .unwrap();
        // Mix both kinds of stale lease with unclaimed files across page boundaries.
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET lease_owner = zeroblob(16),
                lease_until = CASE WHEN size = 0 THEN ?1 ELSE ?1 + 601 END WHERE size < 2"
        )))
        .bind(server.time() as i64)
        .execute(&mut a.conn)
        .await
        .unwrap();
        let expected: Vec<_> = a
            .queue(table)
            .await
            .into_iter()
            .map(|row| row.file)
            .collect();
        a.store.with(|s| s.opened.clear());
        let report = if uploading {
            a.upload_up_to(&server, usize::MAX).await.unwrap()
        } else {
            a.download_up_to(&server, usize::MAX).await.unwrap()
        };
        assert_eq!(report.waiting, 0);
        assert_eq!(a.store.with(|s| s.opened.clone()), expected, "{table}");
    }
}

/// Files the store cannot serve now are left due as they were, with no try counted, and the run
/// takes the next in their place; once the store can serve them, the next run sends them.
#[tokio::test]
async fn files_the_store_cannot_serve_now_wait_as_they_were_and_the_run_takes_the_next() {
    let (server, [mut a, _b]) = blob_server().await;
    for (n, title) in [(17, "Middlemarch"), (18, "Romola"), (19, "Adam Bede")] {
        a.write(title, "cover", &bytes(n, 400)).await;
    }
    a.sync(&server).await.unwrap();
    // The first run's walk of the state's references opens each file: walk it first.
    a.download(&server).await.unwrap();
    let queued = a.queue("fongo_client_uploads").await;
    let order: Vec<FileRef> = queued.iter().map(|row| row.file).collect();
    for file in &order[..2] {
        a.store.set_away(file, true);
    }
    let report = a.upload_up_to(&server, 1).await.unwrap();
    assert_eq!(
        (report.done, report.parked, report.away, report.waiting),
        (1, 0, 2, 2),
        "{report:?}"
    );
    assert!(complete(&server, &a, &order[2]));
    assert_eq!(a.queue("fongo_client_uploads").await, queued[..2]);
    assert_eq!(
        a.status(&order[..2]).await,
        [FileStatus::ToUpload { refused: None }; 2]
    );
    for file in &order[..2] {
        a.store.set_away(file, false);
    }
    let report = a.upload(&server).await.unwrap();
    assert_eq!((report.done, report.away, report.waiting), (2, 0, 0));
    assert!(order.iter().all(|file| complete(&server, &a, file)));
}

/// A download the store cannot go on with now, at any of its operations, keeps its progress
/// and is due again at once, with no try counted; the next run finishes it.
#[tokio::test]
async fn a_download_the_store_cannot_go_on_with_now_keeps_its_progress_and_is_due() {
    let content = bytes(20, 2 * FILE_CHUNK_LEN + 10);
    // Every one of the first operations, then ever further apart, through reading the file back.
    let mut kept = false;
    for n in (1..=8).chain((4..).map(|k| 1 << k)) {
        let (server, [mut a, mut b]) = blob_server().await;
        let file = a.write("Middlemarch", "cover", &content).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.upload(&server).await.unwrap();
        b.store.away_at(Some(n));
        let report = b.download(&server).await.unwrap();
        let reached = b.store.with(|s| s.ops >= s.away_at.unwrap());
        b.store.away_at(None);
        if !reached {
            assert_eq!(report.done, 1);
            assert!(kept, "no run stopped with progress made");
            return;
        }
        assert_eq!(
            (report.done, report.parked, report.away),
            (0, 0, 1),
            "at {n}: {report:?}"
        );
        let rows = b.queue("fongo_client_downloads").await;
        assert_eq!(rows.len(), 1, "at {n}");
        let row = rows[0];
        assert_eq!(
            (row.tries, row.refusal, row.held),
            (0, None, false),
            "at {n}: {row:?}"
        );
        assert!(row.retry_at <= server.time() as i64, "at {n}: {row:?}");
        kept |= row.progress > 0;
        let durable = (row.progress as usize * FILE_CHUNK_LEN).min(content.len());
        assert!(
            row.progress == 0
                || b.store
                    .partials_of(&file)
                    .iter()
                    .any(|(_, len)| *len >= durable),
            "at {n}: {row:?}"
        );
        let report = b.download(&server).await.unwrap();
        assert_eq!((report.done, report.away), (1, 0), "at {n}");
        assert_eq!(b.store.get(&file).as_deref(), Some(&content[..]), "at {n}");
        assert!(b.accepted().iter().all(|(_, right)| *right), "at {n}");
    }
}

/// An upload run asks the server about the files the store cannot serve now only in the look's
/// lists, as long as it takes, never one query for each: with the one file it may take behind 39
/// away, a run of one file asks about all forty in one list, or in four of ten where the server
/// takes ten, and nothing more as it passes the away files over.
#[tokio::test]
async fn files_the_store_cannot_serve_now_are_asked_about_in_whole_lists() {
    for (limit, queries) in [(None, 1), (Some(10), 4)] {
        let (server, [mut a, _b]) = blob_server().await;
        server.with(|s| s.caps.max_query_ids = limit);
        for n in 0..40 {
            let content = bytes(100 + n, 300 + usize::from(n));
            a.write(&format!("Middlemarch {n}"), "cover", &content)
                .await;
        }
        a.sync(&server).await.unwrap();
        // The first run's walk of the state's references opens each file: walk it first.
        a.download(&server).await.unwrap();
        let queued = a.queue("fongo_client_uploads").await;
        for row in &queued[..39] {
            a.store.set_away(&row.file, true);
        }
        let asked = || {
            server.with(|s| {
                s.requests
                    .iter()
                    .filter(|(m, t)| *m == Method::Post && t.ends_with("/blobs/query"))
                    .count()
            })
        };
        let before = asked();
        let report = a.upload_up_to(&server, 1).await.unwrap();
        assert_eq!(
            (report.done, report.away, report.waiting),
            (1, 39, 39),
            "{limit:?}: {report:?}"
        );
        assert!(complete(&server, &a, &queued[39].file));
        assert_eq!(asked() - before, queries, "{limit:?}");
    }
}

/// A file the store cannot serve now, asked for by `fetch`, stays asked for and due, with no
/// refusal: the next run downloads it.
#[tokio::test]
async fn a_fetch_the_store_cannot_serve_now_stays_asked_for() {
    let (server, [mut a, mut b]) = blob_server().await;
    let file = a.write("Middlemarch", "cover", &bytes(21, 400)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.upload(&server).await.unwrap();
    b.store.set_away(&file, true);
    let status = b.fetch(&server, file).await.unwrap();
    assert_eq!(status, to_download(true, None));
    b.store.set_away(&file, false);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&file));
}

/// A download whose outcome is recorded stays done whatever the store answers when asked to
/// discard the partial file nothing names any more: a file found held, one no longer wanted
/// before its download, and one dropped while its download was in flight.
#[tokio::test]
async fn a_download_done_stays_done_whatever_the_discard_of_its_partial_file_answers() {
    for refusal in [Refusal::NotNow, Refusal::Failed] {
        let (server, [mut a, mut b]) = blob_server().await;
        let content = bytes(42, 3000);
        let held = a.write("Middlemarch", "cover", &content).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.store.put(&content);
        b.store.with(|s| s.refuse_discard = Some(refusal));
        let report = b.download(&server).await.unwrap();
        assert_eq!(
            (report.done, report.parked, report.away),
            (1, 0, 0),
            "held, {refusal:?}: {report:?}"
        );
        assert_eq!(b.queue("fongo_client_downloads").await, []);
        assert!(b.store.holds(&held));

        let unwanted = a.write("Romola", "cover", &bytes(43, 3000)).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        sqlx::query("UPDATE books SET cover = NULL")
            .execute(&mut b.conn)
            .await
            .unwrap();
        b.replica.collect(&mut b.conn).await.unwrap();
        let report = b.download(&server).await.unwrap();
        assert_eq!(
            (report.done, report.parked, report.away),
            (1, 0, 0),
            "unwanted, {refusal:?}: {report:?}"
        );
        assert_eq!(b.status(&[unwanted]).await, [FileStatus::Idle]);
        assert!(b.accepted().is_empty());

        let (server, [mut a, joined]) = blob_server().await;
        let path = support::scratch("discard-refused-in-flight").join("b.db");
        let path = path.to_str().unwrap().to_string();
        let mut b = Dev::at(&path, joined.credentials).await;
        let mut other = SqliteConnectOptions::new()
            .filename(&path)
            .connect()
            .await
            .unwrap();
        let dropped = a.write("Adam Bede", "cover", &bytes(44, 3000)).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.store.with(|s| s.refuse_discard = Some(refusal));
        let hold = server.hold_if(
            |r| r.method == Method::Get && r.target.ends_with("/chunks/0"),
            true,
        );
        let replica = Replica::new(registry(Fetch::Automatic));
        let (report, ()) = tokio::join!(b.download(&server), async {
            hold.reached().await;
            sqlx::query("UPDATE books SET cover = NULL")
                .execute(&mut other)
                .await
                .unwrap();
            replica.collect(&mut other).await.unwrap();
            hold.release();
        });
        let report = report.unwrap();
        assert_eq!(
            (report.done, report.parked, report.away),
            (1, 0, 0),
            "dropped in flight, {refusal:?}: {report:?}"
        );
        assert_eq!(b.status(&[dropped]).await, [FileStatus::Idle]);
        assert!(b.accepted().is_empty());
    }
}

/// A download whose bytes fail the final check counts its try and waits out its backoff
/// whatever the store answers when asked to discard the partial file it wrote: no run downloads
/// it again meanwhile, and no partial file is left beyond that one.
#[tokio::test]
async fn a_damaged_download_backs_off_whatever_the_discard_of_its_partial_file_answers() {
    for refusal in [Refusal::NotNow, Refusal::Failed] {
        let (server, [mut a, mut b]) = blob_server().await;
        let cover = a.write("Middlemarch", "cover", &bytes(45, 5000)).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.store.with(|s| {
            s.write_wrong = true;
            s.refuse_discard = Some(refusal);
        });
        let report = b.download(&server).await.unwrap();
        assert_eq!(
            (report.done, report.parked, report.away),
            (0, 1, 0),
            "{refusal:?}: {report:?}"
        );
        assert_eq!(
            b.status(&[cover]).await,
            [to_download(false, Some(FileRefusal::Damaged))],
            "{refusal:?}"
        );
        let row = b.queue("fongo_client_downloads").await[0];
        assert_eq!(
            (row.tries, row.progress, row.held),
            (1, 0, false),
            "{refusal:?}"
        );
        assert!(row.retry_at > server.time() as i64, "{refusal:?}: {row:?}");
        for _ in 0..3 {
            let report = b.download(&server).await.unwrap();
            assert_eq!(
                (report.done, report.parked, report.away, report.bytes),
                (0, 0, 0, 0),
                "{refusal:?}: backing off"
            );
        }
        assert_eq!(b.store.partials_of(&cover).len(), 1, "{refusal:?}");
        assert!(b.accepted().is_empty());
    }
}

#[tokio::test]
async fn an_invalid_read_count_parks_only_the_affected_upload() {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(93, FILE_CHUNK_LEN + 90_000);
    let file = a.write("Middlemarch", "cover", &data).await;
    let other = a.write("Romola", "cover", b"other").await;
    a.sync(&server).await.unwrap();
    a.store.with(|s| s.overreport = Some(file));
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 1, None));
    assert!(!complete(&server, &a, &file));
    assert!(complete(&server, &a, &other));
    server.advance(3_600);
    // Reads straddle a chunk boundary. The unread tail must be fed exactly once.
    a.store.with(|s| {
        s.overreport = None;
        s.read_limit = Some(17_321);
        s.read = 0;
    });
    assert_eq!(a.upload(&server).await.unwrap().done, 1);
    assert_eq!(a.store.with(|s| s.read), file.size);
    b.sync(&server).await.unwrap();
    assert_eq!(b.download(&server).await.unwrap().done, 2);
    assert_eq!(b.store.get(&file), Some(data));
}

#[tokio::test]
async fn an_invalid_read_count_keeps_a_download_for_local_verification() {
    for len in [123, 90_000] {
        let (server, [mut a, mut b]) = blob_server().await;
        let data = bytes(94, len);
        let file = a.write("Middlemarch", "cover", &data).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        b.store.with(|s| s.overreport = Some(file));
        let report = b.download(&server).await.unwrap();
        assert_eq!((report.done, report.parked), (0, 1));
        assert!(b.accepted().is_empty());
        b.store.with(|s| {
            s.overreport = None;
            s.read_limit = Some(113);
        });
        server.advance(3_600);
        let retry = b.download(&server).await.unwrap();
        assert_eq!((retry.done, retry.bytes), (1, 0));
        assert_eq!(b.store.get(&file), Some(data));
    }
}

/// A store failure on one file sets that file aside and the run goes on with the next.
#[tokio::test]
async fn a_store_failure_on_one_file_parks_it_and_the_run_goes_on() {
    let (server, [mut a, _b]) = blob_server().await;
    let first = a.write("Middlemarch", "cover", &bytes(13, 400)).await;
    let second = a.write("Romola", "cover", &bytes(14, 400)).await;
    a.sync(&server).await.unwrap();
    // The first run's walk of the state's references opens each file: walk it first.
    a.download(&server).await.unwrap();
    a.store.fail_at(Some(1));
    let report = a.upload(&server).await.unwrap();
    a.store.fail_at(None);
    assert_eq!(uploaded(&report), (1, 1, None), "{report:?}");
    let done = [first, second].map(|f| complete(&server, &a, &f));
    assert_eq!(done.iter().filter(|d| **d).count(), 1, "{done:?}");
    server.advance(3_600);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &a, &first) && complete(&server, &a, &second));
}

/// A store failure on one download sets that file aside, keeping its partial file, and the run
/// goes on with the next; a later run finishes it.
#[tokio::test]
async fn a_store_failure_on_one_download_parks_it_and_the_run_goes_on() {
    let (server, [mut a, mut b]) = blob_server().await;
    let first = a.write("Middlemarch", "cover", &bytes(15, 400)).await;
    let second = a.write("Romola", "cover", &bytes(16, 500)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    // The first run's walk of the state's references opens each file: walk it first. The first
    // store operation is then the open of the smaller file.
    b.upload(&server).await.unwrap();
    b.store.fail_at(Some(1));
    let report = b.download(&server).await.unwrap();
    b.store.fail_at(None);
    assert_eq!((report.done, report.parked), (1, 1), "{report:?}");
    assert_eq!(
        (b.store.holds(&first), b.store.holds(&second)),
        (false, true)
    );
    server.advance(3_600);
    assert_eq!(b.download(&server).await.unwrap().done, 1);
    assert!(b.store.holds(&first));
    assert!(b.accepted().iter().all(|(_, right)| *right));
}

/// A store with no room left ends the run at the first write, before anything more is fetched
/// for it to refuse, and sets no file aside: the next run with room finishes every one.
#[tokio::test]
async fn a_download_the_store_has_no_room_for_stops_and_the_next_run_finishes() {
    let (server, [mut a, mut b]) = blob_server().await;
    let files = [
        a.write("Middlemarch", "cover", &bytes(46, 400)).await,
        a.write("Romola", "cover", &bytes(47, 500)).await,
        a.write("Felix Holt", "cover", &bytes(48, 2 * FILE_CHUNK_LEN + 5))
            .await,
    ];
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.with(|s| s.full = true);
    let from = server.with(|s| s.requests.len());
    let error = b.download(&server).await;
    assert!(
        matches!(&error, Err(Error::Store(e)) if e.is_full()),
        "{error:?}"
    );
    let chunks = server.with(|s| {
        let after = s.requests[from..].iter();
        after.filter(|(_, t)| t.contains("/chunks/")).count()
    });
    assert_eq!(chunks, 1);
    for row in b.queue("fongo_client_downloads").await {
        assert_eq!((row.tries, row.held), (0, false), "{row:?}");
    }
    b.store.with(|s| s.full = false);
    let report = b.download(&server).await.unwrap();
    assert_eq!((report.done, report.parked), (3, 0), "{report:?}");
    assert!(files.iter().all(|f| b.store.holds(f)));
}

struct FlakyReader {
    bytes: Vec<u8>,
    at: usize,
}

impl fongo_sync_client::FileReader for FlakyReader {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, StoreError> {
        let n = buf.len().min(self.bytes.len() - self.at);
        buf[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// A store whose every open gives one of several versions of the file.
#[derive(Clone)]
struct Flaky {
    versions: Arc<Vec<Vec<u8>>>,
    pick: Arc<StdMutex<u64>>,
}

impl FileStore for Flaky {
    type Reader = FlakyReader;
    type Partial = <MemStore as FileStore>::Partial;

    async fn partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<Self::Partial, StoreError> {
        MemStore::new().partial(file, token).await
    }

    async fn accept(&self, _: &FileRef, _: &PartialToken) -> Result<(), StoreError> {
        Err(StoreError::new("this store only uploads"))
    }

    async fn discard(&self, _: &FileRef, _: &PartialToken) -> Result<(), StoreError> {
        Ok(())
    }

    async fn open(&self, file: &FileRef) -> Result<Option<FlakyReader>, StoreError> {
        let mut p = self.pick.lock().unwrap();
        *p ^= *p << 13;
        *p ^= *p >> 7;
        *p ^= *p << 17;
        let v = &self.versions[(*p % self.versions.len() as u64) as usize];
        let _ = file;
        Ok(Some(FlakyReader {
            bytes: v.clone(),
            at: 0,
        }))
    }
}

/// Uploads from a store that gives other bytes on some opens (a chunk changed, the tail
/// changed, cut short, extended), with lost answers and a lying `have`: a blob is completed only
/// with the honest chunks.
#[tokio::test]
async fn an_upload_from_a_changing_store_completes_only_the_honest_blob() {
    let (server, [mut a, _b]) = {
        let server = Server::new();
        server.set_blobs(true);
        let devs = pair(&server).await;
        (server, devs)
    };
    let good = bytes(81, 2 * FILE_CHUNK_LEN + 900);
    let cover = a.write("Middlemarch", "cover", &good).await;
    let honest_chunks = sealed(a.credentials.library(), cover, &good, 0).1.chunks;
    let mut v1 = good.clone();
    v1[5] ^= 1;
    let mut v2 = good.clone();
    v2[FILE_CHUNK_LEN + 5] ^= 1;
    let mut v3 = good.clone();
    let last = v3.len() - 1;
    v3[last] ^= 1;
    let v4 = good[..good.len() - 1].to_vec();
    let mut v5 = good.clone();
    v5.push(7);
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    let id = id_of(&a, &cover);
    for round in 0..30u64 {
        let store = Flaky {
            versions: Arc::new(vec![
                good.clone(),
                v1.clone(),
                v2.clone(),
                v3.clone(),
                v4.clone(),
                v5.clone(),
            ]),
            pick: Arc::new(StdMutex::new(round * 7919 + 1)),
        };
        if round % 3 == 0 {
            server.lose_at(2 + (round % 5) as usize);
        }
        if round % 4 == 1 {
            server.lie_have(|_, state| {
                for h in state.have.iter_mut() {
                    h.n = (h.n + 1) % 3;
                }
            });
        }
        let r = upload(
            &mut a.conn,
            &a.replica,
            &server,
            &a.credentials,
            &store,
            || server.time(),
            10,
        )
        .await;
        server.behave();
        if complete(&server, &a, &cover) {
            let stored = server.blob(library, id).unwrap().chunks;
            assert_eq!(
                stored, honest_chunks,
                "round {round}: completed with other chunks ({r:?})"
            );
            return;
        }
        server.advance(2 * DAY);
    }
    panic!("never completed");
}

/// A download cut at every request and every store operation, then a crash of the store that
/// loses what was not synced, finishes on the next runs with exactly the file's bytes, and never
/// accepts anything else. A `fetch` so cut leaves its request for a later `download` run.
#[tokio::test]
async fn a_download_or_fetch_cut_anywhere_finishes_with_the_files_bytes() {
    for (field, len) in [
        ("cover", 700),
        ("cover", 2 * FILE_CHUNK_LEN + 3),
        ("text", 900),
    ] {
        // Uploaded once: each run is a new database and store of the second device's.
        let (server, [mut a, joined]) = blob_server().await;
        let data = bytes(51, len);
        let file = a.write("Middlemarch", field, &data).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        for cut in CUTS {
            for n in 1.. {
                let mut b = Dev::new(joined.credentials.clone()).await;
                b.sync(&server).await.unwrap();
                let store = b.store.clone();
                let reached = if field == "text" {
                    cut_at(&server, &store, cut, n, b.fetch(&server, file)).await
                } else {
                    cut_at(&server, &store, cut, n, b.download(&server)).await
                };
                if !reached {
                    break;
                }
                store.crash(n % 2 == 0);
                for _ in 0..4 {
                    server.advance(86_400);
                    b.download(&server).await.unwrap();
                }
                assert_eq!(
                    b.store.get(&file).as_ref(),
                    Some(&data),
                    "{field} {len} {cut:?} {n}"
                );
                assert!(b.accepted().iter().all(|(_, right)| *right));
                // A walk the cut met at the store queued the file to upload as well, since it
                // could not tell whether the file was held; an upload finds it complete.
                b.upload(&server).await.unwrap();
                assert_eq!(b.status(&[file]).await, [FileStatus::Idle]);
            }
        }
    }
}

/// A shared attachment may appear once per row in the application's list.
/// Pending writes also rule out every file, regardless of list length.
#[tokio::test]
async fn may_drop_checks_each_distinct_content_once_and_skips_checks_while_pending() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let held = FileRef::of(b"shared");
    let missing = FileRef::of(b"absent");
    server.complete_directly(a.credentials.library_id(), id_of(&a, &held));
    let pair = [held, missing];
    let many = pair.repeat(512);
    let distinct: Vec<_> = (0..1024u32)
        .map(|i| FileRef::of(&i.to_be_bytes()))
        .collect();
    let mut costs = Vec::new();
    for pending in [false, true] {
        if pending {
            a.write("Middlemarch", "text", b"pending").await;
        }
        let longer = if pending { &distinct } else { &many };
        for files in [&pair[..], &pair[..], longer.as_slice()] {
            let before = queries(&server);
            let (advice, cost) = a
                .sqlite_cost(async |device| device.may_drop(&server, files).await)
                .await;
            assert_eq!(queries(&server) - before, usize::from(!pending));
            assert_eq!(advice, [!pending, false].repeat(files.len() / 2));
            costs.push(cost);
        }
    }
    eprintln!(
        "SQLite instructions for warmup, two files and 1024 files, quiet then pending: {costs:?}"
    );
    for run in costs.chunks_exact(3) {
        assert!(run[2] <= run[1] + 100, "{costs:?}");
    }
}

/// A reply mentioning a file outside its query cannot stand in for the
/// reply to that file's own query.
#[tokio::test]
async fn may_drop_only_accepts_completion_for_the_current_query() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    server.with(|s| s.caps.max_query_ids = Some(1));
    let first = FileRef::of(b"first");
    let second = FileRef::of(b"second");
    let ids = [id_of(&a, &first), id_of(&a, &second)];
    server.complete_directly(a.credentials.library_id(), ids[0]);
    server.respond(move |r| {
        if !r.target.ends_with("/blobs/query") {
            return None;
        }
        let query: BlobIds = serde_json::from_slice(&r.body).unwrap();
        assert_eq!(query.ids.len(), 1);
        (query.ids == [ids[0]]).then(|| fongo_sync_client::Response {
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: serde_json::to_vec(&fongo_sync_client::protocol::api::CompleteBlobs {
                complete: ids.to_vec(),
            })
            .unwrap(),
        })
    });
    let before = queries(&server);
    assert_eq!(
        a.may_drop(&server, &[first, second, first, second]).await,
        [true, false, true, false]
    );
    assert_eq!(queries(&server) - before, 2);
}

/// An upload of any size for the same content blocks eviction. Keep the
/// queue check scoped to this library, including across batch boundaries.
#[tokio::test]
async fn may_drop_excludes_queued_files_across_local_batches() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    let other = fongo_sync_client::protocol::LibraryId([9; 16]);
    let mut files: Vec<_> = (0..1025u32)
        .map(|n| FileRef::of(&n.to_be_bytes()))
        .collect();
    let mut expected = vec![true; files.len()];
    for file in &files {
        server.complete_directly(library, id_of(&a, file));
    }
    for i in [0, 127, 128, 255, 256, 511, 512, 1023, 1024] {
        let owner = if i == 256 { other } else { library };
        for size in [1, 2] {
            sqlx::query(
                "INSERT INTO fongo_client_uploads (library, hash, size, queued_at)
                         VALUES (?, ?, ?, 0)",
            )
            .bind(&owner.0[..])
            .bind(&files[i].hash.0[..])
            .bind(size)
            .execute(&mut a.conn)
            .await
            .unwrap();
        }
        expected[i] = owner != library;
    }
    files.extend_from_within(126..130);
    expected.extend_from_within(126..130);
    let before = queries(&server);
    let start = std::time::Instant::now();
    assert_eq!(a.may_drop(&server, &files).await, expected);
    eprintln!(
        "Local checks and server queries for 1025 distinct files took {:?}",
        start.elapsed()
    );
    assert_eq!(queries(&server) - before, 2);
    let queued = [files[0], files[127], files[128]];
    assert_eq!(a.may_drop(&server, &queued).await, [false; 3]);
    assert_eq!(queries(&server) - before, 2);
}

#[tokio::test]
async fn may_drop_batches_large_queries_and_preserves_input_order() {
    let (server, [mut a, _]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let files: Vec<_> = (0..1003u32)
        .map(|n| FileRef::of(&n.to_be_bytes()))
        .collect();
    let mut expected = vec![false; files.len()];
    for i in [0, 999, 1001] {
        server.complete_directly(a.credentials.library_id(), id_of(&a, &files[i]));
        expected[i] = true;
    }
    for (limit, requests) in [(u32::MAX, 2), (500, 3)] {
        server.with(|s| s.caps.max_query_ids = Some(limit));
        let before = queries(&server);
        assert_eq!(a.may_drop(&server, &files).await, expected);
        assert_eq!(queries(&server) - before, requests);
    }
}

/// Another connection can name a local file after the server checked
/// its copy but before the application gets the answer.
#[tokio::test]
async fn may_drop_keeps_files_when_a_reference_is_written_during_the_query() {
    let (server, [joined, _]) = blob_server().await;
    let path = support::scratch("drop-during-query").join("a.db");
    let mut a = Dev::at(path.to_str().unwrap(), joined.credentials).await;
    let mut other = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    let file = a.write("Middlemarch", "text", &bytes(33, 300)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    assert_eq!(a.may_drop(&server, &[file]).await, [true]);

    let hold = server.hold_if(
        |r| r.method == Method::Post && r.target.ends_with("/blobs/query"),
        true,
    );
    let files = [file];
    let (advice, ()) = tokio::join!(a.may_drop(&server, &files), async {
        hold.reached().await;
        sqlx::query("INSERT INTO books (title, text) VALUES ('Romola', ?)")
            .bind(file.encode())
            .execute(&mut other)
            .await
            .unwrap();
        hold.release();
    });
    assert_eq!(advice, [false]);
    assert_eq!(a.may_drop(&server, &files).await, [false]);
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    assert_eq!(a.may_drop(&server, &files).await, [true]);
}

/// `may_drop`: never while an upload is queued or for an automatic content named; otherwise only
/// once the server holds the content complete.
#[tokio::test]
async fn may_drop_lets_a_copy_go_only_where_it_can_be_had_again() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(31, 100)).await;
    let text = a.write("Middlemarch", "text", &bytes(32, 100)).await;
    let loose = FileRef::of(&bytes(33, 100));
    a.sync(&server).await.unwrap();
    // Not even a content nothing names here, while the server lacks it: a reference this device
    // sent may be named elsewhere.
    assert_eq!(
        a.may_drop(&server, &[cover, text, loose]).await,
        [false, false, false]
    );
    // The upload of the on-demand file is lost on the server's side: still not droppable.
    a.upload(&server).await.unwrap();
    let library = a.credentials.library_id();
    let id = id_of(&a, &text);
    server.with(|s| {
        let files = &mut s.libraries.get_mut(&library).unwrap().files;
        files.complete.remove(&id);
        files.uploads.remove(&id);
    });
    assert_eq!(a.may_drop(&server, &[cover, text]).await, [false, false]);
    server.complete_with(library, a.credentials.library(), &bytes(32, 100));
    assert_eq!(a.may_drop(&server, &[cover, text]).await, [false, true]);
    // Evicted, it is idle and fetched again on request.
    b.sync(&server).await.unwrap();
    b.fetch(&server, text).await.unwrap();
    assert!(b.store.holds(&text));
    assert_eq!(b.may_drop(&server, &[text]).await, [true]);
    b.store.evict(&text);
    assert_eq!(b.status(&[text]).await, [FileStatus::Idle]);
    b.fetch(&server, text).await.unwrap();
    assert!(b.store.holds(&text));
}
/// A device writes a new on-demand reference to a file it holds, which another device retired
/// earlier and the server still holds; `may_drop` lets it delete its copy before its claim
/// reaches the server, the retirement would take effect, and the file would be gone for every
/// device. It must not.
#[tokio::test]
async fn may_drop_keeps_a_file_an_unsent_change_names() {
    let server = Server::new();
    server.set_blobs(true);
    server.with(|s| s.caps.blob_wait_days = Some(1));
    let [mut a, mut b] = pair(&server).await;
    let library = a.credentials.library_id();
    let body = bytes(51, 500);
    let text = b.write("Middlemarch", "text", &body).await;
    b.sync(&server).await.unwrap();
    b.upload(&server).await.unwrap();
    assert!(complete(&server, &b, &text));
    a.sync(&server).await.unwrap();
    sqlx::query("UPDATE books SET text = NULL")
        .execute(&mut b.conn)
        .await
        .unwrap();
    for _ in 0..4 {
        b.sync(&server).await.unwrap();
        a.sync(&server).await.unwrap();
    }
    let id = id_of(&a, &text);
    // Nothing on b names it any more: b's own advice lets it go.
    assert_eq!(b.may_drop(&server, &[text]).await, [true]);
    b.store.evict(&text);
    let retired = server.files(library).retirements.contains_key(&id);
    assert!(retired, "setup: b retired the file");
    // A has settled past the retirement; it now writes a new reference to the file, held here.
    a.store.put(&body);
    a.book("Romola", "text", text).await;
    let advice = a.may_drop(&server, &[text]).await;
    if advice == [true] {
        a.store.evict(&text);
    }
    server.advance(2 * DAY);
    b.sync(&server).await.unwrap();
    server.sweep(library);
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    let refers = a.replica.refers(&mut a.conn, &[text.hash]).await.unwrap();
    let available = complete(&server, &a, &text) || a.store.holds(&text) || b.store.holds(&text);
    assert!(
        !refers[0] || available,
        "a's state names the file, nobody holds it, after may_drop said {advice:?}"
    );
}

/// An envelope appended without its claims because the library was full leaves its ids to
/// claim: until they are claimed, no copy may go, though the server holds the file complete.
#[tokio::test]
async fn may_drop_keeps_a_file_while_ids_wait_to_be_claimed() {
    let (server, [mut a, _b]) = blob_server().await;
    let text = a.write("Middlemarch", "text", &bytes(52, 400)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    assert!(complete(&server, &a, &text));
    assert_eq!(a.may_drop(&server, &[text]).await, [true]);
    a.store.put(&bytes(53, 400));
    sqlx::query("INSERT INTO books (title, text, cover) VALUES ('Romola', ?, ?)")
        .bind(text.encode())
        .bind(FileRef::of(&bytes(53, 400)).encode())
        .execute(&mut a.conn)
        .await
        .unwrap();
    server.with(|s| s.max_records = Some(0));
    let report = a.sync(&server).await.unwrap();
    assert_eq!(report.files.claims_refused, Some(ErrorCode::LibraryFull));
    // The upload sealing queued finds the file complete; only the ids to claim are left.
    a.upload(&server).await.unwrap();
    assert_eq!(a.status(&[text]).await, [FileStatus::Idle]);
    assert_eq!(a.may_drop(&server, &[text]).await, [false]);
    server.with(|s| s.max_records = None);
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    assert_eq!(a.may_drop(&server, &[text]).await, [true]);
}

/// The download queue as layout 5 made it, before downloads named their partial files.
const DOWNLOADS_OF_LAYOUT_FIVE: [&str; 2] = [
    "CREATE TABLE IF NOT EXISTS fongo_client_downloads (
    library BLOB NOT NULL,
    hash BLOB NOT NULL,
    size INTEGER NOT NULL,
    queued_at INTEGER NOT NULL,
    retry_at INTEGER NOT NULL DEFAULT 0,
    tries INTEGER NOT NULL DEFAULT 0,
    refusal INTEGER,
    added INTEGER NOT NULL DEFAULT 0,
    chunks_done INTEGER NOT NULL DEFAULT 0,
    requested INTEGER NOT NULL DEFAULT 0,
    lease_owner BLOB,
    lease_until INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (library, hash, size)) WITHOUT ROWID",
    "CREATE INDEX IF NOT EXISTS fongo_client_downloads_due
    ON fongo_client_downloads (library, retry_at, size)",
];

/// Opening an old database offline must show its saved queues before the
/// first transfer upgrades them. Layouts 5 and 6 lack the upload heal flag.
#[tokio::test]
async fn file_status_reads_legacy_queues_without_upgrading() {
    let (server, [mut a, mut b]) = blob_server().await;
    let incoming = a.write("Middlemarch", "cover", b"incoming").await;
    a.sync(&server).await.unwrap();
    let outgoing = b.write("Romola", "cover", b"outgoing").await;
    b.sync(&server).await.unwrap();
    let id = b.credentials.library_id();
    let files = [incoming, outgoing, incoming];
    let expected = [
        to_download(false, None),
        FileStatus::ToUpload { refused: None },
        to_download(false, None),
    ];
    assert_eq!(b.status(&files).await, expected);
    // Automatic covers are queued for download even on the writer. The
    // individual status gives the pending upload priority on every layout.
    let mut downloads = [(incoming, expected[0]), (outgoing, expected[0])];
    downloads.sort_by_key(|(file, _)| (file.hash, file.size));

    as_layout_six(&mut b).await;
    sqlx::query("DROP TABLE fongo_client_moved")
        .execute(&mut b.conn)
        .await
        .unwrap();
    for layout in [6, 5] {
        if layout == 5 {
            for sql in [
                "DROP INDEX fongo_client_downloads_partials",
                "ALTER TABLE fongo_client_downloads DROP COLUMN accepting",
                "ALTER TABLE fongo_client_downloads DROP COLUMN partial",
                "UPDATE fongo_client_meta SET layout = 5",
            ] {
                sqlx::query(sql).execute(&mut b.conn).await.unwrap();
            }
        }
        sqlx::query("PRAGMA query_only = ON")
            .execute(&mut b.conn)
            .await
            .unwrap();
        assert_eq!(
            queued_uploads(&mut b.conn, id).await.unwrap(),
            [outgoing.hash]
        );
        assert_eq!(
            queued_downloads_page(&mut b.conn, id, None, 10)
                .await
                .unwrap(),
            downloads
        );
        assert_eq!(b.status(&files).await, expected, "layout {layout}");
        assert_eq!(layout_of(&mut b).await, layout);
        sqlx::query("PRAGMA query_only = OFF")
            .execute(&mut b.conn)
            .await
            .unwrap();
    }
}

async fn columns_of_downloads(dev: &mut Dev) -> Vec<String> {
    sqlx::query_scalar("SELECT name FROM pragma_table_info('fongo_client_downloads') ORDER BY cid")
        .fetch_all(&mut dev.conn)
        .await
        .unwrap()
}

async fn layout_of(dev: &mut Dev) -> i64 {
    sqlx::query_scalar("SELECT layout FROM fongo_client_meta")
        .fetch_one(&mut dev.conn)
        .await
        .unwrap()
}

/// Every row of `table`, as text, in order.
async fn rows_of(dev: &mut Dev, table: &str) -> Vec<String> {
    let columns: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT name FROM pragma_table_info('{table}') ORDER BY cid"
    )))
    .fetch_all(&mut dev.conn)
    .await
    .unwrap();
    let row = columns
        .iter()
        .map(|c| format!("coalesce(quote({c}), 'NULL')"))
        .collect::<Vec<_>>()
        .join(" || ',' || ");
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT {row} FROM {table} ORDER BY 1"
    )))
    .fetch_all(&mut dev.conn)
    .await
    .unwrap()
}

/// Tables a build of layout 5 wrote, which queued no downloads and kept no partial file's token,
/// with rows in every table: a failure part-way through the upgrade leaves them as they were, and
/// then the first download upgrades them in place, keeping every row, walks the state's
/// references into the queues and downloads what an automatic field names.
#[tokio::test]
async fn tables_of_layout_five_are_upgraded_in_place_and_then_download() {
    let (server, [mut a, mut b]) = blob_server().await;
    let cover = a.write("Middlemarch", "cover", &bytes(60, 700)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    let own = b.write("Romola", "cover", &bytes(61, 500)).await;
    b.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let library = b.credentials.library_id();
    for sql in [
        "INSERT INTO fongo_client_conflicts
           (library, batch, collection, gid, key, field, base, local, remote, remote_won)
         VALUES (?1, 1, 'books', x'01', NULL, 'title', NULL, x'02', x'03', 1)",
        "INSERT INTO fongo_client_unclaimed (library, id) VALUES (?1, zeroblob(32))",
        "INSERT INTO fongo_client_appended (library, seq, through, digest)
         VALUES (?1, 1000, 1000, zeroblob(32))",
        "INSERT INTO fongo_client_retiring (library, hash, since) VALUES (?1, zeroblob(32), 1)",
    ] {
        sqlx::query(sql)
            .bind(&library.0[..])
            .execute(&mut b.conn)
            .await
            .unwrap();
    }
    support::as_layout_eight(&mut b.conn).await;
    for sql in [
        "DROP TABLE fongo_client_named",
        "ALTER TABLE fongo_client_uploads DROP COLUMN heal",
        "DROP TABLE fongo_client_downloads",
        DOWNLOADS_OF_LAYOUT_FIVE[0],
        DOWNLOADS_OF_LAYOUT_FIVE[1],
        "UPDATE fongo_client_state SET rescan = 0, fetch_digest = NULL",
        "DROP TABLE fongo_client_moved",
        "DROP TABLE fongo_client_refused",
        "UPDATE fongo_client_meta SET layout = 5",
    ] {
        sqlx::query(sql).execute(&mut b.conn).await.unwrap();
    }
    let kept = [
        "fongo_client_appended",
        "fongo_client_passed",
        "fongo_client_unclaimed",
        "fongo_client_retiring",
        "fongo_client_uploads",
        "fongo_client_conflicts",
    ];
    let mut before = Vec::new();
    for table in kept {
        let rows = rows_of(&mut b, table).await;
        assert!(!rows.is_empty(), "{table} has rows");
        before.push(rows);
    }
    let downloads = columns_of_downloads(&mut b).await;

    // A failure part-way through the upgrade leaves layout 5 as it was.
    sqlx::query(
        "CREATE TEMP TRIGGER crash BEFORE UPDATE ON fongo_client_state
         BEGIN SELECT RAISE(ABORT, 'crash'); END",
    )
    .execute(&mut b.conn)
    .await
    .unwrap();
    assert!(matches!(b.download(&server).await, Err(Error::Database(_))));
    sqlx::query("DROP TRIGGER temp.crash")
        .execute(&mut b.conn)
        .await
        .unwrap();
    assert_eq!(layout_of(&mut b).await, 5);
    assert_eq!(columns_of_downloads(&mut b).await, downloads);
    for (table, rows) in kept.iter().zip(&before) {
        assert_eq!(&rows_of(&mut b, table).await, rows, "{table}");
    }

    let report = b.download(&server).await.unwrap();
    assert_eq!(layout_of(&mut b).await, 9);
    assert_eq!(report.done, 1, "{report:?}");
    assert_eq!(b.store.get(&cover), Some(bytes(60, 700)));
    for (table, rows) in kept.iter().zip(&before) {
        if *table != "fongo_client_uploads" {
            assert_eq!(&rows_of(&mut b, table).await, rows, "{table}");
        }
    }
    assert_eq!(
        b.status(&[own]).await,
        [FileStatus::ToUpload { refused: None }]
    );
    assert_eq!(b.upload(&server).await.unwrap().done, 1);
    assert!(complete(&server, &b, &own));
}

/// A run that takes over a row another run left first discards that run's partial file, which the
/// row no longer names: a store that refuses the discard, now or at all, leaves it behind, and the
/// file is downloaded all the same.
#[tokio::test]
async fn a_stale_partial_file_the_store_will_not_discard_holds_up_nothing() {
    for refusal in [Refusal::NotNow, Refusal::Failed] {
        let (server, [mut a, mut b]) = blob_server().await;
        let cover = a
            .write("Middlemarch", "cover", &bytes(46, 2 * FILE_CHUNK_LEN + 9))
            .await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        // A run dropped while it waits for the second chunk leaves its row naming its partial
        // file, one chunk done, held until its lease runs out.
        let hold = server.hold_if(
            |r| r.method == Method::Get && r.target.ends_with("/chunks/1"),
            false,
        );
        tokio::select! {
            _ = b.download(&server) => panic!("the run was to be dropped"),
            () = hold.reached() => {}
        }
        server.behave();
        server.advance(601);
        b.store.with(|s| s.refuse_discard = Some(refusal));
        let report = b.download(&server).await.unwrap();
        assert_eq!(
            (report.done, report.parked, report.away),
            (1, 0, 0),
            "{refusal:?}"
        );
        assert!(b.store.holds(&cover), "{refusal:?}");
        assert_eq!(b.store.partials_of(&cover).len(), 1, "{refusal:?}");
    }
}

/// The first run has read both rows when the second run parks the
/// second file. By the time the first run claims it, its first wait is
/// over. The next failure must use the second wait.
#[tokio::test]
async fn a_retry_after_an_overlapping_failure_uses_the_current_attempt_count() {
    for uploading in [true, false] {
        let server = Server::new();
        server.set_blobs(true);
        let made = create_library(&server, now).await.unwrap();
        let path = support::scratch("overlapping-retries").join("a.db");
        let mut a = Dev::at(path.to_str().unwrap(), made).await;
        for n in [1, 2] {
            a.book(&format!("Book {n}"), "cover", FileRef::of(&[n]))
                .await;
        }
        a.sync(&server).await.unwrap();
        a.download_up_to(&server, 0).await.unwrap();
        let mut other = Dev {
            conn: SqliteConnectOptions::new()
                .filename(path)
                .connect()
                .await
                .unwrap(),
            replica: Replica::new(registry(Fetch::Automatic)),
            credentials: a.credentials.clone(),
            store: a.store.clone(),
        };
        let table = if uploading {
            "fongo_client_uploads"
        } else {
            "fongo_client_downloads"
        };
        let rows = a.queue(table).await;
        assert_eq!(rows.len(), 2);
        let transfer = async |dev: &mut Dev| {
            if uploading {
                dev.upload(&server).await.unwrap()
            } else {
                dev.download(&server).await.unwrap()
            }
        };
        a.store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
        let gate = a.store.gate(Step::Open);
        let first = transfer(&mut a);
        tokio::pin!(first);
        tokio::select! {
            _ = gate.reached() => {}
            report = &mut first => panic!("first transfer did not stop: {report:?}"),
        }
        assert_eq!(transfer(&mut other).await.parked, 1);
        let parked = other.queue(table).await;
        assert!(parked[0].held);
        assert_eq!(parked[1].tries, 1);
        server.advance(3_600);
        gate.release();
        assert_eq!(first.await.parked, 2);
        let parked = other.queue(table).await;
        assert_eq!(parked[1].file, rows[1].file);
        assert_eq!(parked[1].tries, 2);
        // The upload's bytes are not held, and the download's file is not on the server yet.
        let second = if uploading { 7_200 } else { 60 };
        assert_eq!(
            parked[1].retry_at,
            (server.time() + second) as i64,
            "{table}"
        );
    }
}

/// A run reads the queue ahead of where it works, passing over rows whose files the store cannot
/// serve now. A row it read that another run or connection then set aside or finished is not
/// taken and does not count, so the run takes the next due row instead; one another run holds is
/// not taken, and counts.
#[tokio::test]
async fn a_row_set_aside_or_finished_after_the_queue_was_read_is_passed_over() {
    for up in [true, false] {
        for change in ["none", "park", "delete", "held"] {
            let server = Server::new();
            server.set_blobs(true);
            let made = create_library(&server, now).await.unwrap();
            let path = support::scratch(&format!("read-ahead-{up}-{change}")).join("a.db");
            let path = path.to_str().unwrap();
            let mut a = Dev::at(path, made).await;
            a.download(&server).await.unwrap();
            let table = if up {
                "fongo_client_uploads"
            } else {
                "fongo_client_downloads"
            };
            let insert = if up {
                "INSERT INTO fongo_client_uploads (library, hash, size, queued_at)
                 VALUES (?, ?, ?, ?)"
            } else {
                "INSERT INTO fongo_client_downloads (library, hash, size, queued_at, requested)
                 VALUES (?, ?, ?, ?, 0)"
            };
            let library = a.credentials.library_id().0;
            let file = |i: u8| FileRef {
                hash: ContentHash([10 + i; 32]),
                size: 5,
            };
            for i in 0..6u8 {
                sqlx::query(insert)
                    .bind(&library[..])
                    .bind(&file(i).hash.0[..])
                    .bind(5i64)
                    .bind(10 * i64::from(i))
                    .execute(&mut a.conn)
                    .await
                    .unwrap();
            }
            a.store.set_away(&file(0), true);
            a.store.set_away(&file(1), true);
            let store = a.store.clone();
            store.with(|s| {
                s.opened.clear();
                s.stop_at_open = Some(2);
            });
            let gate = store.gate(Step::Open);
            let mut other = SqliteConnectOptions::new()
                .filename(path)
                .connect()
                .await
                .unwrap();
            let at = server.time() as i64;
            let meanwhile = async {
                gate.reached().await;
                let sql = match change {
                    "park" => format!(
                        "UPDATE {table} SET tries = tries + 1, retry_at = {} WHERE hash = ?",
                        at + 100_000
                    ),
                    "delete" => format!("DELETE FROM {table} WHERE hash = ?"),
                    "held" => format!(
                        "UPDATE {table} SET lease_owner = x'09090909090909090909090909090909',
                                lease_until = {} WHERE hash = ?",
                        at + 600
                    ),
                    _ => "SELECT ?".to_owned(),
                };
                sqlx::query(AssertSqlSafe(sql.as_str()))
                    .bind(&file(2).hash.0[..])
                    .execute(&mut other)
                    .await
                    .unwrap();
                gate.release();
            };
            let run = async {
                let clock = || server.time();
                let (conn, replica, credentials) = (&mut a.conn, &a.replica, &a.credentials);
                if up {
                    upload(conn, replica, &server, credentials, &store, clock, 1).await
                } else {
                    download(conn, replica, &server, credentials, &store, clock, 1).await
                }
            };
            let ((), report) = tokio::join!(meanwhile, run);
            report.unwrap();
            let expected = match change {
                "none" => vec![file(0), file(1), file(2)],
                "park" | "delete" => vec![file(0), file(1), file(3)],
                _ => vec![file(0), file(1)],
            };
            assert_eq!(
                store.with(|s| s.opened.clone()),
                expected,
                "up {up}, {change}"
            );
        }
    }
}

async fn trio(server: &Server) -> [Dev; 3] {
    let made = create_library(server, now).await.unwrap();
    let code = made.recovery_code();
    let b = join_library(server, &code, now).await.unwrap();
    let c = join_library(server, &code, now).await.unwrap();
    [Dev::new(made).await, Dev::new(b).await, Dev::new(c).await]
}

fn queries(server: &Server) -> usize {
    server.with(|s| {
        s.requests
            .iter()
            .filter(|(m, t)| *m == Method::Post && t.ends_with("/blobs/query"))
            .count()
    })
}

/// A file the state names that the server lacks is uploaded by a device that holds it, whoever
/// named it: here the device that named it did so without its bytes, or was removed before it
/// uploaded, and the file is named in a field fetched automatically or in one fetched on demand.
#[tokio::test]
async fn a_device_holding_a_file_another_named_uploads_it_where_the_server_lacks_it() {
    for field in ["cover", "text"] {
        for removed in [false, true] {
            let (server, [mut a, mut b]) = blob_server().await;
            server.with(|s| s.caps.device_removal = true);
            // The first run walks the state's references, which queues what the store holds.
            b.download(&server).await.unwrap();
            let data = bytes(62, 900);
            let file = if removed {
                a.write("Middlemarch", field, &data).await
            } else {
                a.book("Middlemarch", field, FileRef::of(&data)).await;
                FileRef::of(&data)
            };
            b.store.put(&data);
            a.sync(&server).await.unwrap();
            b.sync(&server).await.unwrap();
            if removed {
                let device = a.credentials.device_id();
                remove_device(&server, &b.credentials, device, || server.time())
                    .await
                    .unwrap();
            } else {
                a.upload(&server).await.unwrap();
            }
            assert!(!complete(&server, &b, &file), "{field} {removed}");
            let report = b.upload(&server).await.unwrap();
            assert_eq!(uploaded(&report), (1, 0, None), "{field} {removed}");
            assert!(complete(&server, &b, &file), "{field} {removed}");
            assert!(b.queue("fongo_client_uploads").await.is_empty());
        }
    }
}

/// Two devices that hold a file a third named without its bytes upload it at once, one cut
/// anywhere in its upload: the other completes it, the first then finds it complete or completes
/// it too, and the server holds the honest blob.
#[tokio::test]
async fn two_devices_uploading_the_same_named_file_at_once_end_with_the_honest_blob() {
    let len = 2 * FILE_CHUNK_LEN + 3;
    for cut in [Cut::Lose, Cut::Hang(false), Cut::Hang(true)] {
        for n in 1.. {
            let server = Server::new();
            server.set_blobs(true);
            let [mut a, mut b, mut c] = trio(&server).await;
            b.download(&server).await.unwrap();
            c.download(&server).await.unwrap();
            let data = bytes(63, len);
            let file = FileRef::of(&data);
            a.book("Middlemarch", "text", file).await;
            b.store.put(&data);
            c.store.put(&data);
            a.sync(&server).await.unwrap();
            b.sync(&server).await.unwrap();
            c.sync(&server).await.unwrap();
            let store = b.store.clone();
            if !cut_at(&server, &store, cut, n, b.upload(&server)).await {
                break;
            }
            c.upload(&server).await.unwrap();
            for _ in 0..2 {
                server.advance(DAY);
                b.upload(&server).await.unwrap();
            }
            assert!(complete(&server, &b, &file), "{cut:?} {n}");
            let library = b.credentials.library_id();
            let stored = server.blob(library, id_of(&b, &file)).unwrap();
            assert_eq!(stored.chunks, honest(&b, &data).chunks, "{cut:?} {n}");
            for dev in [&mut b, &mut c] {
                assert!(
                    dev.queue("fongo_client_uploads").await.is_empty(),
                    "{cut:?} {n}"
                );
            }
        }
    }
}

/// A file whose upload row waits under a refusal keeps that wait and refusal when it is named
/// anew: one too large for the server is not tried again before its day is out. One only the look
/// at the contents named queued is forgotten once named no more, and is asked about afresh once
/// named anew, then waits out its refusal in turn.
#[tokio::test]
async fn a_named_file_parked_under_a_refusal_keeps_its_wait() {
    for sealed in [true, false] {
        let (server, [mut a, mut b]) = blob_server().await;
        b.download(&server).await.unwrap();
        let data = bytes(64, 900);
        let file = FileRef::of(&data);
        if sealed {
            b.write("Middlemarch", "text", &data).await;
            b.sync(&server).await.unwrap();
            a.sync(&server).await.unwrap();
        } else {
            a.book("Middlemarch", "text", file).await;
            b.store.put(&data);
            a.sync(&server).await.unwrap();
            b.sync(&server).await.unwrap();
        }
        server.with(|s| s.caps.max_blob_bytes = Some(10));
        assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 1, None));
        let parked = b.queue("fongo_client_uploads").await;
        assert_eq!(
            b.status(&[file]).await,
            [FileStatus::ToUpload {
                refused: Some(FileRefusal::TooLarge)
            }]
        );
        // Named no more, and then anew, by the other device.
        sqlx::query("UPDATE books SET text = NULL")
            .execute(&mut a.conn)
            .await
            .unwrap();
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        assert_eq!(b.queue("fongo_client_uploads").await.is_empty(), !sealed);
        a.book("Romola", "text", file).await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        server.advance(DAY / 2);
        if !sealed {
            assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 1, None));
        }
        let parked = if sealed {
            parked
        } else {
            b.queue("fongo_client_uploads").await
        };
        for _ in 0..3 {
            assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 0, None));
        }
        assert_eq!(b.queue("fongo_client_uploads").await, parked, "{sealed}");
        server.with(|s| s.caps.max_blob_bytes = None);
        server.advance(DAY);
        assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (1, 0, None));
        assert!(complete(&server, &b, &file));
    }
}

/// The server is asked about the contents a device holds in the run after they are named and
/// then once a day, in lists as long as it takes, and about nothing more on an idle library; a
/// file the server lost meanwhile is uploaded again at the next day's look.
#[tokio::test]
async fn held_contents_are_asked_about_once_a_day_and_one_lost_goes_up_again() {
    let (server, [mut a, mut b]) = blob_server().await;
    b.download(&server).await.unwrap();
    server.with(|s| s.caps.max_query_ids = Some(2));
    let mut files = Vec::new();
    for n in 0..5 {
        let data = bytes(70 + n, 500);
        files.push(a.write(&format!("Middlemarch {n}"), "text", &data).await);
        b.store.put(&data);
    }
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let before = queries(&server);
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 0, None));
    assert_eq!(queries(&server) - before, 3);
    for _ in 0..3 {
        server.advance(DAY / 4);
        let before = queries(&server);
        b.upload(&server).await.unwrap();
        assert_eq!(queries(&server), before);
    }
    let lost = id_of(&b, &files[2]);
    let library = b.credentials.library_id();
    server.with(|s| {
        let files = &mut s.libraries.get_mut(&library).unwrap().files;
        files.complete.remove(&lost);
        files.uploads.remove(&lost);
    });
    server.advance(DAY / 4);
    let before = queries(&server);
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (1, 0, None));
    // Three lists of the contents held, and nothing more: the run goes by the look's answer.
    assert_eq!(queries(&server) - before, 3);
    assert!(complete(&server, &b, &files[2]));
}

/// Makes the server lose `file`, whose blob it held complete.
fn lose(server: &Server, dev: &Dev, file: &FileRef) {
    let id = id_of(dev, file);
    let library = dev.credentials.library_id();
    server.with(|s| {
        let files = &mut s.libraries.get_mut(&library).unwrap().files;
        assert!(files.complete.remove(&id));
        files.uploads.remove(&id);
    });
}

const LOST: FileStatus = FileStatus::ToUpload {
    refused: Some(FileRefusal::NotOnServer),
};

/// Two devices that name one on-demand file, which the server held and both let go of or never
/// had, each having asked about it once.
async fn a_file_let_go() -> (Server, [Dev; 2], FileRef, Vec<u8>) {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(81, 700);
    let file = a.write("Middlemarch", "text", &data).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    for dev in [&mut a, &mut b] {
        dev.upload(&server).await.unwrap();
        dev.download(&server).await.unwrap();
    }
    assert_eq!(a.may_drop(&server, &[file]).await, [true]);
    a.store.evict(&file);
    (server, [a, b], file, data)
}

/// A file the server lost after every device let go of its copy is reported, once, by each device
/// that names it, at the first look a day after one that found it missing, and says so until the
/// server holds it again.
#[tokio::test]
async fn a_file_neither_the_server_nor_the_store_holds_is_reported_once_until_it_is_back() {
    let (server, mut devs, file, data) = a_file_let_go().await;
    lose(&server, &devs[0], &file);
    for day in 1..=5 {
        server.advance(DAY);
        for dev in &mut devs {
            dev.sync(&server).await.unwrap();
            let before = queries(&server);
            let report = dev.upload(&server).await.unwrap();
            assert_eq!(uploaded(&report), (0, usize::from(day == 2), None), "{day}");
            assert_eq!(report.waiting, 0, "{day}");
            assert_eq!(queries(&server) - before, 1, "{day}");
            // The same day's next run says nothing more.
            assert_eq!(uploaded(&dev.upload(&server).await.unwrap()), (0, 0, None));
            let status = if day == 1 { FileStatus::Idle } else { LOST };
            assert_eq!(dev.status(&[file]).await, [status], "{day}");
            // This device has no bytes of it to send.
            let library = dev.credentials.library_id();
            let queued = queued_uploads(&mut dev.conn, library).await.unwrap();
            assert_eq!(queued, [], "{day}");
        }
    }
    let library = devs[0].credentials.library_id();
    server.complete_with(library, devs[0].credentials.library(), &data);
    server.advance(DAY);
    for dev in &mut devs {
        assert_eq!(uploaded(&dev.upload(&server).await.unwrap()), (0, 0, None));
        assert_eq!(dev.status(&[file]).await, [FileStatus::Idle]);
    }
    // Lost again, it is reported again.
    lose(&server, &devs[0], &file);
    let mut parked = 0;
    for _ in 0..3 {
        server.advance(DAY);
        parked += devs[0].upload(&server).await.unwrap().parked;
    }
    assert_eq!(parked, 1);
}

/// A file a device still holds goes up again and is reported by none; one whose holder comes back
/// only after it was reported goes up too, and is reported no longer.
#[tokio::test]
async fn a_lost_file_some_device_holds_goes_up_again_and_its_report_ends() {
    for late in [false, true] {
        let (server, [mut a, mut b], file, data) = a_file_let_go().await;
        b.store.put(&data);
        lose(&server, &a, &file);
        server.advance(DAY);
        assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 0, None));
        assert_eq!(a.status(&[file]).await, [FileStatus::Idle]);
        if late {
            server.advance(DAY);
            assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 1, None));
            assert_eq!(a.status(&[file]).await, [LOST]);
        }
        assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (1, 0, None));
        assert!(complete(&server, &b, &file));
        assert_eq!(b.status(&[file]).await, [FileStatus::Idle]);
        for _ in 0..3 {
            server.advance(DAY);
            assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 0, None));
            assert_eq!(a.status(&[file]).await, [FileStatus::Idle]);
        }
    }
}

/// A device that comes to hold a file it reported sends it at its next look, as one it never
/// reported.
#[tokio::test]
async fn a_reported_file_that_comes_into_the_store_goes_up() {
    let (server, [mut a, _b], file, data) = a_file_let_go().await;
    lose(&server, &a, &file);
    for _ in 0..2 {
        server.advance(DAY);
        a.upload(&server).await.unwrap();
    }
    assert_eq!(a.status(&[file]).await, [LOST]);
    a.store.put(&data);
    server.advance(DAY);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &a, &file));
    assert_eq!(a.status(&[file]).await, [FileStatus::Idle]);
}

/// The files of the tests of a chunk the server lost: how long each is, which chunk went, and whether
/// that was between two runs of its upload, or else once the server held it complete.
const UNREADABLE: [(usize, u64, bool); 5] = [
    (700, 0, false),
    (2 * FILE_CHUNK_LEN + 10, 0, false),
    (2 * FILE_CHUNK_LEN + 10, 1, false),
    (2 * FILE_CHUNK_LEN + 10, 2, false),
    (2 * FILE_CHUNK_LEN + 10, 0, true),
];

/// A file `a` uploaded and holds and `b` was told of in `field`, which the server holds complete and
/// of which it cannot read one chunk, as `case` says.
async fn an_unreadable_file(field: &str, case: (usize, u64, bool)) -> (Server, [Dev; 2], FileRef) {
    let (len, n, between) = case;
    let (server, [mut a, mut b]) = blob_server().await;
    let library = a.credentials.library_id();
    let file = a.write("Middlemarch", field, &bytes(85, len)).await;
    let id = id_of(&a, &file);
    a.sync(&server).await.unwrap();
    if between {
        // The capabilities, the look's question, the begin and the first chunk.
        server.fail_at(5);
        assert!(matches!(a.upload(&server).await, Err(Error::Transport(_))));
        server.behave();
        server.lose_chunk(library, id, n);
    }
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    if !between {
        server.lose_chunk(library, id, n);
    }
    b.sync(&server).await.unwrap();
    assert!(complete(&server, &a, &file));
    (server, [a, b], file)
}

/// A file the server calls complete and cannot read is not let go of by the one device that holds it:
/// the file could not be had again.
#[tokio::test]
#[ignore = "known loss: may_drop takes the server's word that a file is complete, so the last copy of one it cannot read goes"]
async fn may_drop_keeps_the_last_copy_of_a_file_the_server_cannot_read() {
    let mut lost = Vec::new();
    for case in UNREADABLE {
        let (server, mut devs, file) = an_unreadable_file("text", case).await;
        let advice = devs[0].may_drop(&server, &[file]).await;
        if advice == [true] {
            devs[0].store.evict(&file);
        }
        let mut told = 0;
        for _ in 0..5 {
            server.advance(DAY);
            for dev in &mut devs {
                dev.sync(&server).await.unwrap();
                told += dev.upload(&server).await.unwrap().parked;
                let _ = dev.fetch(&server, file).await;
            }
        }
        if !devs.iter().any(|dev| dev.store.holds(&file)) {
            lost.push((case, advice, told));
        }
    }
    assert!(
        lost.is_empty(),
        "no device holds the file nor can fetch it; each case, the advice and the reports of the \
         uploads since: {lost:#?}"
    );
}

/// A file the server calls complete and cannot read reaches the device that lacks it once the one
/// that holds it has looked again, or else the holder is told that the others cannot have it.
#[tokio::test]
#[ignore = "known loss: a device that holds a file the server cannot read never learns of it nor sends it again"]
async fn a_file_the_server_cannot_read_goes_up_again_or_its_holder_is_told() {
    let mut silent = Vec::new();
    for case in UNREADABLE {
        let (server, [mut a, mut b], file) = an_unreadable_file("cover", case).await;
        let mut reports = Vec::new();
        for _ in 0..5 {
            server.advance(DAY);
            a.sync(&server).await.unwrap();
            reports.push(uploaded(&a.upload(&server).await.unwrap()));
            // Its own copy, which its sync read of in the log, is no download.
            a.download(&server).await.unwrap();
            for _ in 0..3 {
                let _ = b.download(&server).await;
            }
        }
        let status = a.status(&[file]).await;
        let told = reports.iter().any(|r| r.1 > 0) || status != [FileStatus::Idle];
        if !b.store.holds(&file) && !told {
            silent.push((case, reports));
        }
    }
    assert!(
        silent.is_empty(),
        "the file is on one device alone, which was told nothing; each case and the daily uploads: \
         {silent:#?}"
    );
}

/// A device that needs a file the server cannot read is told at each try: two runs fail with the
/// server's error, and the third counts the file as set aside and takes those behind it. The tries
/// grow apart to one a day, no chunk it has is fetched again, and the file comes once the server
/// reads it.
#[tokio::test]
async fn a_file_the_server_cannot_read_is_reported_and_tried_less_and_less_often() {
    for case in [UNREADABLE[0], UNREADABLE[2]] {
        let (server, [mut a, mut b], file) = an_unreadable_file("cover", case).await;
        let library = a.credentials.library_id();
        let larger = bytes(86, 3 * FILE_CHUNK_LEN);
        let behind = a.write("Romola", "cover", &larger).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        let id = id_of(&b, &file);
        let asked = |n| server.count(Method::Get, &Route::BlobChunk(library, id, n).path());

        let (mut failed, mut parked, mut last) = (0, 0, 0);
        for hour in 0..30 * 24 {
            match b.download(&server).await {
                Err(Error::Server {
                    code: ErrorCode::Internal,
                    ..
                }) => failed += 1,
                Ok(report) => {
                    parked += report.parked;
                    if report.parked > 0 {
                        last = hour;
                    }
                }
                other => panic!("{case:?}: {other:?}"),
            }
            assert_eq!(b.store.holds(&behind), hour >= 2, "{case:?} {hour}");
            assert_eq!(b.status(&[file]).await.len(), 1);
            server.advance(3_600);
        }
        assert!(!b.store.holds(&file));
        assert_eq!(asked(case.1), failed + parked, "{case:?}");
        assert_eq!(failed, 2 * parked, "{case:?}");
        // Waits of 1, 2, 4, 8 and 16 hours, then of a day, and two runs more each time.
        assert!((25..=35).contains(&parked), "{case:?}: {parked}");
        assert!(last > 28 * 24, "{case:?}: given up after {last} hours");
        for n in 0..case.1 {
            assert_eq!(asked(n), 1, "{case:?}: chunk {n}");
        }
        assert!(matches!(
            b.status(&[file]).await[..],
            [FileStatus::ToDownload { refused: None, .. }]
        ));

        server.with(|s| {
            let files = &mut s.libraries.get_mut(&library).unwrap().files;
            files.unreadable.clear();
        });
        server.advance(DAY);
        b.download(&server).await.unwrap();
        assert!(b.store.holds(&file), "{case:?}");
    }
}

/// A device whose copy of a file is not what its reference names holds it as little as one with
/// none: where the server lost the file, it is reported once, and goes up once the copy is whole.
#[tokio::test]
async fn a_lost_file_whose_copy_here_is_damaged_is_reported_once() {
    let (server, [mut a, _b], file, data) = a_file_let_go().await;
    let mut wrong = data.clone();
    wrong[9] ^= 1;
    a.store.with(|s| s.held.insert(file, wrong));
    lose(&server, &a, &file);
    for day in 1..=4 {
        server.advance(DAY);
        let report = a.upload(&server).await.unwrap();
        assert_eq!(uploaded(&report), (0, usize::from(day == 2), None), "{day}");
        let status = if day == 1 { FileStatus::Idle } else { LOST };
        assert_eq!(a.status(&[file]).await, [status], "{day}");
    }
    assert!(!complete(&server, &a, &file));
    a.store.put(&data);
    server.advance(DAY);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &a, &file));
    assert_eq!(a.status(&[file]).await, [FileStatus::Idle]);
}

/// The run that would report a file, cut short at any request by a failure, a lost answer or the
/// end of the process, leaves the report to the next run, which makes it once: at a request of the
/// look, and at one of an upload that comes after the look found the file lost.
#[tokio::test]
async fn a_lost_file_is_reported_once_though_the_run_is_cut_short() {
    #[derive(Debug, Clone, Copy)]
    enum Cut {
        Fail,
        Lose,
        Hang(bool),
    }
    for cut in [Cut::Fail, Cut::Lose, Cut::Hang(false), Cut::Hang(true)] {
        let mut cuts = 0;
        for n in 1.. {
            let (server, [mut a, _b], file, _) = a_file_let_go().await;
            lose(&server, &a, &file);
            server.advance(DAY);
            a.upload(&server).await.unwrap();
            server.advance(DAY);
            let sent = a.write("Romola", "text", &bytes(83, 300)).await;
            a.sync(&server).await.unwrap();
            match cut {
                Cut::Fail => server.fail_at(n),
                Cut::Lose => server.lose_at(n),
                Cut::Hang(handled) => server.hang_at(n, handled),
            }
            let first = tokio::select! {
                result = a.upload(&server) => result.ok(),
                () = server.hung() => None,
            };
            server.behave();
            let again = a.upload(&server).await.unwrap();
            let done = first.is_some();
            let parked = first.map_or(0, |r| r.parked) + again.parked;
            assert_eq!(parked, 1, "{cut:?} at {n}");
            assert_eq!(a.status(&[file]).await, [LOST], "{cut:?} at {n}");
            // Past the hold of a run that hung on the other file.
            server.advance(3_600);
            assert_eq!(a.upload(&server).await.unwrap().parked, 0);
            assert!(complete(&server, &a, &sent), "{cut:?} at {n}");
            if done {
                break;
            }
            cuts += 1;
        }
        // The capabilities, the look's question and the upload.
        assert!(cuts >= 3, "{cut:?}: {cuts}");
    }
}

/// A file the look queued again, whose upload the server refused once, that then goes from the
/// store too.
async fn a_heal_refused_and_then_let_go() -> (Server, Dev, FileRef) {
    let (server, [a, mut b], file, data) = a_file_let_go().await;
    b.store.put(&data);
    lose(&server, &a, &file);
    server.advance(DAY);
    server.respond(|r| {
        r.target.ends_with("/whole").then(|| {
            let code = ErrorCode::BlobMismatch;
            fongo_sync_client::Response {
                status: code.status(),
                headers: vec![("content-type".into(), "application/json".into())],
                body: serde_json::to_vec(&ErrorBody::new(code)).unwrap(),
            }
        })
    });
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 1, None));
    server.behave();
    b.store.evict(&file);
    (server, b, file)
}

/// An upload set aside for another reason, whose file then goes from the store, is reported as
/// lost as any other: not the day it is first found nowhere, and once the day after.
#[tokio::test]
async fn a_file_lost_after_its_upload_was_refused_is_reported_a_day_later() {
    let (server, mut b, file) = a_heal_refused_and_then_let_go().await;
    let refused = FileStatus::ToUpload { refused: None };
    assert_eq!(b.status(&[file]).await, [refused]);
    let mut told = Vec::new();
    for _ in 0..5 {
        server.advance(DAY);
        let parked = b.upload(&server).await.unwrap().parked;
        told.push((parked, b.status(&[file]).await[0]));
    }
    assert_eq!(
        told,
        [
            (0, FileStatus::Idle),
            (1, LOST),
            (0, LOST),
            (0, LOST),
            (0, LOST)
        ]
    );
}

/// An upload only the look queued, whose file the state stops naming and the store then lets go
/// of, is forgotten: nothing names the file, so it is not lost.
#[tokio::test]
async fn an_upload_whose_file_nothing_names_any_more_is_not_reported_as_lost() {
    let (server, mut b, file) = a_heal_refused_and_then_let_go().await;
    sqlx::query("UPDATE books SET text = NULL")
        .execute(&mut b.conn)
        .await
        .unwrap();
    // Told to nobody, so that only the look finds it named no more.
    b.replica.collect(&mut b.conn).await.unwrap();
    for day in 1..=4 {
        server.advance(DAY);
        let report = b.upload(&server).await.unwrap();
        assert_eq!(uploaded(&report), (0, 0, None), "{day}");
        assert_eq!(b.status(&[file]).await, [FileStatus::Idle], "{day}");
    }
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_client_uploads")
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

/// While the look that would report a file waits for the server, another connection names the
/// file anew with its bytes, or stops naming it: the upload it queued stands and goes up, and a
/// file nothing names is not reported.
#[tokio::test]
async fn a_lost_file_named_anew_or_let_go_during_the_look_is_not_reported() {
    for renamed in [true, false] {
        let (server, [joined, _]) = blob_server().await;
        let path = support::scratch("lost-during-look").join("a.db");
        let mut a = Dev::at(path.to_str().unwrap(), joined.credentials).await;
        let replica = Replica::new(registry(Fetch::Automatic));
        let mut other = SqliteConnectOptions::new()
            .filename(&path)
            .connect()
            .await
            .unwrap();
        let data = bytes(82, 300);
        let file = a.write("Middlemarch", "text", &data).await;
        a.sync(&server).await.unwrap();
        a.upload(&server).await.unwrap();
        a.store.evict(&file);
        lose(&server, &a, &file);
        server.advance(DAY);
        assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 0, None));
        server.advance(DAY);
        let hold = server.hold_if(
            |r| r.method == Method::Post && r.target.ends_with("/blobs/query"),
            true,
        );
        let (store, credentials) = (a.store.clone(), a.credentials.clone());
        let (report, ()) = tokio::join!(a.upload(&server), async {
            hold.reached().await;
            let sql = if renamed {
                store.put(&data);
                "INSERT INTO books (title, text) SELECT 'Romola', text FROM books"
            } else {
                "UPDATE books SET text = NULL"
            };
            sqlx::query(sql).execute(&mut other).await.unwrap();
            sync(&mut other, &replica, &server, &credentials, || {
                server.time()
            })
            .await
            .unwrap();
            hold.release();
        });
        let report = report.unwrap();
        assert_eq!(report.parked, 0, "renamed {renamed}: {report:?}");
        let more = a.upload(&server).await.unwrap();
        assert_eq!(more.parked, 0, "renamed {renamed}: {more:?}");
        assert_eq!(a.status(&[file]).await, [FileStatus::Idle]);
        assert_eq!(complete(&server, &a, &file), renamed);
        // Not even a record of it stays.
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM fongo_client_uploads")
            .fetch_one(&mut a.conn)
            .await
            .unwrap();
        assert_eq!(rows, 0);
    }
}

/// A file reported and then asked for shows its download, and shows the report again only while
/// no download of it waits.
#[tokio::test]
async fn a_reported_file_asked_for_shows_its_download() {
    let (server, [mut a, _b], file, data) = a_file_let_go().await;
    lose(&server, &a, &file);
    for _ in 0..2 {
        server.advance(DAY);
        a.upload(&server).await.unwrap();
    }
    assert_eq!(a.status(&[file]).await, [LOST]);
    let absent = to_download(true, Some(FileRefusal::NotOnServer));
    assert_eq!(a.fetch(&server, file).await.unwrap(), absent);
    assert_eq!(a.status(&[file]).await, [absent]);
    server.advance(DAY);
    assert_eq!(uploaded(&a.upload(&server).await.unwrap()), (0, 0, None));
    assert_eq!(a.status(&[file]).await, [absent]);
    let library = a.credentials.library_id();
    server.complete_with(library, a.credentials.library(), &data);
    assert_eq!(a.fetch(&server, file).await.unwrap(), FileStatus::Idle);
    assert_eq!(a.store.get(&file), Some(data));
}

/// Puts `dev`'s client tables back to layout 6, as a build of that layout would have left them.
async fn as_layout_six(dev: &mut Dev) {
    support::as_layout_eight(&mut dev.conn).await;
    for sql in [
        "DROP TABLE fongo_client_named",
        "ALTER TABLE fongo_client_uploads DROP COLUMN heal",
        "DROP TABLE fongo_client_refused",
        "UPDATE fongo_client_meta SET layout = 6",
    ] {
        sqlx::query(sql).execute(&mut dev.conn).await.unwrap();
    }
}

/// Tables of layout 6, which kept no record of the contents the state refers to, are upgraded in
/// place by the next run, whose walk of the state's references records them: a file another device
/// named without its bytes, whose bytes this one comes to hold after the walk, is then uploaded.
#[tokio::test]
async fn tables_of_layout_six_are_upgraded_and_their_walk_names_what_the_state_refers_to() {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(65, 900);
    let file = FileRef::of(&data);
    a.book("Middlemarch", "text", file).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.download(&server).await.unwrap();
    as_layout_six(&mut b).await;
    b.download(&server).await.unwrap();
    assert_eq!(layout_of(&mut b).await, 9);
    assert_eq!(rows_of(&mut b, "fongo_client_named").await.len(), 1);
    b.store.put(&data);
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &b, &file));
}

/// What the look at the contents the state refers to asks the server follows the state alone:
/// whatever this device's store holds or lets go of from day to day, each day it asks about the
/// same contents in the same lists, and it opens the store for none of them while the server
/// holds them all.
#[tokio::test]
async fn the_look_asks_the_server_the_same_whatever_the_store_holds() {
    let (server, [mut a, mut b]) = blob_server().await;
    b.download(&server).await.unwrap();
    server.with(|s| s.caps.max_query_ids = Some(2));
    let mut files = Vec::new();
    let mut datas = Vec::new();
    for n in 0..3u8 {
        let data = bytes(160 + n, 300);
        files.push(a.write(&format!("Book {n}"), "text", &data).await);
        datas.push(data);
    }
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let bodies: Arc<StdMutex<Vec<Vec<u8>>>> = Arc::default();
    let seen = bodies.clone();
    server.respond(move |r| {
        if r.method == Method::Post && r.target.ends_with("/blobs/query") {
            seen.lock().unwrap().push(r.body.clone());
        }
        None
    });
    let mut days = Vec::new();
    for holds in [vec![], vec![0], vec![1, 2], vec![2], vec![0, 1, 2]] {
        for f in &files {
            b.store.evict(f);
        }
        for k in &holds {
            b.store.put(&datas[*k]);
        }
        let opened = b.store.with(|s| s.opened.len());
        b.upload(&server).await.unwrap();
        assert_eq!(b.store.with(|s| s.opened.len()), opened, "{holds:?}");
        days.push(std::mem::take(&mut *bodies.lock().unwrap()));
        server.advance(DAY + 1);
    }
    assert_eq!(days[0].len(), 2);
    assert!(days.iter().all(|d| *d == days[0]), "{days:?}");
}

/// What an upload asks the server follows the state alone, never what the store holds nor what
/// waits in the queue. Another device names contents without their bytes, each larger than the
/// server takes, and uploads one other. Whether this device does not hold them, holds them, or
/// holds them while its store cannot serve them, each day it asks about the same contents in the
/// same lists and sends nothing else, in the look's run and in a later one that day; and it sends
/// as many requests for six such contents as for one, however many wait set aside.
#[tokio::test]
async fn what_an_upload_asks_never_depends_on_files_held_and_unsendable() {
    type Day = Vec<String>;
    let mut seen: Vec<(usize, &str, Vec<Day>)> = Vec::new();
    for lacking in [1usize, 6] {
        for world in ["not held", "held, too large", "held, away"] {
            let (server, [mut a, mut b]) = blob_server().await;
            b.download(&server).await.unwrap();
            let mut named = Vec::new();
            for n in 0..lacking {
                let data = bytes(90 + n as u8, 5000);
                let file = FileRef::of(&data);
                a.book(&format!("Romola {n}"), "text", file).await;
                named.push((file, data));
            }
            let other = a.write("Middlemarch", "text", &bytes(89, 300)).await;
            a.sync(&server).await.unwrap();
            a.upload(&server).await.unwrap();
            b.sync(&server).await.unwrap();
            for (file, data) in &named {
                if world != "not held" {
                    b.store.put(data);
                }
                if world == "held, away" {
                    b.store.set_away(file, true);
                }
            }
            server.with(|s| s.caps.max_blob_bytes = Some(1000));
            let bodies: Arc<StdMutex<Vec<Vec<u8>>>> = Arc::default();
            let into = bodies.clone();
            server.respond(move |r| {
                if r.method == Method::Post && r.target.ends_with("/blobs/query") {
                    into.lock().unwrap().push(r.body.clone());
                }
                None
            });
            let other_id = id_of(&b, &other);
            let named_ids: Vec<BlobId> = named.iter().map(|(f, _)| id_of(&b, f)).collect();
            let name = |id: &BlobId| {
                if *id == other_id {
                    return "other".to_string();
                }
                let n = named_ids.iter().position(|i| i == id).unwrap();
                format!("named {n}")
            };
            let mut days = Vec::new();
            for _ in 0..4 {
                let mut day = Vec::new();
                for _ in 0..2 {
                    let before = server.with(|s| s.requests.len());
                    assert_eq!(b.upload(&server).await.unwrap().done, 0);
                    let sent: Vec<String> = server.with(|s| {
                        s.requests[before..]
                            .iter()
                            .map(|(m, t)| format!("{m:?} {}", t.rsplit('/').next().unwrap()))
                            .collect()
                    });
                    day.push(format!("sent: {}", sent.join(", ")));
                    for body in std::mem::take(&mut *bodies.lock().unwrap()) {
                        let ids: BlobIds = serde_json::from_slice(&body).unwrap();
                        let names: Vec<String> = ids.ids.iter().map(&name).collect();
                        day.push(format!("asked: {}", names.join(" ")));
                    }
                    server.advance(3_600);
                }
                days.push(day);
                server.advance(DAY);
            }
            // Held and unsendable, each waits in the queue all along: set aside as too large, or
            // due while the store cannot serve it.
            let rows = b.queue("fongo_client_uploads").await;
            let held = if world == "not held" { 0 } else { lacking };
            assert_eq!(rows.len(), held, "{world}: {rows:?}");
            let too_large = world == "held, too large";
            assert!(
                rows.iter().all(|r| r.refusal.is_some() == too_large),
                "{world}: {rows:?}"
            );
            seen.push((lacking, world, days));
        }
    }
    for (lacking, world, days) in &seen {
        let (_, _, first) = seen.iter().find(|(n, ..)| n == lacking).unwrap();
        assert_eq!(days, first, "{lacking} named, {world}");
    }
    // As many requests in each run for six contents set aside as for one.
    let count = |days: &[Day]| -> Vec<usize> {
        days.iter()
            .flatten()
            .filter_map(|line| line.strip_prefix("sent: "))
            .map(|line| line.split(", ").count())
            .collect()
    };
    assert_eq!(count(&seen[0].2), count(&seen[3].2));
}

/// One upload run of `dev`, with what it asked the server about, from the query bodies `bodies`
/// collects, and which of `known` it sent anything for.
async fn upload_noting(
    server: &Server,
    dev: &mut Dev,
    bodies: &Arc<StdMutex<Vec<Vec<u8>>>>,
    known: &[BlobId],
) -> (TransferReport, HashSet<BlobId>, HashSet<BlobId>) {
    let before = server.with(|s| s.requests.len());
    let report = dev.upload(server).await.unwrap();
    let targets: Vec<String> =
        server.with(|s| s.requests[before..].iter().map(|r| r.1.clone()).collect());
    let mut asked = HashSet::new();
    for body in std::mem::take(&mut *bodies.lock().unwrap()) {
        let ids: BlobIds = serde_json::from_slice(&body).unwrap();
        asked.extend(ids.ids);
    }
    let sent = known
        .iter()
        .filter(|id| targets.iter().any(|t| t.contains(&id.to_hex())))
        .copied()
        .collect();
    (report, asked, sent)
}

/// Collects the body of every query the server is asked from now.
fn note_queries(server: &Server) -> Arc<StdMutex<Vec<Vec<u8>>>> {
    let bodies: Arc<StdMutex<Vec<Vec<u8>>>> = Arc::default();
    let into = bodies.clone();
    server.respond(move |r| {
        if r.method == Method::Post && r.target.ends_with("/blobs/query") {
            into.lock().unwrap().push(r.body.clone());
        }
        None
    });
    bodies
}

/// A walk of the state's references leaves uploads to the look, so a device holding more contents
/// another device named than the look's lists take in one run sends a file only once a run's look
/// asked about it: with the server taking lists of ten, each run asks about forty, none asked
/// before, and uploads them, and all 120 go up in three runs, with one more for a file written
/// meanwhile. That file, queued as this device sealed it, goes up in its own run, though the look
/// has not reached it.
#[tokio::test]
async fn a_walk_sends_nothing_the_look_did_not_ask_about_and_drains_in_turn() {
    let (server, [mut a, mut b]) = blob_server().await;
    server.with(|s| s.caps.max_query_ids = Some(10));
    let mut named = Vec::new();
    for n in 0..120u8 {
        let data = bytes(n, 300);
        let file = FileRef::of(&data);
        a.book(&format!("Middlemarch {n}"), "text", file).await;
        b.store.put(&data);
        named.push(file);
    }
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    let unwalked: bool = sqlx::query_scalar("SELECT fetch_digest IS NULL FROM fongo_client_state")
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
    assert!(unwalked, "the first run walks the state's references");
    let mut known: Vec<BlobId> = named.iter().map(|f| id_of(&b, f)).collect();
    let bodies = note_queries(&server);
    let mut asked_before = HashSet::new();
    let mut written = None;
    for run in 0..4 {
        let (report, asked, sent) = upload_noting(&server, &mut b, &bodies, &known).await;
        let own = written.map(|f| id_of(&b, &f));
        assert!(
            sent.iter().all(|id| asked.contains(id) || Some(*id) == own),
            "run {run} sent for a content it did not ask about"
        );
        assert!(asked.is_disjoint(&asked_before), "run {run} asked again");
        // The file written meanwhile is asked about in the third run, among the forty left, so
        // that the last of them waits for the fourth.
        let up = named.iter().filter(|f| complete(&server, &b, f)).count();
        assert_eq!(up, [40, 80, 119, 120][run], "after run {run}: {report:?}");
        if run == 1 {
            let own = written.unwrap();
            assert!(!asked.contains(&id_of(&b, &own)), "the look reached it");
            assert!(complete(&server, &b, &own), "written during the backlog");
        }
        asked_before.extend(asked);
        if run == 0 {
            // A content the next run's lists do not reach, as forty others named before it sort
            // ahead of it, and that sorts ahead of the last of the forty after them.
            let mut left: Vec<ContentHash> = named
                .iter()
                .filter(|f| !complete(&server, &b, f))
                .map(|f| f.hash)
                .collect();
            left.sort();
            let file = (130..=255u8)
                .map(|n| bytes(n, 400))
                .find(|data| (left[39]..left[79]).contains(&FileRef::of(data).hash))
                .unwrap();
            written = Some(b.write("Romola", "text", &file).await);
            b.sync(&server).await.unwrap();
            known.push(id_of(&b, &written.unwrap()));
        }
    }
    assert!(named.iter().all(|f| complete(&server, &b, f)));
}

/// An upload only the look queued waits, while its content is due to be asked about again, for
/// the run whose look asks about it: a day after the server refused 120 such files as too large,
/// each run takes up only the forty whose contents its look asked about, those asked about
/// longest ago, and all go up in three runs. One whose store could not serve it in its run is
/// tried again in the next, without asking, as its content was asked about that day.
#[tokio::test]
async fn an_upload_only_the_look_queued_waits_for_the_run_that_asks_about_it() {
    let (server, [mut a, mut b]) = blob_server().await;
    server.with(|s| s.caps.max_query_ids = Some(10));
    let mut named = Vec::new();
    for n in 0..120u8 {
        let data = bytes(n, 300);
        let file = FileRef::of(&data);
        a.book(&format!("Middlemarch {n}"), "text", file).await;
        b.store.put(&data);
        named.push(file);
    }
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    server.with(|s| s.caps.max_blob_bytes = Some(10));
    for _ in 0..3 {
        assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 40, None));
    }
    assert_eq!(b.queue("fongo_client_uploads").await.len(), 120);
    server.with(|s| s.caps.max_blob_bytes = None);
    server.advance(DAY + 1);
    let known: Vec<BlobId> = named.iter().map(|f| id_of(&b, f)).collect();
    // The first run's lists take the forty that sort first, as all were asked about at once.
    let mut first: Vec<FileRef> = named.clone();
    first.sort_by_key(|f| f.hash);
    let away = first[7];
    b.store.set_away(&away, true);
    let bodies = note_queries(&server);
    for run in 0..3 {
        let (report, asked, sent) = upload_noting(&server, &mut b, &bodies, &known).await;
        assert!(
            sent.iter()
                .all(|id| asked.contains(id) || (run == 1 && *id == id_of(&b, &away))),
            "run {run} sent for a content it did not ask about: {report:?}"
        );
        assert_eq!(asked.len(), 40, "run {run}");
        if run == 0 {
            assert!(asked.contains(&id_of(&b, &away)));
            assert_eq!((report.done, report.away), (39, 1), "{report:?}");
            b.store.set_away(&away, false);
        }
        if run == 1 {
            assert!(!asked.contains(&id_of(&b, &away)));
            assert_eq!(report.done, 41, "{report:?}");
        }
    }
    assert!(named.iter().all(|f| complete(&server, &b, f)));
    assert!(b.queue("fongo_client_uploads").await.is_empty());
}

/// Contents come due in the order they were named or asked about, so a stream of contents named
/// anew holds back none asked about before. With the server taking lists of two, eight contents
/// another device names before each run, every six hours, fill each run's lists; still a content
/// whose bytes arrived after its look goes up in the first run a day after that look, or in the
/// next where the contents named just before that run sort ahead of it, and one whose store could
/// not serve it for more than a day goes up in the first run after the store serves it again.
#[tokio::test]
async fn a_stream_of_contents_named_anew_holds_back_none_asked_about_before() {
    for away in [false, true] {
        let (server, [mut a, mut b]) = blob_server().await;
        b.download(&server).await.unwrap();
        server.with(|s| s.caps.max_query_ids = Some(2));
        let data = bytes(200, 300);
        let target = FileRef::of(&data);
        a.book("Middlemarch", "text", target).await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        if away {
            b.store.put(&data);
            b.store.set_away(&target, true);
        }
        let looked = server.time();
        b.upload(&server).await.unwrap();
        if !away {
            b.store.put(&data);
        }
        let mut named = 0usize;
        let mut up_after = None;
        for _ in 0..12 {
            server.advance(DAY / 4);
            if away && server.time() >= looked + DAY + DAY / 4 {
                b.store.set_away(&target, false);
            }
            for _ in 0..8 {
                let file = FileRef::of(&bytes((named % 200) as u8, 1000 + named));
                a.book(&format!("Romola {named}"), "text", file).await;
                named += 1;
            }
            a.sync(&server).await.unwrap();
            b.sync(&server).await.unwrap();
            b.upload(&server).await.unwrap();
            if up_after.is_none() && complete(&server, &b, &target) {
                up_after = Some(server.time() - looked);
            }
        }
        let up_after = up_after.unwrap_or_else(|| panic!("away {away}: never went up"));
        if away {
            assert_eq!(up_after, DAY + DAY / 4, "away");
        } else {
            assert!(
                (DAY..=DAY + DAY / 4).contains(&up_after),
                "up {up_after} s after its look"
            );
        }
    }
}

/// Contents the server lacks that the store cannot serve now are queued, as the upload asks the
/// store again, so however many there are they keep no other content from being looked at: a
/// content held behind them goes up in the next run, and they go up once the store serves them.
#[tokio::test]
async fn contents_the_store_cannot_serve_now_keep_no_other_from_the_look() {
    let (server, [mut a, mut b]) = blob_server().await;
    b.download(&server).await.unwrap();
    server.with(|s| s.caps.max_query_ids = Some(2));
    let mut away = Vec::new();
    for n in 0..8u8 {
        let data = bytes(100 + n, 300);
        let file = FileRef::of(&data);
        a.book(&format!("Away {n}"), "text", file).await;
        b.store.put(&data);
        b.store.set_away(&file, true);
        away.push(file);
    }
    let data = bytes(120, 300);
    let target = FileRef::of(&data);
    a.book("Target", "text", target).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    for _ in 0..2 {
        b.upload(&server).await.unwrap();
    }
    assert_eq!(b.queue("fongo_client_uploads").await.len(), 8);
    b.store.put(&data);
    server.advance(DAY + 1);
    // The lists take eight of the nine contents, the target among them; the one left out waits for
    // the next run's look rather than being tried without asking.
    let report = b.upload(&server).await.unwrap();
    assert_eq!((report.done, report.away), (1, 7), "{report:?}");
    assert!(complete(&server, &b, &target));
    for f in &away {
        b.store.set_away(f, false);
    }
    let report = b.upload(&server).await.unwrap();
    assert_eq!(report.done, 8, "{report:?}");
    assert!(b.queue("fongo_client_uploads").await.is_empty());
}

/// Tables of layout 6 queued every file already, so their upgrade walks the state's references
/// into the contents it refers to alone: it opens no file and queues none, a row set aside keeps
/// its wait, and a file written after it goes up in the next run.
#[tokio::test]
async fn an_upgrade_from_layout_six_walks_only_into_the_contents_and_queues_nothing() {
    let (server, [mut a, mut b]) = blob_server().await;
    let mut files = Vec::new();
    for i in 0..30u8 {
        files.push(
            a.write(&format!("Book {i}"), "cover", &bytes(130 + i, 300))
                .await,
        );
    }
    let data = bytes(198, 300);
    let refused = FileRef::of(&data);
    a.book("Refused", "text", refused).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.download(&server).await.unwrap();
    assert!(files.iter().all(|f| b.store.holds(f)));
    b.store.put(&data);
    server.with(|s| s.caps.max_blob_bytes = Some(10));
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 1, None));
    server.with(|s| s.caps.max_blob_bytes = None);
    let parked = b.queue("fongo_client_uploads").await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].file, refused);

    as_layout_six(&mut b).await;
    let opened = b.store.with(|s| s.opened.len());
    let report = b.upload_up_to(&server, 5).await.unwrap();
    assert_eq!(layout_of(&mut b).await, 9);
    assert_eq!(uploaded(&report), (0, 0, None));
    assert_eq!(b.store.with(|s| s.opened.len()), opened);
    assert_eq!(b.queue("fongo_client_uploads").await, parked);
    assert_eq!(rows_of(&mut b, "fongo_client_named").await.len(), 31);
    let walk: i64 = sqlx::query_scalar("SELECT rescan FROM fongo_client_state")
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
    assert_eq!(walk, 0);
    let own = b.write("Own", "text", &bytes(200, 300)).await;
    b.sync(&server).await.unwrap();
    assert_eq!(
        uploaded(&b.upload_up_to(&server, 5).await.unwrap()),
        (1, 0, None)
    );
    assert!(complete(&server, &b, &own));
    assert_eq!(b.queue("fongo_client_uploads").await, parked);
}

/// A content the state stops referring to while the look asks the server about it is not queued:
/// the look queues only what the state still refers to as it writes.
#[tokio::test]
async fn a_content_dropped_while_the_look_asks_about_it_is_not_queued() {
    let (server, [mut a, joined]) = blob_server().await;
    let path = support::scratch("dropped-mid-look").join("b.db");
    let path = path.to_str().unwrap().to_string();
    let mut b = Dev::at(&path, joined.credentials).await;
    let mut other = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    b.download(&server).await.unwrap();
    let data = bytes(140, 900);
    let file = FileRef::of(&data);
    a.book("Middlemarch", "text", file).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.put(&data);
    let hold = server.hold_if(
        |r| r.method == Method::Post && r.target.ends_with("/blobs/query"),
        true,
    );
    let replica = Replica::new(registry(Fetch::Automatic));
    let (report, ()) = tokio::join!(b.upload(&server), async {
        hold.reached().await;
        sqlx::query("UPDATE books SET text = NULL")
            .execute(&mut other)
            .await
            .unwrap();
        replica.collect(&mut other).await.unwrap();
        hold.release();
    });
    let report = report.unwrap();
    assert_eq!(uploaded(&report), (0, 0, None));
    assert!(!complete(&server, &b, &file));
    assert!(b.queue("fongo_client_uploads").await.is_empty());
}

/// The server loses a complete blob after answering. Another connection seals a new
/// reference before the reply arrives, either adding the upload or renewing it.
#[tokio::test]
async fn a_late_complete_reply_preserves_new_uploads() {
    for (queued, replaced) in [(true, false), (false, false), (true, true)] {
        let (server, [mut a, joined]) = blob_server().await;
        let path = support::scratch("complete-mid-look").join("b.db");
        let mut b = Dev::at(path.to_str().unwrap(), joined.credentials).await;
        let data = bytes(172, 900);
        let file = b.store.put(&data);
        if queued {
            b.book("Middlemarch", "text", file).await;
        } else {
            a.book("Middlemarch", "text", file).await;
            a.sync(&server).await.unwrap();
        }
        b.sync(&server).await.unwrap();
        assert_eq!(
            b.queue("fongo_client_uploads").await.len(),
            usize::from(queued)
        );
        let library = b.credentials.library_id();
        let id = id_of(&b, &file);
        server.complete_with(library, b.credentials.library(), &data);
        let mut other = Dev {
            conn: SqliteConnectOptions::new()
                .filename(path)
                .connect()
                .await
                .unwrap(),
            replica: Replica::new(registry(Fetch::Automatic)),
            credentials: b.credentials.clone(),
            store: b.store.clone(),
        };
        let hold = server.hold_if(
            |r| r.method == Method::Post && r.target.ends_with("/blobs/query"),
            true,
        );
        let mut first = Box::pin(b.upload(&server));
        tokio::select! {
            () = hold.reached() => {}
            result = &mut first => panic!("upload did not pause: {result:?}"),
        }
        if replaced {
            assert_eq!(other.upload_up_to(&server, 0).await.unwrap().done, 1);
        }
        server.with(|s| {
            let files = &mut s.libraries.get_mut(&library).unwrap().files;
            assert!(files.complete.remove(&id));
            files.uploads.remove(&id);
        });
        other.book("Romola", "text", file).await;
        other.sync(&server).await.unwrap();
        assert_eq!(other.queue("fongo_client_uploads").await.len(), 1);
        hold.release();
        let report = first.await.unwrap();
        assert_eq!((report.done, report.waiting), (0, 1), "queued={queued}");
        assert_eq!(b.upload(&server).await.unwrap().done, 1);
        assert!(complete(&server, &b, &file));
    }
}

/// An upload this device queues as it seals, on another connection while the look asks the server
/// about the same content, keeps its kind: the look, finding it queued as it writes, leaves it as
/// it is, so that it is kept while the store lacks the file and goes up once the store holds it,
/// rather than forgotten as an upload only the look queued would be.
#[tokio::test]
async fn an_upload_sealed_while_the_look_asks_about_its_content_is_kept_as_sealed() {
    let (server, [mut a, joined]) = blob_server().await;
    let credentials = joined.credentials.clone();
    let path = support::scratch("sealed-mid-look").join("b.db");
    let path = path.to_str().unwrap().to_string();
    let mut b = Dev::at(&path, joined.credentials).await;
    let mut other = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    b.download(&server).await.unwrap();
    let data = bytes(145, 900);
    let file = FileRef::of(&data);
    a.book("Middlemarch", "text", file).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    // The store cannot answer for the file as the look opens it, and lacks it after.
    b.store.set_away(&file, true);
    let hold = server.hold_if(
        |r| r.method == Method::Post && r.target.ends_with("/blobs/query"),
        false,
    );
    let replica = Replica::new(registry(Fetch::Automatic));
    let (report, ()) = tokio::join!(b.upload(&server), async {
        hold.reached().await;
        sqlx::query("INSERT INTO books (title, text) VALUES ('Romola', ?)")
            .bind(file.encode())
            .execute(&mut other)
            .await
            .unwrap();
        sync(&mut other, &replica, &server, &credentials, || {
            server.time()
        })
        .await
        .unwrap();
        hold.release();
    });
    let report = report.unwrap();
    assert_eq!((report.done, report.away), (0, 1), "{report:?}");
    let heal = async |b: &mut Dev| -> Vec<bool> {
        sqlx::query_scalar("SELECT heal FROM fongo_client_uploads")
            .fetch_all(&mut b.conn)
            .await
            .unwrap()
    };
    assert_eq!(heal(&mut b).await, [false]);
    b.store.set_away(&file, false);
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 1, None));
    assert_eq!(heal(&mut b).await, [false]);
    assert_eq!(
        b.status(&[file]).await,
        [FileStatus::ToUpload {
            refused: Some(FileRefusal::NotHeld)
        }]
    );
    b.store.put(&data);
    server.advance(3_600);
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &b, &file));
}

/// An upload only the look queued is forgotten once the store no longer holds its file, and is
/// queued again by the look a day later where the store holds it then; and it is forgotten once
/// the state no longer refers to its content. One this device queued as it sealed is kept.
#[tokio::test]
async fn an_upload_only_the_look_queued_is_forgotten_once_the_store_or_the_state_lets_go() {
    let (server, [mut a, mut b]) = blob_server().await;
    b.download(&server).await.unwrap();
    let data = bytes(150, 900);
    let file = FileRef::of(&data);
    a.book("Middlemarch", "text", file).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.put(&data);
    let store = b.store.clone();
    store.with(|s| {
        s.opened.clear();
        s.stop_at_open = Some(2);
    });
    let gate = store.gate(Step::Open);
    let (report, ()) = tokio::join!(b.upload(&server), async {
        gate.reached().await;
        store.evict(&file);
        gate.release();
    });
    assert_eq!(uploaded(&report.unwrap()), (0, 0, None));
    assert!(b.queue("fongo_client_uploads").await.is_empty());
    b.store.put(&data);
    b.upload(&server).await.unwrap();
    assert!(!complete(&server, &b, &file));
    server.advance(DAY + 1);
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (1, 0, None));
    assert!(complete(&server, &b, &file));

    // Queued by the look and set aside, then named no more.
    let data = bytes(151, 900);
    let other = FileRef::of(&data);
    a.book("Romola", "text", other).await;
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.store.put(&data);
    server.with(|s| s.caps.max_blob_bytes = Some(10));
    assert_eq!(uploaded(&b.upload(&server).await.unwrap()), (0, 1, None));
    assert_eq!(b.queue("fongo_client_uploads").await.len(), 1);
    sqlx::query("UPDATE books SET text = NULL WHERE title = 'Romola'")
        .execute(&mut a.conn)
        .await
        .unwrap();
    a.sync(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    assert!(b.queue("fongo_client_uploads").await.is_empty());

    // Queued as this device sealed it: kept while the store lacks it, named or not.
    server.with(|s| s.caps.max_blob_bytes = None);
    let own = FileRef::of(&bytes(152, 900));
    b.book("Daniel Deronda", "text", own).await;
    b.sync(&server).await.unwrap();
    sqlx::query("UPDATE books SET text = NULL WHERE title = 'Daniel Deronda'")
        .execute(&mut b.conn)
        .await
        .unwrap();
    b.sync(&server).await.unwrap();
    for _ in 0..3 {
        b.upload(&server).await.unwrap();
        server.advance(DAY + 1);
    }
    let rows = b.queue("fongo_client_uploads").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].file, own);
}

/// A content named while the clock ran ahead, so kept as due only once the clock reaches that
/// time, is asked about and sent in the next run once the clock is set right.
#[tokio::test]
async fn a_content_named_while_the_clock_ran_ahead_is_asked_about_once_it_is_set_right() {
    let (server, [mut a, _b]) = blob_server().await;
    a.sync(&server).await.unwrap();
    let file = a.store.put(&bytes(157, 900));
    a.book("Middlemarch", "text", file).await;
    let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
    let ahead = server.time() + 10 * DAY;
    let library = a.credentials.library_id();
    note_files(&mut a.conn, library, &collected.files, ahead)
        .await
        .unwrap();
    let checked = "SELECT checked_at FROM fongo_client_named";
    let kept: i64 = sqlx::query_scalar(checked)
        .fetch_one(&mut a.conn)
        .await
        .unwrap();
    assert_eq!(kept, (ahead - DAY) as i64);
    let before = queries(&server);
    let report = a.upload(&server).await.unwrap();
    assert_eq!(queries(&server) - before, 1, "asked about in the next run");
    assert_eq!(report.done, 1, "sent in that run");
    let asked: i64 = sqlx::query_scalar(checked)
        .fetch_one(&mut a.conn)
        .await
        .unwrap();
    assert_eq!(asked, server.time() as i64);
}

/// An upload the look queued while the clock ran ahead, and the store could not serve, waits once
/// the clock is set right for the run whose look asks about its content again, as one due does,
/// rather than going without asking as one asked about within the day: the lists of the first
/// run after take four contents that came due before it, and the next run asks about it alone.
#[tokio::test]
async fn an_upload_the_look_queued_while_the_clock_ran_ahead_waits_for_the_look() {
    let (server, [mut a, _b]) = blob_server().await;
    server.with(|s| s.caps.max_query_ids = Some(1));
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    let file = a.write("Middlemarch", "text", &bytes(158, 900)).await;
    let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
    note_files(&mut a.conn, library, &collected.files, server.time())
        .await
        .unwrap();
    a.store.set_away(&file, true);
    let ahead = server.time() + 200;
    let report = upload(
        &mut a.conn,
        &a.replica,
        &server,
        &a.credentials,
        &a.store,
        || ahead,
        100,
    )
    .await
    .unwrap();
    assert_eq!((report.done, report.away), (0, 1), "{report:?}");
    a.store.set_away(&file, false);
    for n in 0..4u8 {
        a.book(
            &format!("Romola {n}"),
            "text",
            FileRef::of(&bytes(160 + n, 300)),
        )
        .await;
    }
    let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
    note_files(&mut a.conn, library, &collected.files, server.time())
        .await
        .unwrap();
    server.advance(1);
    let before = queries(&server);
    let report = a.upload(&server).await.unwrap();
    assert_eq!(queries(&server) - before, 4, "the four that came due first");
    assert_eq!(report.done, 0, "{report:?}");
    assert!(!complete(&server, &a, &file), "sent without asking");
    let report = a.upload(&server).await.unwrap();
    assert_eq!(queries(&server) - before, 5, "asked about alone");
    assert_eq!(report.done, 1, "{report:?}");
    assert!(complete(&server, &a, &file));
}

/// A content kept ten years ahead, as named while the clock ran so far ahead, goes up within a few
/// runs of a look that is always behind: once its lists leave it out, it is kept as come due a day
/// before the clock, before every content that comes due later, rather than after them all for
/// good. Lists of one id, so four contents a run, runs every six hours, and 25 contents named:
/// more than the look asks about in a day.
#[tokio::test]
async fn a_content_kept_far_ahead_goes_up_while_the_look_is_behind() {
    let (server, [mut a, _b]) = blob_server().await;
    server.with(|s| s.caps.max_query_ids = Some(1));
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();
    for n in 0..25u8 {
        a.write(&format!("Romola {n}"), "text", &bytes(n, 300))
            .await;
    }
    let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
    note_files(&mut a.conn, library, &collected.files, server.time())
        .await
        .unwrap();
    let file = a.write("Middlemarch", "text", &bytes(170, 900)).await;
    let collected = a.replica.collect_reported(&mut a.conn).await.unwrap();
    note_files(
        &mut a.conn,
        library,
        &collected.files,
        server.time() + 3650 * DAY,
    )
    .await
    .unwrap();
    let mut runs = 0;
    while !complete(&server, &a, &file) {
        runs += 1;
        assert!(runs <= 10, "not up after {} runs", runs - 1);
        a.upload(&server).await.unwrap();
        server.advance(6 * 3600);
    }
}

/// An upload pauses in the store after claiming a row. A second run takes
/// over after expiry, then the first finishes while the second is still open.
async fn upload_cleanup_after_takeover(missing: bool) {
    let (server, [mut a, joined]) = blob_server().await;
    let path = support::scratch("upload-takeover").join("b.db");
    let mut b = Dev::at(path.to_str().unwrap(), joined.credentials).await;
    let data = bytes(172, 900);
    let file = b.store.put(&data);
    if missing {
        // Only the server check queued this file, so losing the local
        // copy would normally remove its upload.
        a.book("Middlemarch", "text", file).await;
        a.sync(&server).await.unwrap();
    } else {
        b.book("Middlemarch", "text", file).await;
    }
    b.sync(&server).await.unwrap();
    b.upload_up_to(&server, 0).await.unwrap();
    assert_eq!(b.queue("fongo_client_uploads").await.len(), 1);
    let mut other = Dev {
        conn: SqliteConnectOptions::new()
            .filename(path)
            .connect()
            .await
            .unwrap(),
        replica: Replica::new(registry(Fetch::Automatic)),
        credentials: b.credentials.clone(),
        store: b.store.clone(),
    };
    let store = b.store.clone();
    let stop = || {
        store.with(|s| s.stop_at_open = Some(s.opened.len() + 1));
        store.gate(Step::Open)
    };
    let original = stop();
    let mut first = Box::pin(b.upload(&server));
    tokio::select! {
        () = original.reached() => {}
        result = &mut first => panic!("first upload did not pause: {result:?}"),
    }
    server.advance(601);
    let replacement = stop();
    let mut second = Box::pin(other.upload(&server));
    tokio::select! {
        () = replacement.reached() => {}
        result = &mut second => panic!("replacement did not pause: {result:?}"),
    }
    if missing {
        store.evict(&file);
    }
    original.release();
    first.await.unwrap();
    assert_eq!(complete(&server, &b, &file), !missing);
    let rows = b.queue("fongo_client_uploads").await;
    assert_eq!(rows.len(), 1, "the old upload deleted its replacement");
    assert!(rows[0].held);
    store.put(&data);
    replacement.release();
    assert_eq!(second.await.unwrap().done, 1);
    assert!(complete(&server, &b, &file));
    assert!(b.queue("fongo_client_uploads").await.is_empty());
}

#[tokio::test]
async fn late_upload_success_keeps_the_replacement_lease() {
    upload_cleanup_after_takeover(false).await;
}

#[tokio::test]
async fn late_upload_store_miss_keeps_the_replacement_lease() {
    upload_cleanup_after_takeover(true).await;
}

/// An upload another run holds is left in the queue when the look finds the server holds its
/// content complete, as uploaded by another device; it goes once that run's hold runs out.
#[tokio::test]
async fn an_upload_another_run_holds_stays_when_the_look_finds_its_content_up() {
    let (server, [mut a, mut b]) = blob_server().await;
    let data = bytes(171, 900);
    let file = a.write("Middlemarch", "text", &data).await;
    a.sync(&server).await.unwrap();
    sqlx::query("UPDATE fongo_client_uploads SET lease_owner = ?, lease_until = ?")
        .bind(&[9u8; 16][..])
        .bind((server.time() + 600) as i64)
        .execute(&mut a.conn)
        .await
        .unwrap();
    b.write("Middlemarch again", "text", &data).await;
    b.sync(&server).await.unwrap();
    b.upload(&server).await.unwrap();
    assert!(complete(&server, &a, &file));
    let before = queries(&server);
    let report = a.upload(&server).await.unwrap();
    assert_eq!(queries(&server) - before, 1, "the look asked about it");
    assert_eq!(report.done, 0, "{report:?}");
    let rows = a.queue("fongo_client_uploads").await;
    assert_eq!(rows.len(), 1, "dropped while another run holds it");
    assert!(rows[0].held);
    server.advance(600);
    a.upload(&server).await.unwrap();
    assert!(a.queue("fongo_client_uploads").await.is_empty());
}

/// A content the look asked about while the store lacked it, which the store then comes to hold,
/// waits for the look's next question about it, a day after the last, whether or not a walk of
/// the state's references runs between, as after a change of fetch modes: when the look asks
/// follows the state alone, never what the store holds. Then it goes up.
#[tokio::test]
async fn a_content_the_store_holds_after_the_look_asked_waits_for_its_next_question() {
    for walk in [false, true] {
        let (server, [mut a, mut b]) = blob_server().await;
        b.download(&server).await.unwrap();
        let data = bytes(172, 900);
        let file = FileRef::of(&data);
        a.book("Middlemarch", "text", file).await;
        a.sync(&server).await.unwrap();
        b.sync(&server).await.unwrap();
        let before = queries(&server);
        b.upload(&server).await.unwrap();
        assert_eq!(
            queries(&server) - before,
            1,
            "asked while the store lacked it"
        );
        b.store.put(&data);
        if walk {
            sqlx::query("UPDATE fongo_client_state SET rescan = 1")
                .execute(&mut b.conn)
                .await
                .unwrap();
        }
        for _ in 0..3 {
            server.advance(60);
            b.upload(&server).await.unwrap();
            assert!(!complete(&server, &b, &file), "walk {walk}");
        }
        assert_eq!(queries(&server) - before, 1, "walk {walk}");
        server.advance(DAY);
        b.upload(&server).await.unwrap();
        assert!(complete(&server, &b, &file), "walk {walk}");
    }
}

/// A content named anew while the look asks the server about it, as the state stopped referring
/// to it and then referred to it again, is left due for the next run, which asks about it again,
/// rather than taken as looked at for a day: named by a field fetched on demand, and by one
/// fetched automatically, which reports it both as named anew and as to fetch.
#[tokio::test]
async fn a_content_named_anew_while_the_look_asks_about_it_is_asked_about_in_the_next_run() {
    for field in ["text", "cover"] {
        named_anew_while_the_look_asks(field).await;
    }
}

async fn named_anew_while_the_look_asks(field: &str) {
    let (server, [mut a, joined]) = blob_server().await;
    let path = support::scratch("named-anew-mid-look").join("b.db");
    let path = path.to_str().unwrap().to_string();
    let mut b = Dev::at(&path, joined.credentials).await;
    let mut other = SqliteConnectOptions::new()
        .filename(&path)
        .connect()
        .await
        .unwrap();
    b.download(&server).await.unwrap();
    let file = a.write("Middlemarch", field, &bytes(141, 900)).await;
    a.sync(&server).await.unwrap();
    a.upload(&server).await.unwrap();
    b.sync(&server).await.unwrap();
    b.upload(&server).await.unwrap();
    let checked = "SELECT checked_at FROM fongo_client_named";
    let looked: i64 = sqlx::query_scalar(checked)
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
    assert!(looked > 0);
    server.advance(DAY + 1);
    let hold = server.hold_if(
        |r| r.method == Method::Post && r.target.ends_with("/blobs/query"),
        true,
    );
    let replica = Replica::new(registry(Fetch::Automatic));
    let library = b.credentials.library_id();
    let now = server.time();
    let (report, ()) = tokio::join!(b.upload(&server), async {
        hold.reached().await;
        for value in [None, Some(file.encode())] {
            sqlx::query(AssertSqlSafe(format!("UPDATE books SET {field} = ?")))
                .bind(value)
                .execute(&mut other)
                .await
                .unwrap();
            let collected = replica.collect_reported(&mut other).await.unwrap();
            note_files(&mut other, library, &collected.files, now)
                .await
                .unwrap();
        }
        hold.release();
    });
    report.unwrap();
    let left: i64 = sqlx::query_scalar(checked)
        .fetch_one(&mut b.conn)
        .await
        .unwrap();
    assert_eq!(
        left,
        (now - DAY) as i64,
        "{field}: due from when it was named anew"
    );
    let before = queries(&server);
    b.upload(&server).await.unwrap();
    assert_eq!(queries(&server) - before, 1, "{field}");
}

/// A second connection to the database at `path`, over the same store as `store`.
async fn beside(path: &str, credentials: &Credentials, store: &MemStore) -> Dev {
    Dev {
        conn: SqliteConnectOptions::new()
            .filename(path)
            .foreign_keys(true)
            .connect()
            .await
            .unwrap(),
        replica: Replica::new(registry(Fetch::Automatic)),
        credentials: credentials.clone(),
        store: store.clone(),
    }
}

/// The application rebuilds the device from the server, as [`fongo_sync_client::resend_all`]
/// tells it can.
async fn rebuild(dev: &mut Dev) {
    dev.replica.uninstall(&mut dev.conn).await.unwrap();
    sqlx::query("DELETE FROM books")
        .execute(&mut dev.conn)
        .await
        .unwrap();
    dev.replica.install(&mut dev.conn).await.unwrap();
}

/// What the rebuilt database has done before the run that began on the one before it goes on.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Since {
    /// No sync began, so the client has no tables.
    Nothing,
    /// A sync ran to its end.
    Synced,
    /// So did one, and a run like the first began and was cut off, having made its indexes.
    Ran,
}

/// A transfer run of a device waits at its `n`-th request, before the server handles it or after,
/// while the application rebuilds the database, writes a book with a file of its own and `since`
/// happens; then the run goes on to its end. After the next sync and the next run every
/// file the rebuilt rows name is where that run brings it, none waits in a queue, and the server
/// deletes none of them. Returns the request, or `None` where the run made fewer.
async fn rebuilt_during_a_transfer(
    down: bool,
    n: usize,
    handled: bool,
    since: Since,
) -> Option<String> {
    let dir = support::scratch("rebuilt-during-a-transfer");
    let (server, [mut other, _]) = blob_server().await;
    let made = join_library(&server, &other.credentials.recovery_code(), now)
        .await
        .unwrap();
    let path = dir.join("x.db");
    let path = path.to_str().unwrap();
    let mut a = Dev::at(path, made).await;
    let mut b = beside(path, &a.credentials, &a.store).await;
    let contents = [bytes(61, 900), bytes(62, FILE_CHUNK_LEN + 40)];
    let writer = if down { &mut other } else { &mut a };
    let mut files = Vec::new();
    for (title, bytes) in ["Middlemarch", "Romola"].into_iter().zip(&contents) {
        files.push(writer.write(title, "cover", bytes).await);
    }
    writer.sync(&server).await.unwrap();
    if down {
        writer.upload(&server).await.unwrap();
        a.sync(&server).await.unwrap();
    }

    let mut seen = 0;
    let target = Arc::new(StdMutex::new(String::new()));
    let last = target.clone();
    let nth = move |r: &Request| {
        seen += 1;
        *last.lock().unwrap() = r.target.clone();
        seen == n
    };
    let hold = server.hold_if(nth, handled);
    let mut old = Box::pin(async {
        match down {
            true => a.download(&server).await,
            false => a.upload(&server).await,
        }
    });
    tokio::select! {
        biased;
        ended = &mut old => {
            ended.unwrap();
            return None;
        }
        () = hold.reached() => {}
    }
    server.behave();
    let held = target.lock().unwrap().clone();
    let case = format!("{held}, handled {handled}, {since:?}");

    rebuild(&mut b).await;
    let own = bytes(63, 700);
    files.push(b.write("Emma", "cover", &own).await);
    if since != Since::Nothing {
        b.sync(&server).await.unwrap();
    }
    if since == Since::Ran {
        let asking = server.hold_if(|_| true, false);
        let mut cut = Box::pin(async {
            match down {
                true => b.download(&server).await,
                false => b.upload(&server).await,
            }
        });
        tokio::select! {
            ended = &mut cut => panic!("{case}: the run since was never held: {ended:?}"),
            () = asking.reached() => {}
        }
        drop(cut);
        server.behave();
    }
    hold.release();
    let ended = old.await;

    // The same run again, on the same connection, in the very second.
    a.sync(&server).await.unwrap();
    let titles: Vec<String> = sqlx::query_scalar("SELECT title FROM books ORDER BY title")
        .fetch_all(&mut a.conn)
        .await
        .unwrap();
    assert_eq!(titles, ["Emma", "Middlemarch", "Romola"], "{case}");
    let up = a.upload(&server).await.unwrap();
    let got = a.download(&server).await.unwrap();
    assert_eq!((up.parked, got.parked), (0, 0), "{case}");
    for file in &files {
        assert!(complete(&server, &a, file), "{case}: {file:?}, {ended:?}");
        assert!(a.store.holds(file), "{case}: {file:?}, {ended:?}");
    }
    assert!(a.accepted().iter().all(|(_, right)| *right), "{case}");
    for table in ["fongo_client_uploads", "fongo_client_downloads"] {
        assert_eq!(a.queue(table).await, [], "{case}: {table}, {ended:?}");
    }
    // Nor is one retired, once every device has settled past it.
    for _ in 0..3 {
        for dev in [&mut a, &mut other] {
            dev.sync(&server).await.unwrap();
        }
        server.advance(8 * DAY);
        server.sweep(a.credentials.library_id());
    }
    for file in &files {
        assert!(complete(&server, &a, file), "{case}: {file:?} was deleted");
    }
    Some(held)
}

/// Every request of a run, held before the server handles it and after, with a rebuild there.
async fn rebuilt_at_each_request(down: bool) -> HashSet<String> {
    let mut during = HashSet::new();
    let after = [Since::Nothing, Since::Synced, Since::Ran];
    for (handled, since) in [(false, &[Since::Ran][..]), (true, &after)] {
        'requests: for n in 1.. {
            for &since in since {
                let Some(held) = rebuilt_during_a_transfer(down, n, handled, since).await else {
                    break 'requests;
                };
                let last = held.split('?').next().unwrap().rsplit('/').next();
                during.insert(last.unwrap().to_string());
            }
        }
    }
    during
}

/// Whichever request of an upload run the application rebuilds the device during, the look at what
/// the server holds included, no file the rebuilt rows name is lost or left out of the queue, and
/// the next run sends each the server lacks.
#[tokio::test]
async fn a_rebuild_during_any_request_of_an_upload_run_leaves_no_file_unsent() {
    let during = rebuilt_at_each_request(false).await;
    for request in ["capabilities", "query", "whole", "0", "1", "complete"] {
        assert!(during.contains(request), "{request} is not in {during:?}");
    }
}

/// Nor is one lost to a rebuild during a download run: the next brings each the store lacks.
#[tokio::test]
async fn a_rebuild_during_any_request_of_a_download_run_leaves_no_file_unfetched() {
    let during = rebuilt_at_each_request(true).await;
    for request in ["capabilities", "0", "1"] {
        assert!(during.contains(request), "{request} is not in {during:?}");
    }
}
