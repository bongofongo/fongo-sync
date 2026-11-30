//! Moving files' bytes: the upload queue a sync fills, uploads with their resumption, and what
//! the queue says of a file, against the in-memory server.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::api::{
    BlobDigest, BlobInfo, BlobState, CompleteBlob, ErrorBody, ErrorCode, HaveChunk,
};
use fongo_sync_client::protocol::{
    FILE_CHUNK_LEN, FileRef, SEALED_CHUNK_LEN, random_request_nonce, sign_request,
};
use fongo_sync_client::sqlite::{Collection, Fetch, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, FileRefusal, FileStatus, Method, Request, SyncReport, Transport,
    create_library, file_status, join_library, sync,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, SqliteConnection};
use support::blobs::DAY;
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
}

impl Dev {
    async fn new(credentials: Credentials) -> Dev {
        let mut conn = SqliteConnectOptions::new()
            .filename(":memory:")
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
        }
    }

    async fn sync(&mut self, server: &Server) -> Result<SyncReport, Error> {
        sync(
            &mut self.conn,
            &self.replica,
            server,
            &self.credentials,
            now,
        )
        .await
    }

    /// Writes a book whose `field` names `file`.
    async fn book(&mut self, title: &str, field: &str, file: FileRef) {
        sqlx::query(&format!("INSERT INTO books (title, {field}) VALUES (?, ?)"))
            .bind(title)
            .bind(file.encode())
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    async fn status(&mut self, files: &[FileRef]) -> Vec<FileStatus> {
        let library = self.credentials.library_id();
        file_status(&mut self.conn, library, files).await.unwrap()
    }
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

/// Sealing an envelope queues every file it names for upload, whatever its fetch mode; a device
/// that only receives the references queues nothing.
#[tokio::test]
async fn a_sync_queues_what_it_seals_for_upload() {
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
    assert_eq!(b.status(&[cover, text]).await, [FileStatus::Idle; 2]);

    // While the server does not offer files, every queued file says so.
    server.set_blobs(false);
    a.sync(&server).await.unwrap();
    assert_eq!(
        a.status(&[cover]).await,
        [FileStatus::ToUpload {
            refused: Some(FileRefusal::NotOffered)
        }]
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
