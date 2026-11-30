//! Moving files' bytes: the upload queue a sync fills, uploads with their resumption, and what
//! the queue says of a file, against the in-memory server.

#[allow(dead_code)]
mod support;

use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::sqlite::{Collection, Fetch, Registry, Replica};
use fongo_sync_client::{
    Credentials, Error, FileRefusal, FileStatus, SyncReport, create_library, file_status,
    join_library, sync,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, SqliteConnection};
use support::{Server, now};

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
