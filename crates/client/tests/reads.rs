//! Every call that only reads writes nothing: each answers alike over a connection made read-only
//! (`PRAGMA query_only`), where any write fails, in each state below. A write slipped into a
//! transaction begun reading would fail at once while another connection writes, as SQLite calls
//! no busy handler where a transaction that has read begins to write.

#[allow(dead_code)]
mod support;

use std::path::Path;

use fongo_sync_client::protocol::{ContentHash, FileRef, LibraryId};
use fongo_sync_client::sqlite::core::Gid;
use fongo_sync_client::sqlite::{FileChanges, Mark, Replica, installed};
use fongo_sync_client::{
    create_library, cursor, file_status, fingerprint, log_fault, note_files, queued_uploads,
    recoverable_downloads,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};
use support::{Peer, Server, now, registry, scratch};

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql)).execute(conn).await.unwrap();
}

/// Asserts that `$call`, an expression on `$conn`, answers alike with `$conn` read-only and not.
macro_rules! alike {
    ($state:expr, $conn:ident, $call:expr) => {{
        run(&mut $conn, "PRAGMA query_only = ON").await;
        let read_only = format!("{:?}", $call.await);
        run(&mut $conn, "PRAGMA query_only = OFF").await;
        let writable = format!("{:?}", $call.await);
        assert_eq!(read_only, writable, "{} in {}", stringify!($call), $state);
    }};
}

/// Runs every call that reads over the database at `path`.
async fn every_read(state: &str, path: &Path, library: LibraryId) {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .foreign_keys(true)
        .connect()
        .await
        .unwrap();
    let replica = Replica::new(registry());
    let gid = replica
        .gid_of(&mut conn, "books", 1)
        .await
        .ok()
        .flatten()
        .unwrap_or(Gid([0; 16]));
    let file = FileRef {
        hash: ContentHash([1; 32]),
        size: 1,
    };
    let hashes = [file.hash];
    alike!(state, conn, cursor(&mut conn, library));
    alike!(state, conn, log_fault(&mut conn, library));
    alike!(state, conn, fingerprint(&mut conn, library));
    alike!(state, conn, file_status(&mut conn, library, &[file]));
    alike!(state, conn, installed(&mut conn));
    alike!(state, conn, replica.installed_state(&mut conn));
    alike!(state, conn, queued_uploads(&mut conn, library));
    alike!(
        state,
        conn,
        fongo_sync_client::queued_downloads_page(&mut conn, library, Some(file), 10)
    );
    alike!(
        state,
        conn,
        fongo_sync_client::queued_uploads_page(&mut conn, library, Some(file.hash), 10)
    );
    alike!(
        state,
        conn,
        recoverable_downloads(&mut conn, library, now(), None, 10)
    );
    let mark = Mark {
        node: [0; 16],
        written: 0,
    };
    alike!(state, conn, replica.mark(&mut conn));
    alike!(state, conn, replica.unsent_since(&mut conn, &mark));
    alike!(state, conn, replica.undelivered(&mut conn));
    alike!(state, conn, replica.recorded_max_envelope(&mut conn));
    alike!(state, conn, replica.suspended(&mut conn));
    alike!(state, conn, replica.uncollected_rows(&mut conn, 100));
    alike!(state, conn, async {
        replica.outbox(&mut conn, 100).await.map(|o| o.changes)
    });
    alike!(state, conn, async {
        replica.files(&mut conn, None, 10).await.map(|p| p.files)
    });
    alike!(state, conn, replica.refers(&mut conn, &hashes));
    alike!(state, conn, replica.fetch_of(&mut conn, &hashes));
    alike!(state, conn, replica.files_to_claim(&mut conn));
    alike!(state, conn, replica.nothing_pending(&mut conn));
    alike!(state, conn, replica.pending_rows(&mut conn));
    alike!(state, conn, replica.kept_rows(&mut conn));
    alike!(state, conn, replica.long_rows(&mut conn));
    alike!(state, conn, replica.settling(&mut conn));
    alike!(state, conn, replica.merged(&mut conn, "books", gid));
    alike!(state, conn, replica.made(&mut conn, "books", gid));
    alike!(
        state,
        conn,
        replica.written_here(&mut conn, "books", gid, &["title"])
    );
    alike!(state, conn, replica.gid_for_key(&mut conn, "settings", "a"));
    alike!(state, conn, replica.group_of(&mut conn, "books", gid));
    alike!(state, conn, replica.gid_of(&mut conn, "books", 1));
    alike!(state, conn, replica.gids_of(&mut conn, "books", &[1, 2]));
    alike!(state, conn, async {
        replica.inspect(&mut conn).await.map(|_| ())
    });
}

/// A replica over a new database file holding a book and a setting, synced once.
async fn synced(name: &str, server: &Server) -> (Peer, std::path::PathBuf) {
    let path = scratch(name).join("library.db");
    let made = create_library(server, now).await.unwrap();
    let mut peer = Peer::new_at(&path, made).await;
    peer.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    peer.run("INSERT INTO settings VALUES ('a', 'x')").await;
    peer.sync(server).await.unwrap();
    (peer, path)
}

#[tokio::test]
async fn every_read_writes_nothing() {
    let server = Server::new();

    let path = scratch("reads-bare").join("library.db");
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    run(
        &mut conn,
        "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT NOT NULL, year INTEGER)",
    )
    .await;
    drop(conn);
    let made = create_library(&server, now).await.unwrap();
    every_read("a database without the kernel", &path, made.library_id()).await;

    let path = scratch("reads-installed").join("library.db");
    let made = create_library(&server, now).await.unwrap();
    let library = made.library_id();
    let mut peer = Peer::new_at(&path, made).await;
    peer.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    every_read("an installed kernel, never synced", &path, library).await;
    let mut changes = FileChanges::default();
    changes.dropped.push(ContentHash([1; 32]));
    note_files(&mut peer.conn, library, &changes, now())
        .await
        .unwrap();
    every_read("files noted, never synced", &path, library).await;

    let (mut peer, path) = synced("reads-synced", &server).await;
    let library = peer.credentials.library_id();
    peer.run("UPDATE books SET title = 'Romola'").await;
    every_read("a synced library with a write waiting", &path, library).await;
    peer.replica.suspend(&mut peer.conn).await.unwrap();
    every_read("capture suspended", &path, library).await;

    let (mut peer, path) = synced("reads-later", &server).await;
    let library = peer.credentials.library_id();
    peer.run("UPDATE fongo_meta SET value = value + 1 WHERE key = 'layout'")
        .await;
    peer.run("UPDATE fongo_client_meta SET layout = layout + 1")
        .await;
    every_read("tables of later layouts", &path, library).await;

    let (mut peer, path) = synced("reads-partial", &server).await;
    let library = peer.credentials.library_id();
    peer.run("DROP TABLE fongo_shadow").await;
    every_read("a kernel table missing", &path, library).await;

    let (mut peer, path) = synced("reads-fault", &server).await;
    let library = peer.credentials.library_id();
    for title in ["Romola", "Felix Holt", "Daniel Deronda"] {
        peer.run(&format!("INSERT INTO books (title) VALUES ('{title}')"))
            .await;
        peer.sync(&server).await.unwrap();
    }
    server.roll_back(library, 1);
    peer.run("INSERT INTO settings VALUES ('b', 'y')").await;
    peer.sync(&server).await.unwrap_err();
    assert!(
        log_fault(&mut peer.conn, library).await.unwrap().is_some(),
        "no fault stored"
    );
    every_read("a log fault stored", &path, library).await;
}
