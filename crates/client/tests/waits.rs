//! Calls that write wait for another connection's write lock, in SQLite's busy handler, and then
//! succeed, rather than fail at once with the database locked. SQLite calls no busy handler where
//! a transaction that has read would begin to write, so each of these takes the lock first.

#[allow(dead_code)]
mod support;

use std::future::Future;
use std::time::{Duration, Instant};

use fongo_sync_client::protocol::ContentHash;
use fongo_sync_client::sqlite::FileChanges;
use fongo_sync_client::{Error, create_library, note_files, resend_all, step_past};
use support::{Peer, Server, now, scratch};

/// How long the other connection holds the write lock.
const HELD: Duration = Duration::from_millis(300);

/// A replica over a database file, and another connection to the file.
async fn two_connections(name: &str, server: &Server) -> (Peer, Peer) {
    let path = scratch(name).join("x.db");
    let made = create_library(server, now).await.unwrap();
    let a = Peer::new_at(&path, made.clone()).await;
    let other = Peer::open(&path, made).await;
    (a, other)
}

/// Runs `call` while `other` holds the write lock, having written, for [`HELD`]; what `call`
/// returned, and how long it took.
async fn while_another_writes<T>(other: &mut Peer, call: impl Future<Output = T>) -> (T, Duration) {
    other.run("BEGIN IMMEDIATE").await;
    other
        .run("INSERT INTO books (title) VALUES ('Romola')")
        .await;
    let started = Instant::now();
    let timed = async {
        let out = call.await;
        (out, started.elapsed())
    };
    let writer = async {
        tokio::time::sleep(HELD).await;
        other.run("COMMIT").await;
    };
    let (out, ()) = tokio::join!(timed, writer);
    out
}

fn dropped() -> FileChanges {
    let mut changes = FileChanges::default();
    changes.dropped.push(ContentHash([1; 32]));
    changes
}

/// Noting files reads whether the client's tables are there, and the first time makes them.
#[tokio::test]
async fn noting_files_first_waits_for_another_writer() {
    let server = Server::new();
    let (mut a, mut other) = two_connections("note-files-first", &server).await;
    let library = a.credentials.library_id();
    let changes = dropped();
    let call = note_files(&mut a.conn, library, &changes, now());
    let (noted, took) = while_another_writes(&mut other, call).await;
    noted.unwrap();
    assert!(took >= HELD, "{took:?}");
}

/// Noting files reads that the client's tables are there, and then writes the library's row.
#[tokio::test]
async fn noting_files_again_waits_for_another_writer() {
    let server = Server::new();
    let (mut a, mut other) = two_connections("note-files-again", &server).await;
    let library = a.credentials.library_id();
    note_files(&mut a.conn, library, &dropped(), now())
        .await
        .unwrap();
    let changes = dropped();
    let call = note_files(&mut a.conn, library, &changes, now());
    let (noted, took) = while_another_writes(&mut other, call).await;
    noted.unwrap();
    assert!(took >= HELD, "{took:?}");
}

#[tokio::test]
async fn a_first_sync_waits_for_another_writer() {
    let server = Server::new();
    let (mut a, mut other) = two_connections("first-sync", &server).await;
    a.run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    let (synced, took) = while_another_writes(&mut other, a.sync(&server)).await;
    synced.unwrap();
    assert!(took >= HELD, "{took:?}");
}

/// Each reads the client's layout outside the transaction, which then writes first.
#[tokio::test]
async fn stepping_past_and_resending_wait_for_another_writer() {
    let server = Server::new();
    let (mut a, mut other) = two_connections("step-resend", &server).await;
    a.sync(&server).await.unwrap();
    let library = a.credentials.library_id();

    let call = step_past(&mut a.conn, library, 1, [0; 32]);
    let (stepped, took) = while_another_writes(&mut other, call).await;
    assert!(
        matches!(stepped, Err(Error::NotStoppedAt { seq: 1 })),
        "{stepped:?}"
    );
    assert!(took >= HELD, "{took:?}");

    let call = resend_all(&mut a.conn, &a.replica, library);
    let (resent, took) = while_another_writes(&mut other, call).await;
    assert!(matches!(resent, Err(Error::NoLogFault)), "{resent:?}");
    assert!(took >= HELD, "{took:?}");
}

/// Polls `call` `polls` times, letting the database answer between polls, then drops it, as an
/// application does with a call whose task it cancels.
fn poll_and_drop(call: impl Future, polls: usize) {
    let mut call = std::pin::pin!(call);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..polls {
        if call.as_mut().poll(&mut cx).is_ready() {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A call that writes, dropped at any point, leaves no transaction open: another connection can
/// then take the write lock, and what the next call writes is seen.
#[tokio::test]
async fn a_call_dropped_part_way_leaves_no_transaction_open() {
    let server = Server::new();
    for first in [true, false] {
        for polls in 1..=4 {
            let name = format!("dropped-{first}-{polls}");
            let (mut a, mut other) = two_connections(&name, &server).await;
            let library = a.credentials.library_id();
            if !first {
                note_files(&mut a.conn, library, &dropped(), now())
                    .await
                    .unwrap();
            }
            let mut changes = FileChanges::default();
            changes.dropped.push(ContentHash([7; 32]));
            poll_and_drop(note_files(&mut a.conn, library, &changes, now()), polls);

            let taken = sqlx::query("BEGIN IMMEDIATE")
                .execute(&mut other.conn)
                .await;
            assert!(taken.is_ok(), "{name}: {taken:?}");
            other.run("ROLLBACK").await;

            let mut changes = FileChanges::default();
            changes.dropped.push(ContentHash([9; 32]));
            note_files(&mut a.conn, library, &changes, now())
                .await
                .unwrap();
            let seen: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM fongo_client_retiring WHERE library = ? AND hash = ?",
            )
            .bind(&library.0[..])
            .bind(&[9u8; 32][..])
            .fetch_one(&mut other.conn)
            .await
            .unwrap();
            assert_eq!(seen, 1, "{name}");
        }
    }
}
