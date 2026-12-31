//! Every transaction this crate begins says whether it writes: it begins with `begin::writing`,
//! which takes the write lock first, or with `begin::reading`, for one that only reads. SQLite
//! calls no busy handler where a transaction that has read would begin to write, so a deferred
//! transaction that writes fails at once while another connection writes, where one that took
//! the lock first waits. Only the lines below begin otherwise, each for the reason given; none
//! begins with sqlx's `begin_with`, which inside a transaction fails and rolls that back.

#[path = "support/held.rs"]
mod held;

use std::future::poll_fn;
use std::path::Path;
use std::task::Poll;
use std::time::Duration;

use fongo_sync_client::protocol::{ContentHash, LibraryId};
use fongo_sync_client::sqlite::FileChanges;
use fongo_sync_client::{note_files, queued_uploads};
use held::Held;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection};

const ALLOWED: &[(&str, &str, &str)] = &[
    (
        "begin.rs",
        "return Ok(conn.begin().await?);",
        "`begin`, under `writing` and `reading`, with no transaction open",
    ),
    (
        "begin.rs",
        "Ok(finish(conn.begin())?)",
        "`begin`, inside a transaction",
    ),
    (
        "sync.rs",
        "let _ = sqlx::query(\"BEGIN\").execute(&mut *tx).await;",
        "`abandon` opens a transaction only for the rollback sqlx makes on drop to end",
    ),
    (
        "sync.rs",
        "\"SAVEPOINT fongo_client_watch\",",
        "`begin_watch` marks a step inside a sync's own transaction, which began writing",
    ),
];

/// Whether `line` may begin a transaction.
fn begins(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    [
        ".begin()",
        "begin_with(",
        "\"begin",
        "savepoint",
        "::begin(",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn sources(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_transaction_says_whether_it_writes() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    sources(&src, &mut files);
    let mut found = Vec::new();
    let mut allowed_seen = vec![false; ALLOWED.len()];
    for path in files {
        let name = path.file_name().unwrap().to_str().unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        for (n, line) in text.lines().enumerate() {
            let code = line.trim();
            if code.starts_with("//") || !begins(code) {
                continue;
            }
            match ALLOWED
                .iter()
                .position(|(file, allowed, _)| *file == name && *allowed == code)
            {
                Some(i) => allowed_seen[i] = true,
                None => found.push(format!("{}:{}: {code}", name, n + 1)),
            }
        }
    }
    assert!(
        found.is_empty(),
        "begin these with `begin::writing`, or `begin::reading` if they only read:\n{}",
        found.join("\n")
    );
    let stale: Vec<_> = ALLOWED
        .iter()
        .zip(allowed_seen)
        .filter(|(_, seen)| !seen)
        .map(|((file, line, _), _)| format!("{file}: {line}"))
        .collect();
    assert!(stale.is_empty(), "allowed lines no longer there: {stale:?}");
}

/// Runs `call`, which waits at each statement on the connection `held`, until it has waited
/// `waits` times, then drops it: whether it was still running.
async fn dropped_after<T>(held: &Held, call: impl Future<Output = T>, waits: usize) -> bool {
    let mut call = Box::pin(call);
    let mut waited = 0;
    poll_fn(|cx| match held.poll(call.as_mut(), cx) {
        Poll::Ready(_) => Poll::Ready(false),
        Poll::Pending if waited == waits => Poll::Ready(true),
        Poll::Pending => {
            waited += 1;
            Poll::Pending
        }
    })
    .await
}

/// A call inside the application's transaction works in a savepoint of it. Dropped at any point,
/// as by a timeout, it takes back what it did and leaves the application's transaction open, with
/// what the application wrote in it. A begin of sqlx 0.9's dropped there ends that transaction.
#[tokio::test]
async fn a_call_dropped_at_any_point_leaves_the_callers_transaction_whole() {
    // Short, as each call waits it out in the savepoint it begins without giving way.
    const PATIENCE: Duration = Duration::from_millis(5);
    let library = LibraryId([7; 16]);
    let mut changes = FileChanges::default();
    changes.dropped.push(ContentHash([1; 32]));
    for writes in [false, true] {
        let mut waits = 0;
        loop {
            let mut conn = SqliteConnectOptions::new()
                .in_memory(true)
                .connect()
                .await
                .unwrap();
            sqlx::query("CREATE TABLE mine (x)")
                .execute(&mut conn)
                .await
                .unwrap();
            note_files(&mut conn, library, &changes, 1).await.unwrap();
            let held = Held::new(&mut conn, PATIENCE).await;
            let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
            sqlx::query("INSERT INTO mine VALUES ('before')")
                .execute(&mut *tx)
                .await
                .unwrap();
            let dropped = if writes {
                dropped_after(&held, note_files(&mut tx, library, &changes, 2), waits).await
            } else {
                dropped_after(&held, queued_uploads(&mut tx, library), waits).await
            };
            sqlx::query("INSERT INTO mine VALUES ('after')")
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.rollback().await.unwrap();
            let kept: i64 = sqlx::query_scalar("SELECT count(*) FROM mine")
                .fetch_one(&mut conn)
                .await
                .unwrap();
            assert_eq!(
                kept, 0,
                "writes: {writes}, dropped after {waits} waits: the application's transaction ended early"
            );
            if !dropped {
                break;
            }
            waits += 1;
        }
        assert!(waits > 3, "the call was dropped at {waits} points");
    }
}
