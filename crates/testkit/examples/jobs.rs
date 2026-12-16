//! A repair shop schedules its own sync rounds for two trusted devices.
//! Run with `cargo run -p fongo-sync-testkit --example jobs`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};

use client::sqlite::{Collection, Registry, Replica};
use client::{Request, Response, SyncReport, Transport, TransportError};
use fongo_sync_client as client;
use fongo_sync_testkit::{Endpoint, TestServer, join, new_library};
use sqlx::{ConnectOptions, Connection, SqliteConnection, sqlite::SqliteConnectOptions};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

// Count attempts, including lost replies. Never log requests or credentials.
struct Metered<'a> {
    inner: &'a TestServer,
    attempts: AtomicUsize,
}

impl Transport for Metered<'_> {
    async fn send(&self, request: Request) -> std::result::Result<Response, TransportError> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        self.inner.send(request).await
    }
}

async fn open(options: SqliteConnectOptions) -> Result<(SqliteConnection, Replica)> {
    let mut db = options.foreign_keys(true).connect().await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY, title TEXT NOT NULL)")
        .execute(&mut db)
        .await?;
    let jobs = Collection::minted("jobs", "jobs", "id").field("title");
    let replica = Replica::new(Registry::new(vec![jobs])?);
    replica.install(&mut db).await?;
    Ok((db, replica))
}

// A successful round can still need attention. This small example expects one page.
fn review(report: SyncReport) -> Result<()> {
    if report.newer.is_some() || report.blocked.is_some() || report.refused_total != 0 {
        return Err("Review protocol version, signer or refused envelopes".into());
    }
    let changes = report.applied;
    if changes.waiting != 0
        || !changes.held.is_empty()
        || !changes.too_large.is_empty()
        || !changes.unsendable.is_empty()
        || !changes.shared.is_empty()
        || !changes.conflicts.is_empty()
        || !changes.set_conflicts.is_empty()
    {
        return Err("Review held rows, database copies or conflicts".into());
    }
    if report.more || report.sending_elsewhere {
        return Err("Schedule a continuation".into());
    }
    Ok(())
}

async fn check_desk(db: &mut SqliteConnection) -> Result<()> {
    let titles = sqlx::query_scalar::<_, String>("SELECT title FROM jobs")
        .fetch_all(db)
        .await?;
    assert!(titles == ["Replace belt"]);
    Ok(())
}

async fn run(path: &Path) -> Result<()> {
    let server = TestServer::new();
    server.set_time(Some(server.time()));
    let now = || server.time();
    let wire = Metered {
        inner: &server,
        attempts: AtomicUsize::new(0),
    };

    // Testkit keeps credentials in memory here. A real app stores each device's
    // credentials securely before registration and reloads them on startup.
    let tablet = new_library(&server).await?;
    let desk = join(&server, &tablet).await?;
    let file = SqliteConnectOptions::new().filename(path);
    let (mut db, jobs) = open(file.clone().create_if_missing(true)).await?;
    sqlx::query("INSERT INTO jobs (title) VALUES ('Replace belt')")
        .execute(&mut db)
        .await?;

    // The app grants one retry for a transport failure. Other errors propagate.
    server.reset_after(Endpoint::Append, 1);
    let mut retry_at = match client::sync(&mut db, &jobs, &wire, &tablet, now).await {
        Err(client::Error::Transport(_)) => Some(now() + 2),
        Err(error) => return Err(error.into()),
        Ok(report) => {
            review(report)?;
            return Err("Expected a lost acknowledgement".into());
        }
    };
    db.close().await?;

    // The server accepted the edit even though the tablet never got the reply.
    let (mut other, desk_jobs) = open("sqlite::memory:".parse()?).await?;
    review(client::sync(&mut other, &desk_jobs, &server, &desk, now).await?)?;
    check_desk(&mut other).await?;

    // Reopen the outbox with the same device credentials. Retry sync, never the INSERT.
    let (mut db, jobs) = open(file).await?;
    assert!(jobs.undelivered(&mut db).await?.is_some());
    let before = wire.attempts.load(Ordering::Relaxed);
    let mut retries = 0;
    for tick in 1..=3 {
        server.advance(1);
        if retry_at.take_if(|due| now() >= *due).is_some() {
            retries += 1;
            review(client::sync(&mut db, &jobs, &wire, &tablet, now).await?)?;
        }
        assert_eq!(retries, usize::from(tick >= 2));
        if tick == 1 {
            assert_eq!(wire.attempts.load(Ordering::Relaxed), before);
        }
    }
    assert_eq!(server.log_len(), 1);
    assert!(wire.attempts.load(Ordering::Relaxed) > before);
    assert!(jobs.undelivered(&mut db).await?.is_none());
    db.close().await?;

    let report = client::sync(&mut other, &desk_jobs, &server, &desk, now).await?;
    assert_eq!(report.received, 0);
    review(report)?;
    check_desk(&mut other).await
}

// Only clean up a directory this process created, even on panic unwind.
struct Scratch {
    path: PathBuf,
    cleaned: bool,
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.cleaned && fs::remove_dir_all(&self.path).is_err() {
            eprintln!("Could not remove the temporary database.");
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let dir = std::env::temp_dir().join(format!("fongo-jobs-{}", std::process::id()));
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    if builder.create(&dir).is_err() {
        eprintln!("Could not create a fresh demo directory.");
        return ExitCode::FAILURE;
    }
    let mut scratch = Scratch {
        path: dir,
        cleaned: false,
    };
    let result = run(&scratch.path.join("tablet.db")).await;
    if fs::remove_dir_all(&scratch.path).is_err() {
        eprintln!("Could not remove the demo directory.");
        return ExitCode::FAILURE;
    }
    scratch.cleaned = true;
    // Raw errors can contain private application data.
    if result.is_err() {
        eprintln!("Sync stopped. Review storage, device access and sync warnings locally.");
        return ExitCode::FAILURE;
    }
    println!("One retry cleared the tablet outbox. The desk received one job.");
    ExitCode::SUCCESS
}
