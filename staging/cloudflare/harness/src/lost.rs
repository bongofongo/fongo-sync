//! What a library is left with once R2 has lost a body: an envelope, and then a file's only chunk.
//! The server offers no way to delete one, so a program beside the harness does it.

use std::process::Command;

use fongo_sync_app::{SyncError, Synced};
use fongo_sync_client::Error;
use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::protocol::api::ErrorCode;

use crate::Failure;
use crate::count::locked;
use crate::device::{Device, Numbers, Place, ensure};
use crate::phases::Phases;

/// One chunk, sent in one request.
const LEN: usize = 300_000;
const SEND_WHOLE: &str = "POST /v1/libraries/{library}/blobs/{blob}/whole";
const INSERT: &str = "INSERT INTO notes (title, body) VALUES (?, ?)";

/// Has `program` delete what the bucket holds of `library` and `kind`, which has to be one object.
fn lose(program: &str, library: LibraryId, kind: &str) -> Result<String, Failure> {
    let prefix = format!("{}/{kind}/", library.to_hex());
    let done = Command::new(program).args(["lose", &prefix]).output()?;
    let said = String::from_utf8_lossy(&done.stdout).trim().to_owned();
    ensure!(
        done.status.success() && said.lines().count() == 1,
        "`{program} lose {prefix}` ended with {} and said `{said}` and `{}`",
        done.status,
        String::from_utf8_lossy(&done.stderr).trim()
    );
    Ok(said)
}

/// Whether the server said that it failed, which is what it answers for a body it cannot read.
fn is_internal(error: &SyncError) -> bool {
    let SyncError::Client(Error::Server { status, code }) = error else {
        return false;
    };
    (*status, *code) == (500, ErrorCode::Internal)
}

/// Fails unless the sync failed because the server did.
fn refused(device: &Device, result: Result<Synced, SyncError>) -> Result<String, Failure> {
    match result {
        Err(error) if is_internal(&error) => Ok(format!("{}: \"{error}\"", device.name)),
        Err(error) => Err(error.into()),
        Ok(synced) => Err(format!("{}: {synced:?}", device.name).into()),
    }
}

async fn envelope(phases: &mut Phases, place: &Place, program: &str) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    phases
        .run("A's first envelope is lost", async || {
            let library = a.create().await?;
            a.edit(INSERT, &["note 1", "lost"]).await?;
            a.sync().await?;
            lose(program, library, "log")
        })
        .await?;
    phases
        .run("A, which sent it, goes on", async || {
            a.sync().await?;
            a.edit(INSERT, &["note 2", "kept"]).await?;
            let sent = a.sync().await?.sent();
            a.sync().await?;
            Ok(format!("no sync failed; {sent} changes sent after it"))
        })
        .await?;
    phases
        .run("B joins, and syncs three times", async || {
            b.join(&a).await?;
            let mut told = String::new();
            for _ in 0..3 {
                told = refused(&b, b.sync().await)?;
            }
            let held = b.rows().await?.notes.len();
            ensure!(held == 0, "B holds {held} notes");
            Ok(format!("each fails, and B has no row; {told}"))
        })
        .await?;
    phases
        .run("B's own edits", async || {
            b.edit(INSERT, &["note 3", "by B"]).await?;
            let told = refused(&b, b.sync().await)?;
            a.sync().await?;
            let reached = a.rows().await?.notes.contains_key("note 3");
            ensure!(!reached, "B's note reached A");
            Ok(format!("are not sent either; {told}"))
        })
        .await
}

async fn file(phases: &mut Phases, place: &Place, program: &str) -> Result<(), Failure> {
    let c = Device::open("C", place).await?;
    let d = Device::open("D", place).await?;
    let content = Numbers(4).bytes(LEN);
    phases
        .run("C's uploaded file is lost", async || {
            let library = c.create().await?;
            c.edit(INSERT, &["note", "with a file"]).await?;
            c.attach("note", content.clone()).await?;
            c.sync().await?;
            c.upload(&c.server).await?;
            lose(program, library, "blobs")
        })
        .await?;
    phases
        .run("D joins, syncs and downloads it", async || {
            d.join(&c).await?;
            d.sync().await?;
            ensure!(d.rows().await? == c.rows().await?, "D's rows differ");
            let (credentials, now) = (d.credentials().await?, || d.now());
            let mut told = Vec::new();
            for _ in 0..3 {
                let run = d
                    .library
                    .download(&d.server, &credentials, &d.files, now, 10)
                    .await;
                told.push(match run {
                    Err(error) if is_internal(&error) => format!("\"{error}\""),
                    Err(error) => return Err(error.into()),
                    Ok(report) => {
                        ensure!(report.done == 0, "D has the file: {report:?}");
                        format!("{} set aside", report.parked)
                    }
                });
            }
            Ok(format!(
                "the rows come, the file does not: {}",
                told.join(", ")
            ))
        })
        .await?;
    phases
        .run("C, which has it, uploads again", async || {
            let (credentials, now) = (c.credentials().await?, || c.now());
            c.sync().await?;
            let run = c
                .library
                .upload(&c.server, &credentials, &c.files, now, 10)
                .await?;
            let sent = locked(&c.server.log).of(SEND_WHOLE).requests;
            ensure!((run.done, sent) == (0, 0), "C sent the file: {run:?}");
            Ok("sends nothing, as the server counts the file complete".to_owned())
        })
        .await
}

pub async fn scenario(phases: &mut Phases, place: &Place, program: &str) -> Result<(), Failure> {
    envelope(phases, place, program).await?;
    file(phases, place, program).await
}
