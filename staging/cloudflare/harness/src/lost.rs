//! What a library is left with once R2 has lost a body: an envelope between others, until someone
//! sends it again, and then a file's only chunk.
//! The server offers no way to delete one, so a program beside the harness does it.

use std::process::Command;

use fongo_sync_app::{SyncError, Synced};
use fongo_sync_client::Error;
use fongo_sync_client::protocol::api::{BatchPage, ErrorCode, ReadBatches};
use fongo_sync_client::protocol::{LibraryId, random_request_nonce, sign_request};
use fongo_sync_client::{Method, Request, Transport};

use crate::Failure;
use crate::count::locked;
use crate::device::{Device, Numbers, Place, ensure};
use crate::phases::Phases;

/// One chunk, sent in one request.
const LEN: usize = 300_000;
const SEND_WHOLE: &str = "POST /v1/libraries/{library}/blobs/{blob}/whole";
const INSERT: &str = "INSERT INTO notes (title, body) VALUES (?, ?)";

/// What `program` says to `action` on the objects of the bucket whose keys begin with `prefix`: a
/// line for each.
fn ask_bucket(program: &str, action: &str, prefix: &str) -> Result<Vec<String>, Failure> {
    let done = Command::new(program).args([action, prefix]).output()?;
    let said = String::from_utf8_lossy(&done.stdout);
    ensure!(
        done.status.success(),
        "`{program} {action} {prefix}` ended with {} and said `{}` and `{}`",
        done.status,
        said.trim(),
        String::from_utf8_lossy(&done.stderr).trim()
    );
    Ok(said.lines().map(str::to_owned).collect())
}

/// Has `program` delete what the bucket holds under `prefix`, which has to be one object.
fn lose(program: &str, prefix: &str) -> Result<String, Failure> {
    let mut lost = ask_bucket(program, "lose", prefix)?;
    ensure!(
        lost.len() == 1,
        "{} objects are lost, not one: {lost:?}",
        lost.len()
    );
    Ok(lost.remove(0))
}

/// Asks the server for one thing as `device` would, and gives the answer's body.
async fn ask(
    device: &Device,
    method: Method,
    target: String,
    body: Vec<u8>,
) -> Result<Vec<u8>, Failure> {
    let credentials = device.credentials().await?;
    let (key, nonce) = (credentials.device(), random_request_nonce()?);
    let auth = sign_request(key, method.as_str(), &target, &body, device.now(), nonce);
    let headers = auth.headers().into();
    let request = Request {
        method,
        target,
        headers,
        body,
    };
    let answer = device.server.send(request).await?;
    ensure!(
        answer.status == 200,
        "the server answered {}",
        answer.status
    );
    Ok(answer.body)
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
    let (mut library, mut sent) = (LibraryId([0; 16]), Vec::new());
    phases
        .run("A's second envelope is lost", async || {
            library = a.create().await?;
            let log = format!("{}/log/", library.to_hex());
            a.edit(INSERT, &["note 1", "kept"]).await?;
            a.sync().await?;
            let first = ask_bucket(program, "list", &log)?;
            a.edit(INSERT, &["note 2", "lost"]).await?;
            a.sync().await?;
            let (after, limit) = (1, Some(1));
            let read = ReadBatches {
                after,
                limit,
                have: None,
            };
            let page = ask(&a, Method::Get, read.target(library), Vec::new()).await?;
            sent = BatchPage::decode(&page)?.batches.remove(0).envelope;
            let both = ask_bucket(program, "list", &log)?;
            let second = both.iter().find(|object| !first.contains(object));
            let second = second.and_then(|object| object.split(' ').next());
            lose(program, second.ok_or("no second object is there")?)
        })
        .await?;
    phases
        .run("A, which sent it, goes on", async || {
            a.sync().await?;
            a.edit(INSERT, &["note 3", "kept"]).await?;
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
            let held = b.rows().await?.notes;
            ensure!(
                held.keys().eq(["note 1"]),
                "B holds {:?}",
                held.keys().collect::<Vec<_>>()
            );
            Ok(format!(
                "each fails, and B has the row before it alone; {told}"
            ))
        })
        .await?;
    phases
        .run("B's own edits", async || {
            b.edit(INSERT, &["note 4", "by B"]).await?;
            let told = refused(&b, b.sync().await)?;
            a.sync().await?;
            let reached = a.rows().await?.notes.contains_key("note 4");
            ensure!(!reached, "B's note reached A");
            Ok(format!("are not sent; {told}"))
        })
        .await?;
    phases
        .run("the lost envelope is sent again, by hand", async || {
            // No device does this by itself, so here the harness sends what it had kept.
            let target = format!("/v1/libraries/{}/batches", library.to_hex());
            let answer = ask(&a, Method::Post, target, std::mem::take(&mut sent)).await?;
            let answer = String::from_utf8_lossy(&answer);
            ensure!(answer == r#"{"seq":2}"#, "it was answered {answer}");
            b.sync().await?;
            a.sync().await?;
            let rows = a.rows().await?;
            ensure!(
                rows.notes.len() == 4 && b.rows().await? == rows,
                "the devices differ"
            );
            Ok("under its number, and both devices hold all four rows".to_owned())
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
            lose(program, &format!("{}/blobs/", library.to_hex()))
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
