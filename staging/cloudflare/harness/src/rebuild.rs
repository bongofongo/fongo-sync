//! The files of a device that is rebuilt from the server while an envelope of its own, sent without
//! its claims, is still on its way. It has to claim the files its envelopes name, those it reads in
//! the log at first and that of the late one, and every file a row names has to stay on the server.

use std::sync::Mutex;

use fongo_sync_app::Synced;
use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::protocol::api::ErrorCode;
use fongo_sync_client::{Method, Request, Response, Transport, TransportError};

use crate::Failure;
use crate::count::{CLAIM, locked};
use crate::device::{Device, Numbers, Place, ensure, settle};
use crate::phases::Phases;

/// One chunk each.
const LEN: usize = 100_000;
const INSERT: &str = "INSERT INTO notes (title, body) VALUES (?, 'with a file')";

/// A way to the server that has no room for claims, and on which an append is held up: the device
/// takes it for lost. The claiming append is answered here, and never reaches the server.
struct HeldUp<'a, T> {
    inner: &'a T,
    append: Mutex<Option<Request>>,
}

impl<T: Transport> Transport for HeldUp<'_, T> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        if request.method != Method::Post {
            return self.inner.send(request).await;
        }
        if request.target.ends_with("/batches/claiming") {
            let code = ErrorCode::LibraryFull;
            return Ok(Response {
                status: code.status(),
                headers: vec![("content-type".to_owned(), "application/json".to_owned())],
                body: format!(r#"{{"code":"{}","message":""}}"#, code.as_str()).into_bytes(),
            });
        }
        if request.target.ends_with("/batches") {
            let mut append = self.append.lock().unwrap_or_else(|e| e.into_inner());
            *append = Some(request);
            return Err(TransportError::new("the append is held up on purpose"));
        }
        self.inner.send(request).await
    }
}

/// A file on the note `title`, which is there already, sent with its row and then its bytes.
async fn send_file(device: &Device, title: &str, seed: u64) -> Result<(FileRef, Vec<u8>), Failure> {
    let content = Numbers(seed).bytes(LEN);
    let file = device.attach(title, content.clone()).await?;
    device.sync().await?;
    device.upload(&device.server).await?;
    Ok((file, content))
}

/// The ids claimed over a sync's rounds, which has to have read the whole log and failed at nothing.
fn claimed(device: &Device, synced: &Synced) -> Result<usize, Failure> {
    let last = synced.last().ok_or("the sync had no round")?;
    ensure!(
        !last.more
            && last.files.settled == Some(last.head)
            && last.files.refused.is_none()
            && last.files.failed.is_none(),
        "{}: the sync ended as {last:?}",
        device.name
    );
    Ok(synced.rounds.iter().map(|r| r.report.files.claimed).sum())
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    let c = Device::open("C", place).await?;
    let mut files = Vec::new();
    // The file that A's late envelope names, and B's row until B lets it go.
    let mut shared = None;
    phases
        .run("A sends files, and B one", async || {
            let library = a.create().await?;
            for (n, title) in ["note 1", "note 2", "note 3"].into_iter().enumerate() {
                a.edit(INSERT, &[title]).await?;
                files.push(send_file(&a, title, 21 + n as u64).await?);
            }
            // The log goes on naming the file this one replaces.
            files[2] = send_file(&a, "note 3", 24).await?;
            b.join(&a).await?;
            b.sync().await?;
            b.edit(INSERT, &["note 4"]).await?;
            shared = Some(send_file(&b, "note 4", 25).await?);
            a.sync().await?;
            Ok(format!(
                "library {}; 4 envelopes of A's name a file each, one of which no row names any more",
                library.to_hex()
            ))
        })
        .await?;
    let shared = shared.ok_or("B sent no file")?;
    let held_up = HeldUp {
        inner: &a.server,
        append: Mutex::new(None),
    };
    phases
        .run("an append of A's is held up", async || {
            a.edit(INSERT, &["note 5"]).await?;
            let file = a.attach("note 5", shared.1.clone()).await?;
            ensure!(file == shared.0, "the same bytes got another reference");
            let result = a.sync_over(&held_up).await;
            ensure!(result.is_err(), "A's sync ended as {result:?}");
            Ok("it names B's file, and went without its claims".to_owned())
        })
        .await?;
    let late = held_up
        .append
        .into_inner()
        .unwrap_or_else(|e| e.into_inner());
    let late = late.ok_or("A sent no plain append")?;
    phases
        .run("A is rebuilt and syncs", async || {
            a.rebuild().await?;
            ensure!(
                a.rows().await?.notes.is_empty(),
                "the rebuilt tables hold rows"
            );
            let claims = claimed(&a, &a.sync().await?)?;
            let asked = locked(&a.server.log).of(CLAIM).requests;
            ensure!(
                (claims, asked) == (5, 1),
                "A claimed {claims} files in {asked} requests, not 5 in 1"
            );
            ensure!(a.rows().await? == b.rows().await?, "A and B differ");
            Ok(
                "it claims the 4 files its envelopes name and that of the append held up, which it \
                still knows of, and then settles"
                    .to_owned(),
            )
        })
        .await?;
    phases
        .run("B lets its file go", async || {
            b.edit("UPDATE notes SET file = NULL WHERE title = ?", &["note 4"])
                .await?;
            let synced = b.sync().await?;
            let retired: usize = synced.rounds.iter().map(|r| r.report.files.retired).sum();
            ensure!(retired == 2, "B retired {retired} files");
            claimed(&a, &a.sync().await?)?;
            Ok(
                "B retires it, and the one A had replaced, and both have settled past that"
                    .to_owned(),
            )
        })
        .await?;
    phases
        .run("the append arrives, and A reads it", async || {
            let answer = a.server.send(late).await?;
            ensure!(
                answer.status == 200,
                "the late append was answered {}",
                answer.status
            );
            let claims = claimed(&a, &a.sync().await?)?;
            let asked = locked(&a.server.log).of(CLAIM).requests;
            ensure!(
                (claims, asked) == (1, 1),
                "A claimed {claims} files in {asked} requests, not 1 in 1"
            );
            settle(&[&a, &b]).await?;
            ensure!(
                a.rows().await?.notes.contains_key("note 5"),
                "the late row is missing"
            );
            files.push(shared);
            Ok("A claims its file, which a row names again".to_owned())
        })
        .await?;
    phases
        .run("C joins and fetches every file", async || {
            c.join(&a).await?;
            c.sync().await?;
            let rows = c.rows().await?;
            ensure!(rows == a.rows().await?, "A and C differ");
            let mut named: Vec<_> = rows.notes.values().filter_map(|n| n.2.clone()).collect();
            let mut wanted: Vec<_> = files.iter().map(|f| f.0.encode().to_vec()).collect();
            named.sort();
            wanted.sort();
            ensure!(named == wanted, "the rows name other files than those sent");
            c.download_due(&c.server).await?;
            for (file, content) in &files {
                c.holds(file, content).await?;
            }
            Ok("all 4 that a row names are on the server, byte for byte".to_owned())
        })
        .await
}
