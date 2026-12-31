//! A leave and a move that would lose something: refused with what it would be, and nothing
//! changed, here or on the server; and done once a sync and the transfers left nothing to lose.

use fongo_sync_app::{CredentialStore, Identity, MembershipError, Purpose, Remake};
use fongo_sync_client::Credentials;
use fongo_sync_client::protocol::{FileRef, LibraryId};

use crate::Failure;
use crate::count::{QUERY, locked};
use crate::device::{Device, Numbers, OnServer, Place, ensure};
use crate::phases::Phases;

/// One chunk each.
const LEN: usize = 100_000;
const INSERT: &str = "INSERT INTO notes (title, body) VALUES (?, ?)";
const REWRITE: &str = "UPDATE notes SET body = ? WHERE title = ?";

/// Rows, files and envelopes, as `MembershipError::WouldLose` counts them.
type Counts = (u64, u64, Option<u64>);

/// Fails unless a call was refused for losing exactly `wanted`.
fn loses<T>(what: &str, result: Result<T, MembershipError>, wanted: Counts) -> Result<(), Failure> {
    match result {
        Err(MembershipError::WouldLose {
            changes,
            files,
            unread,
        }) => {
            let counts = (changes, files, unread);
            ensure!(
                counts == wanted,
                "{what} counts {counts:?} (rows, files, envelopes), not {wanted:?}"
            );
            Ok(())
        }
        Err(error) => Err(error.into()),
        Ok(_) => Err(format!("{what} was done, though it loses {wanted:?}").into()),
    }
}

async fn leave(device: &Device) -> Result<(), MembershipError> {
    let (server, files) = (&device.server, &device.files);
    let library = &device.library;
    library
        .leave(server, &device.identity, files, || device.now())
        .await
}

/// Makes the library `from` anew on the same server. A token is for one library's id, which
/// `Library::remake` does not tell beforehand, so `next` was stored as the move's to go to.
async fn remake(
    device: &Device,
    from: LibraryId,
    next: LibraryId,
    force: bool,
) -> Result<Identity, MembershipError> {
    let (server, files) = (&device.server, &device.files);
    let entitlement = device.token(next);
    let asked = Remake {
        seen: from,
        entitlement: Some(&entitlement),
        force,
    };
    let (address, identity) = (&device.address, &device.identity);
    let library = &device.library;
    library
        .remake(server, server, address, identity, files, asked, || {
            device.now()
        })
        .await
}

/// Stores the credentials of the library a remake is to make, and gives its id.
async fn next_library(device: &Device) -> Result<LibraryId, Failure> {
    let made = Credentials::for_new_library()?;
    let library = made.library_id();
    let next = Identity::new(made, device.address.clone(), Purpose::Create);
    match device.identity.store_next(&next).await {
        Ok(()) => Ok(library),
        Err(error) => Err(error),
    }
}

/// What a refused call has to leave as it was on the device: its rows, the library it syncs with
/// and the uploads that wait.
async fn here(device: &Device) -> Result<impl PartialEq + use<>, Failure> {
    let library = device.credentials().await?.library_id();
    let queued = device.library.queued_uploads(library).await?;
    Ok((device.rows().await?, library, queued))
}

/// Fails if anything but reads was asked in this phase.
fn only_read(device: &Device) -> Result<(), Failure> {
    let log = locked(&device.server.log);
    let other = log.routes().find(|r| !r.starts_with("GET ") && *r != QUERY);
    ensure!(other.is_none(), "a refused call asked for {other:?}");
    Ok(())
}

fn unchanged(before: &OnServer, now: &OnServer) -> Result<(), Failure> {
    ensure!(before == now, "the library changed on the server");
    Ok(())
}

/// A new file on the note `title`, whose row is sent and whose bytes wait to be uploaded.
async fn queue(device: &Device, title: &str, seed: u64) -> Result<(FileRef, Vec<u8>), Failure> {
    let content = Numbers(seed).bytes(LEN);
    let file = device.attach(title, content.clone()).await?;
    device.sync().await?;
    let library = device.credentials().await?.library_id();
    let queued = device.library.queued_uploads(library).await?.len();
    ensure!(queued == 1, "{}: {queued} uploads wait", device.name);
    Ok((file, content))
}

async fn holds_all(device: &Device, files: &[(FileRef, Vec<u8>)]) -> Result<(), Failure> {
    for (file, content) in files {
        device.holds(file, content).await?;
    }
    Ok(())
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    let c = Device::open("C", place).await?;
    let mut files = Vec::new();
    phases
        .run("A creates the library, B joins", async || {
            let library = a.create().await?;
            for title in ["note 1", "note 2", "note 3", "note 4"] {
                a.edit(INSERT, &[title, "by A"]).await?;
            }
            files.push(queue(&a, "note 1", 11).await?);
            a.upload(&a.server).await?;
            b.join(&a).await?;
            b.sync().await?;
            b.download_due(&b.server).await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;
    let old = b.credentials().await?;
    let library = old.library_id();
    let next = next_library(&a).await?;
    let mut before = None;
    phases
        .run("A has something to lose of each kind", async || {
            files.push(queue(&a, "note 2", 12).await?);
            files.push(queue(&b, "note 4", 13).await?);
            b.upload(&b.server).await?;
            a.edit(REWRITE, &["not sent", "note 3"]).await?;
            a.edit(INSERT, &["note 5", "not sent"]).await?;
            before = Some(b.on_server(&old).await?);
            Ok(
                "2 rows not sent, 1 upload waiting, 1 envelope of B's not read, which names a file"
                    .to_owned(),
            )
        })
        .await?;
    let mut before = before.ok_or("nothing was read")?;
    phases
        .run("A's leave and remake are refused", async || {
            let was = here(&a).await?;
            loses("A's leave", leave(&a).await, (2, 1, Some(1)))?;
            // What is not sent, and what waits to be uploaded, moves along.
            let forced = remake(&a, library, next, true).await;
            loses("A's remake", forced, (0, 0, Some(1)))?;
            let plain = remake(&a, library, next, false).await;
            ensure!(
                matches!(plain, Err(MembershipError::StillServed)),
                "A's remake without `force` ended as {plain:?}"
            );
            ensure!(here(&a).await? == was, "a refused call changed A");
            only_read(&a)?;
            Ok(
                "the leave counts 2 rows, 1 file and 1 envelope, the remake the envelope alone; \
                nothing but reads were asked"
                    .to_owned(),
            )
        })
        .await?;
    phases
        .run("A syncs, and is refused for the files", async || {
            unchanged(&before, &b.on_server(&old).await?)?;
            let synced = a.sync().await?;
            ensure!(
                synced.sent() > 0 && synced.received() > 0,
                "A's sync moved nothing: {synced:?}"
            );
            loses("A's leave", leave(&a).await, (0, 2, Some(0)))?;
            let forced = remake(&a, library, next, true).await;
            loses("A's remake", forced, (0, 1, Some(0)))?;
            Ok(
                "the leave counts the file not uploaded and the one not fetched, the remake the \
                latter"
                    .to_owned(),
            )
        })
        .await?;
    phases
        .run("A uploads, downloads and leaves", async || {
            a.upload(&a.server).await?;
            a.download_due(&a.server).await?;
            let rows = a.rows().await?;
            before = b.on_server(&old).await?;
            leave(&a).await?;
            ensure!(
                a.identity.load().await?.is_none(),
                "A still has its credentials"
            );
            ensure!(a.rows().await? == rows, "leaving changed A's rows");
            holds_all(&a, &files).await?;
            unchanged(&before, &b.on_server(&old).await?)?;
            ensure!(
                before
                    .devices
                    .iter()
                    .filter(|(_, removed)| !removed)
                    .count()
                    == 2,
                "the server lists other devices than A and B"
            );
            Ok(
                "done, with every row and file still on A, and the server not told, which goes on \
                listing A"
                    .to_owned(),
            )
        })
        .await?;

    let next = next_library(&b).await?;
    phases
        .run("B's remake is refused until it has all", async || {
            let was = here(&b).await?;
            loses(
                "B's remake",
                remake(&b, library, next, true).await,
                (0, 1, Some(1)),
            )?;
            ensure!(here(&b).await? == was, "a refused call changed B");
            only_read(&b)?;
            b.sync().await?;
            loses(
                "B's remake",
                remake(&b, library, next, true).await,
                (0, 1, Some(0)),
            )?;
            b.download_due(&b.server).await?;
            ensure!(b.rows().await? == a.rows().await?, "A and B differ");
            Ok(
                "for A's last envelope and A's file, whose row it has, and then for the file alone"
                    .to_owned(),
            )
        })
        .await?;
    phases
        .run("B remakes with work not sent", async || {
            files.push(queue(&b, "note 5", 14).await?);
            b.edit(REWRITE, &["moved unsent", "note 3"]).await?;
            loses("B's leave", leave(&b).await, (1, 1, Some(0)))?;
            before = b.on_server(&old).await?;
            let made = remake(&b, library, next, true).await?;
            ensure!(
                made.credentials.library_id() == next && b.credentials().await?.library_id() == next,
                "B is on another library than the one made"
            );
            unchanged(&before, &b.on_server(&old).await?)?;
            b.sync().await?;
            b.upload_due(&b.server).await?;
            Ok(format!(
                "a leave would lose 1 row and 1 file, the remake loses nothing and is done; library {}",
                next.to_hex()
            ))
        })
        .await?;
    phases
        .run("C joins the new library", async || {
            c.join(&b).await?;
            c.sync().await?;
            c.download_due(&c.server).await?;
            ensure!(c.rows().await? == b.rows().await?, "B and C differ");
            ensure!(
                c.body("note 3").await? == "moved unsent",
                "what B had not sent is missing"
            );
            holds_all(&c, &files).await?;
            Ok("with every row, B's unsent edit too, and all 4 files".to_owned())
        })
        .await
}
