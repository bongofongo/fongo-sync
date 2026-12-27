//! Devices of one library syncing through the server, each with a database, a file store and a
//! connection of its own, by way of `fongo-sync-app` as an application would. Counts what each
//! phase asks of the server, and stops at the first thing that is not as it should be.

use fongo_sync_app::SyncError;
use fongo_sync_client::{Removal, Standing, remove_device};
use sqlx::Connection;

use crate::Failure;
use crate::device::{Device, Numbers, Place, ensure, idle, same_rows, settle};
use crate::phases::Phases;

const FOLDERS: usize = 10;
const NOTES: usize = 190;
/// Two chunks: one full, one of 2 MiB.
const FILE_LEN: usize = 6 << 20;

async fn fill(device: &Device, numbers: &mut Numbers) -> Result<(), Failure> {
    let mut db = device.library.connect().await?;
    let mut tx = db.begin().await?;
    for i in 1..=FOLDERS {
        sqlx::query("INSERT INTO folders (id, name) VALUES (?, ?)")
            .bind(i as i64)
            .bind(format!("folder {i:02}"))
            .execute(&mut *tx)
            .await?;
    }
    for i in 1..=NOTES {
        sqlx::query("INSERT INTO notes (title, body, folder) VALUES (?, ?, ?)")
            .bind(format!("note {i:03}"))
            .bind(numbers.text(30))
            .bind((i % FOLDERS + 1) as i64)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    db.close().await?;
    Ok(())
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let mut numbers = Numbers(1);
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;

    phases
        .run("a. A creates the library", async || {
            let library = a.create().await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;

    fill(&a, &mut numbers).await?;
    phases
        .run("a. A sends 200 rows", async || {
            let sent = a.sync().await?.sent();
            Ok(format!("{sent} changes sent"))
        })
        .await?;

    phases
        .run("b. B joins and receives them", async || {
            b.join(&a).await?;
            let received = b.sync().await?.received();
            let rows = [a.rows().await?, b.rows().await?];
            same_rows(&[&a, &b], &rows)?;
            let held = (rows[1].folders.len(), rows[1].notes.len());
            ensure!(held == (FOLDERS, NOTES), "B holds {held:?} rows");
            Ok(format!(
                "{received} changes received, the same rows on both"
            ))
        })
        .await?;

    phases
        .run("b. B idle, the 200 rows last in the log", async || {
            idle(&b).await
        })
        .await?;

    // Note 011: different fields. Notes 012 and 013: the same field, edited last on B and on A.
    let body = "UPDATE notes SET body = ? WHERE title = ?";
    a.edit(body, &["011 by A", "note 011"]).await?;
    a.edit(body, &["012 by A", "note 012"]).await?;
    a.date_edits().await?;
    let title = "UPDATE notes SET title = ? WHERE title = ?";
    b.edit(title, &["note 011 renamed", "note 011"]).await?;
    b.edit(body, &["012 by B", "note 012"]).await?;
    b.edit(body, &["013 by B", "note 013"]).await?;
    b.date_edits().await?;
    a.edit(body, &["013 by A", "note 013"]).await?;
    a.date_edits().await?;
    phases
        .run("c. concurrent edits on A and B", async || {
            a.sync().await?;
            let second = b.sync().await?;
            // B's envelope lands later, so B is the one told, of the edit it won and the one it
            // lost.
            let mut told: Vec<_> = second
                .rounds
                .iter()
                .flat_map(|round| &round.report.applied.conflicts)
                .map(|c| (c.field.as_str(), c.remote_won))
                .collect();
            told.sort_unstable();
            ensure!(
                told == [("body", false), ("body", true)],
                "B was told of the conflicts {told:?}"
            );
            let syncs = 2 + settle(&[&a, &b]).await?;
            for device in [&a, &b] {
                for (title, wanted) in [
                    ("note 011 renamed", "011 by A"),
                    ("note 012", "012 by B"),
                    ("note 013", "013 by A"),
                ] {
                    let held = device.body(title).await?;
                    ensure!(held == wanted, "{}: `{title}` holds `{held}`", device.name);
                }
            }
            Ok(format!("{syncs} syncs, both edits or the later one kept"))
        })
        .await?;

    let content = numbers.bytes(FILE_LEN);
    let file = a.attach("note 001", content.clone()).await?;
    phases
        .run("d. A sends a file's reference", async || {
            let sent = a.sync().await?.sent();
            Ok(format!("{sent} change sent"))
        })
        .await?;
    phases
        .run("d. A uploads its 6 MiB", async || {
            a.upload(&a.server).await?;
            Ok("uploaded".to_owned())
        })
        .await?;
    phases
        .run("d. B syncs and downloads it", async || {
            b.sync().await?;
            b.download(&b.server).await?;
            b.holds(&file, &content).await?;
            Ok("the same bytes".to_owned())
        })
        .await?;

    let deleted: Vec<String> = (101..=120).map(|i| format!("note {i:03}")).collect();
    b.edit(
        "DELETE FROM notes WHERE title BETWEEN ? AND ?",
        &[&deleted[0], &deleted[deleted.len() - 1]],
    )
    .await?;
    b.edit("DELETE FROM folders WHERE name = ?", &["folder 10"])
        .await?;
    phases
        .run("e. B deletes 20 notes and a folder", async || {
            let syncs = settle(&[&b, &a]).await?;
            let held = a.rows().await?;
            ensure!(
                !deleted.iter().any(|title| held.notes.contains_key(title))
                    && !held.folders.iter().any(|name| name == "folder 10"),
                "A still holds what B deleted"
            );
            let left = (held.folders.len(), held.notes.len());
            ensure!(
                left == (FOLDERS - 1, NOTES - deleted.len()),
                "A holds {left:?} rows after the deletions"
            );
            Ok(format!("{syncs} syncs, gone on A"))
        })
        .await?;

    phases.run("f. A idle", async || idle(&a).await).await?;
    phases.run("f. B idle", async || idle(&b).await).await?;

    let c = Device::open("C", place).await?;
    phases
        .run("g. C joins and receives all rows", async || {
            c.join(&a).await?;
            let received = c.sync().await?.received();
            same_rows(&[&a, &c], &[a.rows().await?, c.rows().await?])?;
            Ok(format!("{received} changes received, the same rows as A"))
        })
        .await?;
    phases
        .run("g. C downloads the file", async || {
            c.download(&c.server).await?;
            c.holds(&file, &content).await?;
            Ok("the same bytes".to_owned())
        })
        .await?;

    phases
        .run("h. A removes C", async || {
            let removed = c.credentials().await?.device_id();
            let credentials = a.credentials().await?;
            let removal = remove_device(&a.server, &credentials, removed, || a.now()).await?;
            let Removal::Removed(list) = removal else {
                return Err(format!("the removal ended as {removal:?}").into());
            };
            let listed = list.devices.iter().filter(|d| !d.removed).count();
            ensure!(listed == 2, "{listed} devices are listed as not removed");
            Ok("two devices left".to_owned())
        })
        .await?;
    phases
        .run("h. C syncs and is refused", async || match c.sync().await {
            Err(SyncError::Client(error)) if error.standing() == Some(Standing::DeviceRemoved) => {
                Ok("refused as removed".to_owned())
            }
            Err(error) => Err(error.into()),
            Ok(_) => Err("a removed device could still sync".into()),
        })
        .await
}
