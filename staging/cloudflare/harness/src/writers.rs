//! Five devices that write and sync at once for three minutes, and what the server makes of it.

use std::time::{Duration, Instant};

use fongo_sync_app::SyncError;
use fongo_sync_client::Error;

use crate::Failure;
use crate::count::{APPEND, locked};
use crate::device::{Device, Place, Writer, ensure, settle};
use crate::phases::Phases;

const FOR: Duration = Duration::from_secs(180);
/// The longest a device waits between two syncs, and the shortest.
const REST_MS: u64 = 2_000;
const LEAST_MS: u64 = 250;

#[derive(Debug, Default)]
struct Wrote {
    edits: u64,
    syncs: u64,
    sent: usize,
    received: usize,
    conflicts: usize,
    /// Syncs that got no answer, or were refused for a while. The next one goes on.
    failed: Vec<String>,
}

/// Edits and syncs over and over, one to three edits a time.
async fn write(device: &Device, seed: u64) -> Result<Wrote, Failure> {
    let (mut writer, mut wrote) = (Writer::new(seed), Wrote::default());
    let begun = Instant::now();
    while begun.elapsed() < FOR {
        for _ in 0..1 + writer.numbers.next() % 3 {
            writer.edit(device).await?;
        }
        wrote.syncs += 1;
        match device.sync().await {
            Ok(synced) => {
                wrote.sent += synced.sent();
                wrote.received += synced.received();
                let rounds = synced.rounds.iter();
                wrote.conflicts += rounds
                    .map(|round| round.report.applied.conflicts.len())
                    .sum::<usize>();
            }
            Err(SyncError::Client(error))
                if matches!(error, Error::Transport(_)) || error.is_temporary() =>
            {
                wrote.failed.push(format!("{}: {error}", device.name));
            }
            Err(error) => return Err(format!("{}: {error}", device.name).into()),
        }
        let rest = LEAST_MS + writer.numbers.next() % (REST_MS - LEAST_MS);
        tokio::time::sleep(Duration::from_millis(rest)).await;
    }
    wrote.edits = writer.edits;
    Ok(wrote)
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    let c = Device::open("C", place).await?;
    let d = Device::open("D", place).await?;
    let e = Device::open("E", place).await?;
    let all = [&a, &b, &c, &d, &e];

    phases
        .run("A creates the library, four join", async || {
            let library = a.create().await?;
            for device in &all[1..] {
                device.join(&a).await?;
            }
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;

    let mut appended = 0;
    phases
        .run("five write at once for three minutes", async || {
            let wrote = tokio::try_join!(
                write(&a, 11),
                write(&b, 12),
                write(&c, 13),
                write(&d, 14),
                write(&e, 15),
            )?;
            let wrote = [wrote.0, wrote.1, wrote.2, wrote.3, wrote.4];
            for failed in wrote.iter().flat_map(|w| &w.failed) {
                println!("a sync failed, and the next went on: {failed}");
            }
            let sum = |of: fn(&Wrote) -> usize| wrote.iter().map(of).sum::<usize>();
            let appends = locked(&place.log).of(APPEND);
            appended = appends.statuses.get("2xx").copied().unwrap_or(0);
            Ok(format!(
                "{} edits, {} syncs of which {} failed, {} changes sent and {} received, {} \
                 conflicts told; {} appends of which {} were not taken",
                sum(|w| w.edits as usize),
                sum(|w| w.syncs as usize),
                sum(|w| w.failed.len()),
                sum(|w| w.sent),
                sum(|w| w.received),
                sum(|w| w.conflicts),
                appends.requests,
                appends.requests - appended
            ))
        })
        .await?;

    phases
        .run("all five until nothing is left to do", async || {
            let syncs = settle(&all).await?;
            let head = a.sync().await?.last().map_or(0, |report| report.head);
            appended += locked(&place.log).of(APPEND).requests;
            // An append sent again would be counted here and not in the log.
            ensure!(
                head == appended,
                "{appended} appends made a log of {head} envelopes"
            );
            let rows = a.rows().await?;
            Ok(format!(
                "{syncs} syncs; a log of {head} envelopes, one for each append; the same {} \
                 folders and {} notes on all",
                rows.folders.len(),
                rows.notes.len()
            ))
        })
        .await
}
