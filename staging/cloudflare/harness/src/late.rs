//! A file whose row arrives before its upload is finished: how long after the upload the other
//! device holds it, when it asks again at the times the client keeps.

use std::cell::Cell;
use std::time::{Duration, Instant};

use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::{FileStatus, TransferReport};
use sqlx::Connection;

use crate::Failure;
use crate::count::locked;
use crate::device::{Device, Numbers, Place, ensure};
use crate::phases::Phases;

/// Seconds from the row's sync to the start of the file's upload.
const DELAYS: [u64; 2] = [5, 40];
const REPEATS: usize = 3;
/// One chunk.
const LEN: usize = 300_000;
/// The seconds that `download` documents between two tries for a file that is not on the server.
/// No report says when the next one is due, so an application has to know them.
const WAITS: [u64; 4] = [15, 60, 240, 960];
/// The first wait before `3ab8bf3`.
const OLD_WAIT: Duration = Duration::from_secs(3_600);

const INSERT: &str = "INSERT INTO notes (title, body) VALUES (?, 'with a file')";

/// A run of `download`, whatever came of it.
async fn ask(device: &Device) -> Result<TransferReport, Failure> {
    let credentials = device.credentials().await?;
    let (server, files, now) = (&device.server, &device.files, || device.now());
    let library = &device.library;
    Ok(library
        .download(server, &credentials, files, now, 10)
        .await?)
}

/// Asks for one file, whatever its backoff.
async fn fetch(device: &Device, file: FileRef) -> Result<FileStatus, Failure> {
    let credentials = device.credentials().await?;
    let (server, files, now) = (&device.server, &device.files, || device.now());
    let library = &device.library;
    Ok(library
        .fetch(server, &credentials, files, now, file)
        .await?)
}

/// The time at which the client will ask for the one file it set aside, in unix seconds. Read from
/// its own table, since nothing it offers tells.
async fn due(device: &Device) -> Result<u64, Failure> {
    let mut db = device.library.connect().await?;
    let due: i64 =
        sqlx::query_scalar("SELECT retry_at FROM fongo_client_downloads WHERE retry_at > 0")
            .fetch_one(&mut db)
            .await?;
    db.close().await?;
    Ok(due.try_into()?)
}

fn asked(device: &Device) -> u64 {
    locked(&device.server.log).asked_by(device.name)
}

/// A new note with a file on `a`, its row sent and its file not.
async fn row_first(a: &Device, title: &str, content: &[u8]) -> Result<FileRef, Failure> {
    a.edit(INSERT, &[title]).await?;
    let file = a.attach(title, content.to_vec()).await?;
    a.sync().await?;
    Ok(file)
}

/// One file, uploaded `delay` seconds after its row. Gives the seconds from the end of the upload
/// until B held it.
async fn once(a: &Device, b: &Device, delay: u64, n: usize) -> Result<(f64, String), Failure> {
    let content = Numbers(delay * 10 + n as u64).bytes(LEN);
    let file = row_first(a, &format!("{delay} s, {n}"), &content).await?;
    let begun = Instant::now();
    let uploaded = Cell::new(None);
    let sender = async {
        tokio::time::sleep(Duration::from_secs(delay)).await;
        a.upload(&a.server).await?;
        uploaded.set(Some(Instant::now()));
        Ok::<_, Failure>(())
    };
    let receiver = async {
        b.sync().await?;
        let before = asked(b);
        let (mut refused, mut kept) = (Vec::new(), Vec::new());
        loop {
            let report = ask(b).await?;
            if report.done == 1 {
                return Ok::<_, Failure>((Instant::now(), refused, kept, asked(b) - before));
            }
            ensure!(
                (report.done, report.parked, report.waiting) == (0, 1, 0),
                "B: the download ended as {report:?}"
            );
            let wait = *WAITS.get(refused.len()).ok_or("B asked too often")?;
            refused.push(Instant::now());
            kept.push(due(b).await?.saturating_sub(b.now()));
            tokio::time::sleep(Duration::from_secs(wait)).await;
        }
    };
    let ((), (held, refused, kept, requests)) = tokio::try_join!(sender, receiver)?;
    b.holds(&file, &content).await?;
    let uploaded = uploaded.get().ok_or("B held the file before it was sent")?;
    let first = *refused
        .first()
        .ok_or("B was not refused, though it asked first")?;
    let late = held.duration_since(uploaded).as_secs_f64();
    Ok((
        late,
        format!(
            "uploaded {:.1} s after its row, held {late:.1} s after that; B was refused {} times, \
             the waits its client kept were {kept:?} s, {requests} requests to download; with a \
             first wait of an hour it would have been {:.0} s",
            uploaded.duration_since(begun).as_secs_f64(),
            refused.len(),
            (first + OLD_WAIT).duration_since(uploaded).as_secs_f64()
        ),
    ))
}

/// B asks again 15 seconds after each run that set a file aside, which is all the README tells an
/// application to do, and stops after a run that set none aside. The file is uploaded 40 seconds
/// after its row, so past the second try.
async fn by_the_reports(a: &Device, b: &Device) -> Result<String, Failure> {
    let content = Numbers(8).bytes(LEN);
    let file = row_first(a, "by the reports", &content).await?;
    let begun = Instant::now();
    let since = || begun.elapsed().as_secs_f64();
    let sender = async {
        tokio::time::sleep(Duration::from_secs(40)).await;
        a.upload(&a.server).await?;
        Ok::<_, Failure>(since())
    };
    let receiver = async {
        b.sync().await?;
        let before = asked(b);
        let mut runs = Vec::new();
        loop {
            let report = ask(b).await?;
            runs.push(format!("{} at {:.0} s", report.parked, since()));
            if report.parked == 0 {
                let held = report.done == 1;
                return Ok((runs, held, asked(b) - before, since()));
            }
            tokio::time::sleep(Duration::from_secs(WAITS[0])).await;
        }
    };
    let (uploaded, (runs, held, requests, stopped)) = tokio::try_join!(sender, receiver)?;
    if !held {
        let due = due(b).await?.saturating_sub(b.now());
        tokio::time::sleep(Duration::from_secs(due + 1)).await;
        let report = ask(b).await?;
        ensure!(
            report.done == 1,
            "B: the download ended as {report:?} once it was due"
        );
    }
    b.holds(&file, &content).await?;
    Ok(format!(
        "runs that set aside {}, {requests} requests; B {} when it stopped asking {stopped:.0} s after \
         the row, and the upload ended after {uploaded:.1} s{}",
        runs.join(", "),
        if held { "held the file" } else { "had no file" },
        if held {
            ""
        } else {
            "; it came with the next run once it was due"
        }
    ))
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    phases
        .run("A creates the library, B joins", async || {
            let library = a.create().await?;
            b.join(&a).await?;
            b.sync().await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;

    let mut all = Vec::new();
    for delay in DELAYS {
        let mut lates = Vec::new();
        for n in 1..=REPEATS {
            phases
                .run(&format!("upload {delay} s late, {n}"), async || {
                    let (late, told) = once(&a, &b, delay, n).await?;
                    lates.push(late);
                    Ok(told)
                })
                .await?;
        }
        lates.sort_by(f64::total_cmp);
        all.push((delay, lates));
    }

    phases
        .run(
            "upload 40 s late, B asks by the reports alone",
            async || by_the_reports(&a, &b).await,
        )
        .await?;

    let content = Numbers(9).bytes(LEN);
    let mut file = None;
    phases
        .run("what asking costs before it is due", async || {
            file = Some(row_first(&a, "polled", &content).await?);
            b.sync().await?;
            let mut costs = Vec::new();
            for n in 0..4 {
                let before = asked(&b);
                let report = ask(&b).await?;
                ensure!(
                    (report.done, report.parked) == (0, usize::from(n == 0)),
                    "B: the download ended as {report:?}"
                );
                costs.push(asked(&b) - before);
            }
            Ok(format!(
                "`download` when refused: {} requests; three times more at once, with nothing due: {:?}",
                costs[0],
                &costs[1..]
            ))
        })
        .await?;
    phases
        .run("`fetch`, which does not wait", async || {
            let file = file.ok_or("no file")?;
            let before = asked(&b);
            let status = fetch(&b, file).await?;
            let refused = asked(&b) - before;
            ensure!(
                matches!(
                    status,
                    FileStatus::ToDownload {
                        refused: Some(_),
                        ..
                    }
                ),
                "B: `fetch` answered {status:?} before the upload"
            );
            a.upload(&a.server).await?;
            let (before, begun) = (asked(&b), Instant::now());
            fetch(&b, file).await?;
            let took = begun.elapsed().as_secs_f64();
            b.holds(&file, &content).await?;
            Ok(format!(
                "refused: {refused} requests; once the file was there it came at once, in {} requests \
                 and {took:.1} s",
                asked(&b) - before
            ))
        })
        .await?;

    println!();
    for (delay, lates) in &all {
        let lates: Vec<_> = lates.iter().map(|late| format!("{late:.1}")).collect();
        println!(
            "upload {delay} s late: held {} s after its end",
            lates.join(", ")
        );
    }
    Ok(())
}
