//! A log of several pages: read by a device that was away while it grew, and by one that joins.

use crate::Failure;
use crate::count::{READ_LOG, locked};
use crate::device::{Device, Numbers, Place, ensure, settle};
use crate::phases::Phases;

/// Envelopes A sends while B is away.
const AWAY: u64 = 99;
/// Envelopes a page holds, and the bytes of envelopes, as `LIMITS` in `src/wire.js` has them.
const PAGE: u64 = 32;
const PAGE_BYTES: usize = 4 << 20;
/// Envelopes so long that a page ends for its bytes, and the length of the text in each.
const LONG: usize = 6;
const LONG_TEXT: usize = 900_000;

const INSERT: &str = "INSERT INTO notes (title, body) VALUES (?, ?)";

/// Syncs a device, and gives the changes it received and the pages it read for them.
async fn read(device: &Device) -> Result<(usize, u64), Failure> {
    let pages = || locked(&device.server.log).of(READ_LOG).requests;
    let before = pages();
    let received = device.sync().await?.received();
    Ok((received, pages() - before))
}

pub async fn scenario(phases: &mut Phases, place: &Place) -> Result<(), Failure> {
    let mut numbers = Numbers(2);
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    let c = Device::open("C", place).await?;

    phases
        .run("A creates the library, B joins", async || {
            let library = a.create().await?;
            a.edit(INSERT, &["note 000", "the first"]).await?;
            a.sync().await?;
            b.join(&a).await?;
            b.sync().await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;

    phases
        .run("A sends 99 envelopes while B is away", async || {
            for i in 1..=AWAY {
                let (title, body) = (format!("note {i:03}"), numbers.text(30));
                a.edit(INSERT, &[&title, &body]).await?;
                a.sync().await?;
            }
            Ok("one sync each".to_owned())
        })
        .await?;

    b.edit(INSERT, &["note by B", "written while it was away"])
        .await?;
    phases
        .run("B is back and reads them", async || {
            let (received, pages) = read(&b).await?;
            ensure!(
                pages == AWAY.div_ceil(PAGE),
                "B read {AWAY} envelopes in {pages} pages"
            );
            Ok(format!("{received} changes in {pages} pages"))
        })
        .await?;
    phases
        .run("C joins and reads the whole log", async || {
            c.join(&a).await?;
            let (received, pages) = read(&c).await?;
            ensure!(
                pages == (AWAY + 2).div_ceil(PAGE),
                "C read the log in {pages} pages"
            );
            Ok(format!("{received} changes in {pages} pages"))
        })
        .await?;
    phases
        .run("all three until nothing is left to do", async || {
            let syncs = settle(&[&a, &b, &c]).await?;
            Ok(format!("{syncs} syncs, the same rows on all"))
        })
        .await?;

    phases
        .run("A sends 6 envelopes of 0.9 MB", async || {
            for i in 0..LONG {
                let mut body = numbers.text(LONG_TEXT / 5);
                body.truncate(LONG_TEXT);
                a.edit(INSERT, &[&format!("long {i}"), &body]).await?;
                a.sync().await?;
            }
            Ok("one sync each".to_owned())
        })
        .await?;
    phases
        .run("B reads them", async || {
            let (received, pages) = read(&b).await?;
            let wanted = LONG.div_ceil(PAGE_BYTES / LONG_TEXT) as u64;
            ensure!(
                pages == wanted,
                "B read {LONG} long envelopes in {pages} pages"
            );
            Ok(format!("{received} changes in {pages} pages"))
        })
        .await?;
    phases
        .run("all three until nothing is left to do, again", async || {
            let syncs = settle(&[&a, &b, &c]).await?;
            Ok(format!("{syncs} syncs, the same rows on all"))
        })
        .await
}
