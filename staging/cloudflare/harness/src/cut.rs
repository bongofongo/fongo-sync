//! A file whose upload and download are broken off again and again, and go on where they were.

use std::sync::{Mutex, PoisonError};

use fongo_sync_app::SyncError;
use fongo_sync_client::{Error, Request, Response, TransferReport, Transport, TransportError};
use fongo_sync_http::HttpTransport;

use crate::Failure;
use crate::count::{Counted, READ_CHUNK, SEND_CHUNK, locked};
use crate::device::{Device, Numbers, Place, ensure};
use crate::phases::Phases;
use crate::relay::{Relay, Way};

/// Four chunks: three full, one of 2 MiB.
const LEN: usize = 14 << 20;
const CHUNKS: u64 = 4;

#[derive(Debug, Clone, Copy)]
enum How {
    /// The connection breaks once so many bytes of the request, or of its answer, have passed.
    Broken(Way, u64),
    /// The server does what it was asked, and its answer is lost.
    Unanswered,
}

/// What goes wrong with the next request whose path ends so.
#[derive(Debug, Clone, Copy)]
struct Mishap(&'static str, How);

/// A transport on which one thing goes wrong.
struct Faulty<'a> {
    inner: HttpTransport,
    relay: &'a Relay,
    next: Mutex<Option<Mishap>>,
}

impl Transport for Faulty<'_> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let mishap = self
            .next
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take_if(|Mishap(ending, _)| request.target.ends_with(*ending));
        match mishap {
            None => self.inner.send(request).await,
            Some(Mishap(_, How::Broken(way, bytes))) => {
                self.relay.cut_after(way, bytes);
                self.inner.send(request).await
            }
            Some(Mishap(_, How::Unanswered)) => {
                self.inner.send(request).await?;
                Err(TransportError::new("the answer was lost on purpose"))
            }
        }
    }
}

/// `n` in MB of a million bytes.
fn mb(n: u64) -> String {
    format!("{:.2} MB", n as f64 / 1e6)
}

/// Runs `transfer` once for each mishap, which has to end it, and once more, which has to finish it.
/// Gives the bytes that passed on the wire up and down in all, and the requests for chunks.
async fn persevere(
    phases: &mut Phases,
    device: &Device,
    relay: &Relay,
    (what, route): (&str, &str),
    mishaps: &[(&str, Mishap)],
    transfer: impl AsyncFn(
        &Counted<Faulty<'_>>,
    ) -> Result<TransferReport, Box<dyn std::error::Error + Send + Sync>>,
) -> Result<(u64, u64, u64), Failure> {
    let server = Counted {
        device: device.name,
        inner: Faulty {
            inner: device.server.inner.clone(),
            relay,
            next: Mutex::new(None),
        },
        log: device.server.log.clone(),
    };
    let start = relay.passed();
    let mut chunks = 0;
    for (name, mishap) in mishaps {
        *server
            .inner
            .next
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(*mishap);
        let before = relay.passed();
        phases
            .run(&format!("{what}, {name}"), async || {
                let ended = transfer(&server).await;
                chunks += locked(&server.log).of(route).requests;
                let Err(error) = ended else {
                    return Err("nothing went wrong, though something was to".into());
                };
                match error.downcast_ref::<SyncError>() {
                    Some(SyncError::Client(Error::Transport(_))) if !relay.take_cut() => {}
                    _ => return Err(error),
                }
                let (up, down) = relay.passed();
                Ok(format!(
                    "failed with \"{error}\"; {} up and {} down on the wire",
                    mb(up - before.0),
                    mb(down - before.1)
                ))
            })
            .await?;
    }
    let before = relay.passed();
    phases
        .run(&format!("{what}, to its end"), async || {
            transfer(&server).await?;
            chunks += locked(&server.log).of(route).requests;
            let (up, down) = relay.passed();
            Ok(format!(
                "done; {} up and {} down on the wire",
                mb(up - before.0),
                mb(down - before.1)
            ))
        })
        .await?;
    let (up, down) = relay.passed();
    Ok((up - start.0, down - start.1, chunks))
}

pub async fn scenario(phases: &mut Phases, place: &Place, relay: &Relay) -> Result<(), Failure> {
    let a = Device::open("A", place).await?;
    let b = Device::open("B", place).await?;
    let content = Numbers(3).bytes(LEN);
    phases
        .run("A creates the library, B joins", async || {
            let library = a.create().await?;
            a.edit("INSERT INTO notes (title) VALUES (?)", &["note"])
                .await?;
            a.sync().await?;
            b.join(&a).await?;
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;
    ensure!(
        relay.passed().0 > 0,
        "the requests do not pass through the relay"
    );
    let file = a.attach("note", content.clone()).await?;
    a.sync().await?;

    let (up, _, sent) = persevere(
        phases,
        &a,
        relay,
        ("upload", SEND_CHUNK),
        &[
            (
                "cut 1 MB into chunk 0",
                Mishap("/chunks/0", How::Broken(Way::Up, 1_000_000)),
            ),
            (
                "cut 2 MB into chunk 1",
                Mishap("/chunks/1", How::Broken(Way::Up, 2_000_000)),
            ),
            (
                "cut 4.15 MB into chunk 2",
                Mishap("/chunks/2", How::Broken(Way::Up, 4_150_000)),
            ),
            (
                "chunk 3's answer lost",
                Mishap("/chunks/3", How::Unanswered),
            ),
            (
                "the completion's answer lost",
                Mishap("/complete", How::Unanswered),
            ),
        ],
        async |server| a.upload(server).await,
    )
    .await?;
    // Those cut are sent again, and the one stored whose answer was lost is not.
    ensure!(sent == CHUNKS + 3, "{sent} chunks were sent");

    b.sync().await?;
    let (_, down, read) = persevere(
        phases,
        &b,
        relay,
        ("download", READ_CHUNK),
        &[
            (
                "cut 1 MB into chunk 0",
                Mishap("/chunks/0", How::Broken(Way::Down, 1_000_000)),
            ),
            (
                "cut 2 MB into chunk 1",
                Mishap("/chunks/1", How::Broken(Way::Down, 2_000_000)),
            ),
            (
                "cut 4.15 MB into chunk 2",
                Mishap("/chunks/2", How::Broken(Way::Down, 4_150_000)),
            ),
            (
                "chunk 3 lost once received",
                Mishap("/chunks/3", How::Unanswered),
            ),
        ],
        async |server| b.download(server).await,
    )
    .await?;
    ensure!(read == CHUNKS + 4, "{read} chunks were asked for");
    b.holds(&file, &content).await?;
    println!(
        "\nB holds the same {LEN} bytes as A. On the wire {} went up for the upload and {} came \
         down for the download, everything beside the file's bytes included.",
        mb(up),
        mb(down)
    );
    Ok(())
}
