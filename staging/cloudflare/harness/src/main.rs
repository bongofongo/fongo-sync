//! Runs the conformance suite against the staging test server, or prints a token that lets an
//! application create one library there.
//!
//! ```text
//! fongo-sync-staging-check                  run the suite
//! fongo-sync-staging-check sync             sync real devices with each other, and count it
//! fongo-sync-staging-check pages            read a log of several pages
//! fongo-sync-staging-check cut              break transfers off, and go on with them
//! fongo-sync-staging-check writers          five devices that write at once for three minutes
//! fongo-sync-staging-check scheduled        three devices that sync when the scheduler says so
//! fongo-sync-staging-check soak [<minutes> [<devices> [<seed>]]]
//!                                           devices that edit at random, files too, and then agree
//! fongo-sync-staging-check lost <program>   what is left once R2 has lost an object
//! fongo-sync-staging-check late             files uploaded some time after their rows
//! fongo-sync-staging-check refuse           a leave and a move that would lose something
//! fongo-sync-staging-check rebuild          the files of a device that is rebuilt from the server
//! fongo-sync-staging-check expiry           tokens that have run out
//! fongo-sync-staging-check ended <library>  whether that library's time is up
//! fongo-sync-staging-check token <library>  a token for that library id, good for an hour
//! ```
//!
//! The scenarios print what each phase asked of the server. README.md says what each does.
//!
//! It reads `FONGO_STAGING_CREATE_KEY` (64 hex digits, the server's `STAGING_CREATE_KEY`) and,
//! except for a token, `FONGO_STAGING_URL`. It never prints the key, and runs only against a server
//! that says it is the test server. Requests are stamped with the server's time, as far as its
//! `Date` header tells it, so that this computer's clock decides no check.

mod count;
mod cut;
mod device;
mod expiry;
mod late;
mod lost;
mod pages;
mod phases;
mod rebuild;
mod refuse;
mod relay;
mod scheduled;
mod soak;
mod sync;
mod writers;

use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::protocol::api::CAPABILITIES_PATH;
use fongo_sync_client::{Method, Request, Transport, clock_offset};
use fongo_sync_http::{HttpTransport, Origin};
use fongo_sync_testkit::conformance::{Options, check};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use device::Place;
use phases::Phases;
use relay::Relay;

/// Has to match `TOKEN_LABEL` in `src/auth.js`.
const TOKEN_LABEL: &[u8] = b"fongo-sync/staging-test/v1/create\0";
/// Has to be at most `MAX_TOKEN_SECS` in `src/auth.js`.
const TOKEN_SECS: u64 = 3600;
const ENVIRONMENT_HEADER: &str = "x-fongo-environment";
const ENVIRONMENT: &str = "staging-test";
/// Names where the server keeps bodies, so that a report says which deployment it is of.
const BODY_STORE_HEADER: &str = "x-fongo-body-store";

/// Seconds this computer's clock may be off before the harness says that it should be set. The
/// offset is read to within a second or two.
const CLOCK_WARNING_SECS: u64 = 5;

type Failure = Box<dyn std::error::Error + Send + Sync>;

fn local_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The server's time, as this computer's clock and its offset from the server's give it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Clock {
    /// This computer's clock less the server's, in seconds.
    offset: i64,
}

impl Clock {
    /// Asks the server for the time once, and prints what it found. Without a `Date` header in the
    /// answer this computer's clock has to do.
    async fn read(
        server: &impl Transport,
        local: impl Fn() -> u64 + Sync,
    ) -> Result<Self, Failure> {
        let Some(offset) = clock_offset(server, local).await? else {
            println!("clock: the server sent no Date header, so this computer's clock is used");
            return Ok(Clock { offset: 0 });
        };
        println!("clock: this computer's less the server's is {offset} s");
        if offset.unsigned_abs() > CLOCK_WARNING_SECS {
            eprintln!(
                "warning: this computer's clock is off by {offset} s; requests are stamped with the \
                 server's time instead"
            );
        }
        Ok(Clock { offset })
    }

    fn at(self, local: u64) -> u64 {
        local.saturating_add_signed(self.offset.saturating_neg())
    }

    fn now(self) -> u64 {
        self.at(local_now())
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn create_key() -> Result<[u8; 32], Failure> {
    let wanted = "FONGO_STAGING_CREATE_KEY has to be set to 64 hex digits";
    let text = std::env::var("FONGO_STAGING_CREATE_KEY").map_err(|_| wanted)?;
    let text = text.trim();
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(wanted.into());
    }
    let mut key = [0; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16)?;
    }
    Ok(key)
}

/// A token that lets whoever holds it create `library`, until `expires` in unix seconds.
fn token(key: &[u8; 32], library: LibraryId, expires: u64) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    mac.update(TOKEN_LABEL);
    mac.update(&library.0);
    mac.update(&expires.to_be_bytes());
    format!("{expires}.{}", hex(&mac.finalize().into_bytes()))
}

/// Where the server keeps bodies. Refuses any server that does not say it is the test server: the
/// suite leaves libraries behind.
async fn require_test_server(server: &impl Transport) -> Result<String, Failure> {
    let request = Request {
        method: Method::Get,
        target: CAPABILITIES_PATH.to_owned(),
        headers: Vec::new(),
        body: Vec::new(),
    };
    let answer = server.send(request).await?;
    let header = |wanted: &str| {
        let mut headers = answer.headers.iter();
        let found = headers.find(|(name, _)| name.eq_ignore_ascii_case(wanted));
        found.map(|(_, value)| value.as_str())
    };
    if header(ENVIRONMENT_HEADER) == Some(ENVIRONMENT) {
        return Ok(header(BODY_STORE_HEADER).unwrap_or("not said").to_owned());
    }
    Err(format!(
        "refusing to run: the server answered status {} without `{ENVIRONMENT_HEADER}: \
         {ENVIRONMENT}`, so it is not the staging test server",
        answer.status
    )
    .into())
}

/// The server `FONGO_STAGING_URL` names, once it has said that it is the test server, and its time.
async fn test_server() -> Result<(HttpTransport, Clock), Failure> {
    test_server_at(&server_url()?).await
}

fn server_url() -> Result<String, Failure> {
    Ok(std::env::var("FONGO_STAGING_URL").map_err(|_| "FONGO_STAGING_URL has to be set")?)
}

async fn test_server_at(url: &str) -> Result<(HttpTransport, Clock), Failure> {
    let server = HttpTransport::new(Origin::parse(url)?)?;
    println!("bodies kept in: {}", require_test_server(&server).await?);
    let clock = Clock::read(&server, local_now).await?;
    Ok((server, clock))
}

async fn suite() -> Result<bool, Failure> {
    let key = create_key()?;
    let (server, clock) = test_server().await?;
    let entitlement = |library| token(&key, library, clock.now() + TOKEN_SECS);
    let options = Options {
        now: &|| clock.now(),
        entitlement: Some(&entitlement),
    };
    let report = check(&server, options).await;
    println!("{report}");
    Ok(report.passed())
}

/// Runs a scenario of whole devices against the server `FONGO_STAGING_URL` names.
async fn scenario(
    scenario: impl AsyncFnOnce(&mut Phases, &Place) -> Result<(), Failure>,
) -> Result<bool, Failure> {
    let key = create_key()?;
    let (server, clock) = test_server().await?;
    phases::run(server.origin(), &key, clock, scenario).await
}

async fn run() -> Result<bool, Failure> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => suite().await,
        ["sync"] => scenario(sync::scenario).await,
        ["cut"] => {
            let relay = Relay::start(&server_url()?).await?;
            let key = create_key()?;
            let (server, clock) = test_server_at(&relay.url).await?;
            let cut = async |phases: &mut Phases, place: &Place| {
                cut::scenario(phases, place, &relay).await
            };
            phases::run(server.origin(), &key, clock, cut).await
        }
        ["scheduled"] => scenario(scheduled::scenario).await,
        ["writers"] => scenario(writers::scenario).await,
        ["soak", ref plan @ ..] => {
            let plan = soak::Plan::read(plan)?;
            let soak = async |phases: &mut Phases, place: &Place| {
                soak::scenario(phases, place, &plan).await
            };
            scenario(soak).await
        }
        ["lost", program] => {
            let lost = async |phases: &mut Phases, place: &Place| {
                lost::scenario(phases, place, program).await
            };
            scenario(lost).await
        }
        ["late"] => scenario(late::scenario).await,
        ["refuse"] => scenario(refuse::scenario).await,
        ["rebuild"] => scenario(rebuild::scenario).await,
        ["expiry"] => scenario(expiry::scenario).await,
        ["ended", library] => {
            let library = LibraryId::from_hex(library).ok_or("a library id is 32 hex digits")?;
            let (server, _) = test_server().await?;
            expiry::ended(&server, library).await
        }
        ["pages"] => scenario(pages::scenario).await,
        ["token", library] => {
            let library = LibraryId::from_hex(library).ok_or("a library id is 32 hex digits")?;
            let expires = local_now() + TOKEN_SECS;
            println!("{}", token(&create_key()?, library, expires));
            Ok(true)
        }
        _ => Err(
            "usage: fongo-sync-staging-check [sync | pages | cut | writers | scheduled | \
                  soak [<minutes> [<devices> [<seed>]]] | lost <program> | late | refuse | rebuild | \
                  expiry | ended <library id> | token <library id>]"
                .into(),
        ),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use fongo_sync_client::{Response, TransportError};

    use super::*;

    /// Answers every request with capabilities, dated as given.
    struct Dated(Option<&'static str>);

    impl Transport for Dated {
        async fn send(&self, _: Request) -> Result<Response, TransportError> {
            let date = self.0.map(|date| ("Date".to_owned(), date.to_owned()));
            Ok(Response {
                status: 200,
                headers: date.into_iter().collect(),
                body:
                    br#"{"protocol_version":1,"blobs":true,"notifications":false,"skew_secs":300}"#
                        .to_vec(),
            })
        }
    }

    #[tokio::test]
    async fn requests_are_stamped_with_the_servers_time() {
        let server = Dated(Some("Sun, 06 Nov 1994 08:49:37 GMT"));
        for local in [784_111_777 + 152, 784_111_777, 784_111_777 - 400] {
            let clock = Clock::read(&server, || local).await.unwrap();
            assert_eq!(clock.at(local), 784_111_777);
            assert_eq!(clock.at(local + 60), 784_111_777 + 60);
        }
    }

    #[tokio::test]
    async fn a_server_that_sends_no_date_leaves_this_computers_clock() {
        let clock = Clock::read(&Dated(None), || 1_700_000_000).await.unwrap();
        assert_eq!(clock.at(1_700_000_000), 1_700_000_000);
    }

    /// The same vector is in `test/wire.test.js`, so the two ends cannot drift apart unnoticed.
    #[test]
    fn a_token_is_what_the_server_reads() {
        assert_eq!(
            token(&[7; 32], LibraryId([1; 16]), 1_700_000_000),
            "1700000000.04c6e91070193268126734d248e33d253b1c618684da3148e2c18c18213c0a27"
        );
    }
}
