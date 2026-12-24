//! Runs the conformance suite against the staging test server, or prints a token that lets an
//! application create one library there.
//!
//! ```text
//! fongo-sync-staging-check                  run the suite
//! fongo-sync-staging-check token <library>  a token for that library id, good for an hour
//! ```
//!
//! It reads `FONGO_STAGING_CREATE_KEY` (64 hex digits, the server's `STAGING_CREATE_KEY`) and, for
//! the suite, `FONGO_STAGING_URL`. It never prints the key, and runs the suite only against a
//! server that says it is the test server.

use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_client::protocol::LibraryId;
use fongo_sync_client::protocol::api::CAPABILITIES_PATH;
use fongo_sync_client::{Method, Request, Transport};
use fongo_sync_http::{HttpTransport, Origin};
use fongo_sync_testkit::conformance::{Options, check};
use hmac::{Hmac, Mac};
use sha2::Sha256;

/// Has to match `TOKEN_LABEL` in `src/auth.js`.
const TOKEN_LABEL: &[u8] = b"fongo-sync/staging-test/v1/create\0";
/// Has to be at most `MAX_TOKEN_SECS` in `src/auth.js`.
const TOKEN_SECS: u64 = 3600;
const ENVIRONMENT_HEADER: &str = "x-fongo-environment";
const ENVIRONMENT: &str = "staging-test";
/// Names where the server keeps bodies, so that a report says which deployment it is of.
const BODY_STORE_HEADER: &str = "x-fongo-body-store";

type Failure = Box<dyn std::error::Error>;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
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

async fn suite() -> Result<bool, Failure> {
    let key = create_key()?;
    let url = std::env::var("FONGO_STAGING_URL").map_err(|_| "FONGO_STAGING_URL has to be set")?;
    let server = HttpTransport::new(Origin::parse(&url)?)?;
    println!("bodies kept in: {}", require_test_server(&server).await?);
    let entitlement = |library| token(&key, library, now() + TOKEN_SECS);
    let options = Options {
        now: &now,
        entitlement: Some(&entitlement),
    };
    let report = check(&server, options).await;
    println!("{report}");
    Ok(report.passed())
}

async fn run() -> Result<bool, Failure> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [] => suite().await,
        ["token", library] => {
            let library = LibraryId::from_hex(library).ok_or("a library id is 32 hex digits")?;
            println!("{}", token(&create_key()?, library, now() + TOKEN_SECS));
            Ok(true)
        }
        _ => Err("usage: fongo-sync-staging-check [token <library id>]".into()),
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
    use super::*;

    /// The same vector is in `test/wire.test.js`, so the two ends cannot drift apart unnoticed.
    #[test]
    fn a_token_is_what_the_server_reads() {
        assert_eq!(
            token(&[7; 32], LibraryId([1; 16]), 1_700_000_000),
            "1700000000.04c6e91070193268126734d248e33d253b1c618684da3148e2c18c18213c0a27"
        );
    }
}
