//! A suite of checks that a sync server keeps to the written contract, for anyone who builds one.
//!
//! [`check`] sends requests through a [`Transport`] and judges only the answers, so it runs against
//! a server at a real address through an HTTP transport, against [`TestServer`](crate::TestServer),
//! or against anything else that carries requests. The contract is `docs/self-hosting.md` in the
//! repository; each check names the section of it that it tests.
//!
//! Run it against a test deployment. It makes a few libraries through the protocol's own routes and
//! leaves them there, with some four megabytes of files where the server offers files, and it sends
//! some hundreds of requests, several at once, so a server that limits how often it is asked has to
//! allow that many. A refusal for being asked too often fails the check that met it.
//!
//! Passing is necessary and not sufficient. The suite cannot move the server's clock, stop the
//! server between storing and answering, lapse or delete a library or wait out a deletion; the
//! report lists what it leaves out for such reasons, and what the contract leaves unclear, as
//! skipped. Where a check sends requests at once, a server that handles them wrongly only
//! sometimes may pass.
//!
//! # Example
//!
//! ```
//! use fongo_sync_testkit::TestServer;
//! use fongo_sync_testkit::conformance::{Options, check};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let server = TestServer::new();
//! let options = Options { now: &|| server.time(), entitlement: None };
//! let report = check(&server, options).await;
//! assert!(report.passed(), "{report}");
//! # }
//! ```

mod devices;
mod files;
mod log;
mod probe;
mod requests;

use std::fmt;
use std::future::Future;

use fongo_sync_client::Transport;
use fongo_sync_client::protocol::LibraryId;

use probe::{Checked, Stop, Suite};

/// What the suite cannot learn from the server.
#[derive(Clone, Copy)]
pub struct Options<'a> {
    /// The time in unix seconds, which requests are signed with, as for the client's calls. It has
    /// to be within half the server's `skew_secs` of the server's clock.
    pub now: &'a (dyn Fn() -> u64 + Sync),
    /// Where the server creates a library only with an entitlement, gives a token it takes for the
    /// library named. `None` for a server that creates libraries without one.
    pub entitlement: Option<&'a (dyn Fn(LibraryId) -> String + Sync)>,
}

/// What [`check`] found: every check, in the order they ran. Its [`Display`](fmt::Display) lists
/// them for a person, failures first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub checks: Vec<Check>,
}

/// One thing the contract asks of a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    /// What a server that keeps to the contract does, as a sentence.
    pub name: &'static str,
    /// The heading in `docs/self-hosting.md` that says so.
    pub section: &'static str,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    /// What was sent, what the contract asks for and what came back.
    Failed(String),
    /// Why the check did not run: the server does not offer what it tests, the contract is unclear
    /// there, or it cannot be tested from outside.
    Skipped(String),
}

impl Report {
    /// Whether every check that ran passed, and at least one ran.
    pub fn passed(&self) -> bool {
        let ran = |c: &&Check| !matches!(c.outcome, Outcome::Skipped(_));
        let mut ran = self.checks.iter().filter(ran).peekable();
        ran.peek().is_some() && ran.all(|c| c.outcome == Outcome::Passed)
    }

    async fn run(
        &mut self,
        section: &'static str,
        name: &'static str,
        check: impl Future<Output = Checked>,
    ) {
        let outcome = match check.await {
            Ok(()) => Outcome::Passed,
            Err(Stop::Failed(why)) => Outcome::Failed(why),
            Err(Stop::Skipped(why)) => Outcome::Skipped(why),
        };
        self.checks.push(Check {
            name,
            section,
            outcome,
        });
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut failed = Vec::new();
        let mut skipped = Vec::new();
        let mut passed = Vec::new();
        for check in &self.checks {
            match &check.outcome {
                Outcome::Failed(why) => failed.push((check, why.as_str())),
                Outcome::Skipped(why) => skipped.push((check, why.as_str())),
                Outcome::Passed => passed.push((check, "")),
            }
        }
        writeln!(
            f,
            "{} passed, {} failed, {} skipped",
            passed.len(),
            failed.len(),
            skipped.len()
        )?;
        for (heading, checks) in [("FAILED", failed), ("skipped", skipped), ("passed", passed)] {
            for (check, why) in checks {
                writeln!(f, "{heading}: {} [{}]", check.name, check.section)?;
                if !why.is_empty() {
                    writeln!(f, "    {why}")?;
                }
            }
        }
        Ok(())
    }
}

/// Runs every check against the server `transport` reaches. It panics only where the operating
/// system gives no random bytes; whatever the server does is in the report.
pub async fn check<T: Transport>(transport: &T, options: Options<'_>) -> Report {
    let mut report = Report { checks: Vec::new() };
    let mut suite = None;
    report
        .run(
            "Capabilities",
            "the capabilities are served unsigned and name protocol version 1",
            async {
                suite = Some(Suite::new(transport, options).await?);
                Ok(())
            },
        )
        .await;
    // Without its capabilities nothing says what to ask of the server.
    let Some(suite) = suite else {
        return report;
    };
    requests::run(&suite, &mut report).await;
    log::run(&suite, &mut report).await;
    devices::run(&suite, &mut report).await;
    files::run(&suite, &mut report).await;
    for &(section, name, why) in LEFT_OUT {
        let skipped = async { Err(Stop::Skipped(why.to_owned())) };
        report.run(section, name, skipped).await;
    }
    report
}

/// What the contract asks and no check here tests.
const LEFT_OUT: &[(&str, &str, &str)] = &[
    (
        "The order of checks",
        "a route that is not served is refused before or after the signature is checked",
        "the contract is unclear (U1); the checks send such requests signed, which both readings \
         refuse alike",
    ),
    (
        "The order of checks",
        "a library whose device key is its recovery key is refused or created",
        "the contract is unclear (U2)",
    ),
    (
        "Body limits",
        "a body that is too long is refused before or after the signature is checked",
        "the contract is unclear (U3); the checks sign such requests, which both readings refuse \
         alike",
    ),
    (
        "Nonces",
        "a nonce is kept until its request's timestamp is more than the skew in the past",
        "not checked from outside: it takes control of the server's clock",
    ),
    (
        "Body limits",
        "a request refused for being one too many takes no effect",
        "not checked from outside: no capability states such a limit (and see U15)",
    ),
    (
        "Appending",
        "an envelope is stored for good before its number is answered",
        "not checked from outside: it takes stopping the server between the two",
    ),
    (
        "Appending",
        "an append past max_library_bytes is refused",
        "the contract is unclear (U4)",
    ),
    (
        "What a server may never do to the log",
        "the log is never shorter than it was, on any instance or after a restore",
        "not checked from outside: it takes a lagging replica or a restored backup",
    ),
    (
        "Retirement, `settled` and deletion",
        "a blob is deleted only once it is retired, unclaimed and settled past, after the wait",
        "not checked from outside: it takes days to pass (and see U5 and U12)",
    ),
    (
        "Retirement, `settled` and deletion",
        "a malformed request about files is refused as malformed in a library not entitled",
        "not checked from outside: the protocol has no route that lapses a library (and see U13)",
    ),
    (
        "Claims",
        "a claiming append of no envelope is malformed_envelope",
        "the contract is unclear (U6); either that or malformed_request passes",
    ),
    (
        "Devices and removal",
        "a wrap key whose proof does not verify, for a device already listed, is refused or ignored",
        "the contract is unclear (U7)",
    ),
    (
        "Notifications",
        "the head is announced to connected devices, and a removed device's channel is closed",
        "not checked from outside: a transport carries no WebSocket (and see U8)",
    ),
    (
        "Deleting and lapsing libraries",
        "a deleted library answers library_deleted on every route and its id is not created again",
        "not checked from outside: the protocol has no route that deletes a library",
    ),
    (
        "Entitlements and the hosted site",
        "a library that is not entitled is read-only, and one over its allowance stores no files",
        "not checked from outside: the protocol has no route that lapses a library (and see U9 and \
         U10)",
    ),
];
