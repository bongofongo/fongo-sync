//! The conformance suite against `TestServer`, which keeps to the contract, and against servers
//! broken in one way each, which it has to find out.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Mutex;

use fongo_sync_client::protocol::api::{
    BATCHES_PATH, CAPABILITIES_PATH, Capabilities, ErrorBody, ErrorCode, LIBRARIES_PATH,
};
use fongo_sync_client::protocol::{
    HEADER_DEVICE, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP,
};
use fongo_sync_client::{Method, Request, Response, Transport, TransportError};
use fongo_sync_testkit::conformance::{Options, Outcome, Report, check};
use fongo_sync_testkit::{Endpoint, TestServer};

const TOKEN: &str = "a token the server takes";

/// Runs the suite on `transport`, by the clock of `server`, which it reaches.
async fn run(transport: &impl Transport, server: &TestServer, entitled: bool) -> Report {
    let options = Options {
        now: &|| server.time(),
        entitlement: entitled.then_some(&|_| TOKEN.to_owned()),
    };
    check(transport, options).await
}

/// `TestServer` offering all it can.
fn full() -> TestServer {
    let server = TestServer::new();
    server.offer_files(true);
    server.offer_removal(true);
    server
}

#[tokio::test]
async fn the_test_server_passes_every_check_however_it_is_set_up() {
    let small = TestServer::new();
    small.page_batches(1);
    small.max_batch_bytes(4096);
    small.store_duplicates(true);
    small.max_devices(3);
    let entitled = full();
    entitled.require_entitlement(TOKEN);
    let large = full();
    large.page_batches(100);
    for (server, wants_a_token) in [
        (TestServer::new(), false),
        (small, false),
        (entitled, true),
        (large, false),
    ] {
        let report = run(&server, &server, wants_a_token).await;
        assert!(report.passed(), "{report}");
    }
}

type Rewrite = Box<dyn Fn(&TestServer, &Request, Response) -> Response + Send + Sync>;

/// `TestServer` with one fault: what it answers is rewritten, with the request to judge by.
struct Broken {
    server: TestServer,
    fault: Rewrite,
}

impl Transport for Broken {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let answer = self.server.send(request.clone()).await?;
        Ok((self.fault)(&self.server, &request, answer))
    }
}

fn answer(status: u16, body: impl Into<Vec<u8>>) -> Response {
    Response {
        status,
        headers: Vec::new(),
        body: body.into(),
    }
}

fn refusal(code: ErrorCode) -> Response {
    let body = serde_json::to_vec(&ErrorBody::new(code)).unwrap();
    answer(code.status(), body)
}

fn code(response: &Response) -> Option<ErrorCode> {
    let body: ErrorBody = serde_json::from_slice(&response.body).ok()?;
    (response.status >= 400).then_some(body.code)
}

fn header(request: &Request, name: &str) -> String {
    let found = request.headers.iter().find(|(n, _)| *n == name);
    found.map_or_else(String::new, |(_, value)| value.clone())
}

/// What a request that was refused is given instead: a success, as from a server that does not
/// make the check.
fn served(request: &Request) -> Response {
    match Endpoint::of(request) {
        Endpoint::Read => answer(200, [1, 0, 0]),
        Endpoint::Append | Endpoint::ClaimingAppend => answer(200, r#"{"seq": 1}"#),
        _ => answer(200, r#"{"devices": []}"#),
    }
}

/// A server that serves what it should refuse with `refused`, where `at` holds.
fn serves(refused: ErrorCode, at: impl Fn(&Request) -> bool + Send + Sync + 'static) -> Rewrite {
    Box::new(move |_, request, response| {
        if code(&response) == Some(refused) && at(request) {
            served(request)
        } else {
            response
        }
    })
}

/// A server that answers `given` where it should answer `due`, where `at` holds.
fn mistakes(
    due: ErrorCode,
    given: ErrorCode,
    at: impl Fn(&Request) -> bool + Send + Sync + 'static,
) -> Rewrite {
    Box::new(move |_, request, response| {
        if code(&response) == Some(due) && at(request) {
            refusal(given)
        } else {
            response
        }
    })
}

fn anywhere(_: &Request) -> bool {
    true
}

fn on(endpoint: Endpoint) -> impl Fn(&Request) -> bool + Send + Sync + 'static {
    move |request| Endpoint::of(request) == endpoint
}

struct Case {
    /// The check that has to fail.
    check: &'static str,
    /// What is wrong with the server.
    fault: &'static str,
    server: TestServer,
    rewrite: Rewrite,
}

fn case(check: &'static str, fault: &'static str, rewrite: Rewrite) -> Case {
    Case {
        check,
        fault,
        server: TestServer::new(),
        rewrite,
    }
}

/// Runs the suite on each broken server; its check has to fail, with something to say.
async fn find_out(cases: Vec<Case>) {
    for case in cases {
        let entitled = case.check.contains("without a token");
        if entitled {
            case.server.require_entitlement(TOKEN);
        }
        let broken = Broken {
            server: case.server,
            fault: case.rewrite,
        };
        let report = run(&broken, &broken.server, entitled).await;
        assert!(!report.passed(), "{}: {report}", case.fault);
        let found = report.checks.iter().find(|c| c.name == case.check);
        let outcome = &found
            .unwrap_or_else(|| panic!("no check {:?} ran: {report}", case.check))
            .outcome;
        assert!(
            matches!(outcome, Outcome::Failed(why) if !why.is_empty()),
            "a server that {} passed {:?}: {outcome:?}",
            case.fault,
            case.check
        );
    }
}

/// The answer to each signed request that was handled, by its signature.
fn answers() -> impl Fn(&Request, &Response) -> Option<Response> + Send + Sync {
    let kept: Mutex<HashMap<String, Response>> = Mutex::default();
    move |request, response| {
        let mut kept = kept.lock().unwrap();
        let signature = header(request, HEADER_SIGNATURE);
        if code(response) == Some(ErrorCode::ReplayedRequest) {
            return kept.get(&signature).cloned();
        }
        kept.insert(signature, response.clone());
        None
    }
}

fn broken_request_checks() -> Vec<Case> {
    use ErrorCode::*;

    vec![
        case(
            "the capabilities are served unsigned and name protocol version 1",
            "serves a later version alone",
            Box::new(|_, request, mut response| {
                if request.target == CAPABILITIES_PATH {
                    let mut caps: Capabilities = serde_json::from_slice(&response.body).unwrap();
                    caps.protocol_version = 2;
                    caps.protocol_versions = vec![2];
                    response.body = serde_json::to_vec(&caps).unwrap();
                }
                response
            }),
        ),
        case(
            "the capabilities carry the server's time in a Date header",
            "writes its Date in another form",
            dated("1994-11-06T08:49:37Z"),
        ),
        case(
            "a library is created and a second device joins it with the recovery key",
            "refuses to add a device",
            Box::new(|_, request, response| match Endpoint::of(request) {
                Endpoint::AddDevice => refusal(Forbidden),
                _ => response,
            }),
        ),
        case(
            "a path in any but the documented form is not_found",
            "forgives a trailing slash",
            serves(NotFound, |r| r.target.ends_with("/devices/")),
        ),
        case(
            "a path in any but the documented form is not_found",
            "gives an error the wrong status",
            Box::new(|_, _, response| match code(&response) {
                Some(NotFound) => answer(400, response.body),
                _ => response,
            }),
        ),
        case(
            "a path in any but the documented form is not_found",
            "gives an error without a message",
            Box::new(|_, _, response| match code(&response) {
                Some(NotFound) => answer(404, r#"{"code": "not_found"}"#),
                _ => response,
            }),
        ),
        case(
            "a served route called with another method is method_not_allowed",
            "answers another method not_found",
            mistakes(MethodNotAllowed, NotFound, anywhere),
        ),
        case(
            "a route the capabilities do not offer is not_found",
            "serves a status it does not offer",
            serves(NotFound, on(Endpoint::Status)),
        ),
        case(
            "a signed request with a header missing or malformed is unauthenticated",
            "takes a nonce of any length",
            serves(Unauthenticated, |r| header(r, HEADER_NONCE).len() == 31),
        ),
        case(
            "a request for a library that does not exist is library_not_found, whatever its \
             signature",
            "says that the device is unknown instead",
            mistakes(LibraryNotFound, UnknownDevice, anywhere),
        ),
        case(
            "a key the library does not list is unknown_device, whatever its signature",
            "lets a device of another library read the log",
            serves(UnknownDevice, on(Endpoint::Read)),
        ),
        case(
            "a request altered after it was signed is bad_signature and takes no effect",
            "serves a request whose signature does not verify",
            serves(BadSignature, on(Endpoint::Append)),
        ),
        case(
            "a request altered after it was signed is bad_signature and takes no effect",
            "stores an envelope before it refuses the request",
            Box::new(|server, request, response| {
                if code(&response) == Some(BadSignature) {
                    server.append_raw(&request.body);
                }
                response
            }),
        ),
        case(
            "a signature that does not verify is refused before the body or query is judged",
            "parses the body first",
            mistakes(BadSignature, MalformedRequest, |r| r.body == b"not JSON"),
        ),
        case(
            "a timestamp inside the skew is accepted on either side of the clock",
            "allows less skew than it states",
            Box::new(|server, request, response| {
                let at: Option<u64> = header(request, HEADER_TIMESTAMP).parse().ok();
                match at {
                    Some(at) if at.abs_diff(server.time()) > 100 => refusal(StaleRequest),
                    _ => response,
                }
            }),
        ),
        case(
            "a timestamp outside the skew is stale_request on either side of the clock",
            "does not look at the timestamp",
            serves(StaleRequest, anywhere),
        ),
        case(
            "a stale timestamp is refused before the signature is checked",
            "checks the signature first",
            mistakes(StaleRequest, BadSignature, anywhere),
        ),
        case(
            "a request sent again is replayed_request, a read as well as a write",
            "answers a replay as it did the first time",
            {
                let first = answers();
                Box::new(move |_, request, response| first(request, &response).unwrap_or(response))
            },
        ),
        case(
            "a request sent again is replayed_request, a read as well as a write",
            "keeps nonces for writes alone",
            serves(ReplayedRequest, |r| r.method == Method::Get),
        ),
        case(
            "a request sent again is replayed_request, a read as well as a write",
            "stores a replayed envelope before it refuses the replay",
            Box::new(|server, request, response| {
                if code(&response) == Some(ReplayedRequest)
                    && Endpoint::of(request) == Endpoint::Append
                {
                    server.append_raw(&request.body);
                }
                response
            }),
        ),
        case(
            "a nonce the device has used is refused on another request",
            "looks for whole requests it has seen rather than nonces",
            {
                let first = answers();
                Box::new(move |_, request, response| {
                    let seen = first(request, &response).is_some();
                    if code(&response) == Some(ReplayedRequest) && !seen {
                        return served(request);
                    }
                    response
                })
            },
        ),
        case(
            "a request refused after its signature verified has used up its nonce",
            "keeps the nonces of requests it served alone",
            {
                let first = answers();
                Box::new(
                    move |_, request, response| match first(request, &response) {
                        Some(first) if first.status >= 400 => first,
                        _ => response,
                    },
                )
            },
        ),
        case(
            "a request whose signature does not verify uses up no nonce",
            "keeps a nonce before it checks the signature",
            {
                let forged: Mutex<HashSet<String>> = Mutex::default();
                Box::new(move |_, request, response| {
                    let nonce = header(request, HEADER_NONCE);
                    let mut forged = forged.lock().unwrap();
                    if code(&response) == Some(BadSignature) {
                        forged.insert(nonce);
                    } else if forged.contains(&nonce) {
                        return refusal(ReplayedRequest);
                    }
                    response
                })
            },
        ),
        case(
            "two devices may use the same nonce",
            "keeps nonces without the device",
            {
                let used: Mutex<HashMap<String, String>> = Mutex::default();
                Box::new(move |_, request, response| {
                    let device = header(request, HEADER_DEVICE);
                    let mut used = used.lock().unwrap();
                    let by = used.entry(header(request, HEADER_NONCE)).or_default();
                    if by.is_empty() {
                        by.clone_from(&device);
                    }
                    if *by == device || device.is_empty() {
                        response
                    } else {
                        refusal(ReplayedRequest)
                    }
                })
            },
        ),
        case(
            "the recovery key is forbidden every route but reading and adding devices",
            "lets the recovery key read the log",
            serves(Forbidden, on(Endpoint::Read)),
        ),
        case(
            "a body that does not parse is malformed_request",
            "takes a wrap key without its proof",
            serves(MalformedRequest, |r| {
                let body = String::from_utf8_lossy(&r.body);
                Endpoint::of(r) == Endpoint::AddDevice && body.contains(r#""wrap_proof":null"#)
            }),
        ),
        case(
            "a query in any but the documented form is malformed_request",
            "takes a limit of 0",
            serves(MalformedRequest, |r| r.target.ends_with("limit=0")),
        ),
        case(
            "a create whose body does not parse is malformed_request, signed or not",
            "asks for a signature before it reads the body",
            Box::new(|_, request, response| {
                if request.target == LIBRARIES_PATH && header(request, HEADER_DEVICE).is_empty() {
                    return refusal(Unauthenticated);
                }
                response
            }),
        ),
        case(
            "a create is checked as any request is, under the key its body names",
            "does not check who signed a create",
            serves(BadSignature, on(Endpoint::Create)),
        ),
        case(
            "a create whose proof does not verify is invalid_proof and takes no id",
            "does not check the proof",
            serves(InvalidProof, anywhere),
        ),
        case(
            "a create of an id already taken is library_exists and changes nothing",
            "takes a repeated create for a success",
            serves(LibraryExists, anywhere),
        ),
        case(
            "a create without a token the server takes is not_entitled",
            "takes any token",
            serves(NotEntitled, anywhere),
        ),
        case(
            "an envelope of max_batch_bytes is accepted and a longer one is too_large",
            "keeps to no limit",
            serves(TooLarge, anywhere),
        ),
        case(
            "an envelope of max_batch_bytes is accepted and a longer one is too_large",
            "refuses an envelope as long as the limit",
            Box::new(|_, request, response| {
                let template = BATCHES_PATH.rsplit('/').next().unwrap();
                if request.target.ends_with(template) && request.body.len() >= 1 << 20 {
                    return refusal(TooLarge);
                }
                response
            }),
        ),
    ]
}

/// A server that sends `date` with its capabilities.
fn dated(date: &'static str) -> Rewrite {
    Box::new(move |_, request, mut response| {
        if request.target == CAPABILITIES_PATH {
            response.headers.push(("date".into(), date.into()));
        }
        response
    })
}

#[tokio::test]
async fn each_fault_in_checking_a_request_fails_its_check() {
    find_out(broken_request_checks()).await;
}

const COPIES: &str = "of copies of one request sent at once, one is served";

/// A server that looks a nonce up, and records it only once it has answered.
struct Racing {
    server: TestServer,
    answering: Mutex<HashMap<String, usize>>,
}

impl Transport for Racing {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let signature = header(&request, HEADER_SIGNATURE);
        let racing = {
            let mut answering = self.answering.lock().unwrap();
            let count = answering.entry(signature.clone()).or_default();
            *count += 1;
            *count > 1
        };
        let response = self.server.send(request.clone()).await?;
        tokio::task::yield_now().await;
        *self.answering.lock().unwrap().get_mut(&signature).unwrap() -= 1;
        if racing && code(&response) == Some(ErrorCode::ReplayedRequest) {
            return Ok(served(&request));
        }
        Ok(response)
    }
}

#[tokio::test]
async fn a_server_that_records_a_nonce_too_late_is_found_out() {
    let racing = Racing {
        server: TestServer::new(),
        answering: Mutex::default(),
    };
    let report = run(&racing, &racing.server, false).await;
    let failed: Vec<_> = report
        .checks
        .iter()
        .filter(|c| matches!(c.outcome, Outcome::Failed(_)))
        .map(|c| c.name)
        .collect();
    assert_eq!(failed, [COPIES], "{report}");
}

#[tokio::test]
async fn a_date_header_from_the_servers_clock_passes_and_none_is_skipped() {
    let name = "the capabilities carry the server's time in a Date header";
    let outcome = |report: &Report| {
        let found = report.checks.iter().find(|c| c.name == name).unwrap();
        found.outcome.clone()
    };
    let server = TestServer::new();
    server.set_time(Some(784_111_777));
    let report = run(&server, &server, false).await;
    assert!(matches!(outcome(&report), Outcome::Skipped(_)), "{report}");

    let broken = Broken {
        server,
        fault: dated("Sun, 06 Nov 1994 08:49:37 GMT"),
    };
    let report = run(&broken, &broken.server, false).await;
    assert_eq!(outcome(&report), Outcome::Passed);
    broken.server.advance(3600);
    let report = run(&broken, &broken.server, false).await;
    assert!(matches!(outcome(&report), Outcome::Failed(_)), "{report}");
}

/// Every check that can fail is shown to by some broken server above.
#[tokio::test]
async fn every_check_has_a_broken_server_that_fails_it() {
    let shown: BTreeSet<&str> = broken_request_checks()
        .iter()
        .map(|c| c.check)
        .chain([COPIES])
        .collect();
    let server = full();
    server.require_entitlement(TOKEN);
    let mut ran = BTreeSet::new();
    for (server, entitled) in [(TestServer::new(), false), (server, true)] {
        let report = run(&server, &server, entitled).await;
        for check in report.checks {
            if check.outcome == Outcome::Passed {
                ran.insert(check.name);
            }
        }
    }
    let missing: Vec<_> = ran.difference(&shown).collect();
    assert!(missing.is_empty(), "no broken server fails {missing:#?}");
}

#[tokio::test]
async fn a_server_that_does_not_answer_fails_the_suite() {
    struct Away;
    impl Transport for Away {
        async fn send(&self, _: Request) -> Result<Response, TransportError> {
            Err(TransportError::unsent("connection refused"))
        }
    }
    let report = run(&Away, &TestServer::new(), false).await;
    assert!(!report.passed());
    assert!(
        report.to_string().contains("connection refused"),
        "{report}"
    );
}
