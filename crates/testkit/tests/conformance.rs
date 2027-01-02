//! The conformance suite against `TestServer`, which keeps to the contract, and against servers
//! broken in one way each, which it has to find out.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Mutex;

use fongo_sync_client::protocol::api::{
    AddDevice, Appended, BATCHES_PATH, BatchPage, BlobInfo, CAPABILITIES_PATH, Capabilities,
    ClaimingAppend, DeviceRecord, Devices, ErrorBody, ErrorCode, LIBRARIES_PATH, ReadBatches,
    RemoveDevice, Route, SignedWrapKey, StoredBatch,
};
use fongo_sync_client::protocol::{
    ContentHash, HEADER_DEVICE, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP,
};
use fongo_sync_client::{Method, Request, Response, Transport, TransportError};
use fongo_sync_testkit::conformance::{Check, Options, Outcome, Report, check};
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
    server.offer_read_have(true);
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
    let bytes = full();
    bytes.page_batches(100);
    bytes.page_bytes(Some(2_000));
    for (server, wants_a_token) in [
        (TestServer::new(), false),
        (small, false),
        (entitled, true),
        (large, false),
        (bytes, false),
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
    let server = TestServer::new();
    server.offer_removal(true);
    server.offer_read_have(true);
    Case {
        check,
        fault,
        server,
        rewrite,
    }
}

/// `case` with a server that does not offer to compare the envelope a reader names.
fn without_read_have(case: Case) -> Case {
    case.server.offer_read_have(false);
    case
}

/// Runs the suite on each broken server; its check has to fail, with something to say.
async fn find_out(cases: Vec<Case>) {
    for case in cases {
        let entitled = case.check == TOKENS || case.check.contains("without a token");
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
            states(|caps| {
                caps.protocol_version = 2;
                caps.protocol_versions = vec![2];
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

/// A server that rewrites every page of the log it serves.
fn pages(
    rewrite: impl Fn(&TestServer, &Request, &mut BatchPage) + Send + Sync + 'static,
) -> Rewrite {
    Box::new(move |server, request, mut response| {
        if Endpoint::of(request) == Endpoint::Read && response.status == 200 {
            let mut page = BatchPage::decode(&response.body).unwrap();
            rewrite(server, request, &mut page);
            response.body = page.encode();
        }
        response
    })
}

/// A server that states other capabilities than it keeps to.
fn states(change: impl Fn(&mut Capabilities) + Send + Sync + 'static) -> Rewrite {
    Box::new(move |_, request, mut response| {
        if request.target == CAPABILITIES_PATH && response.status == 200 {
            let mut caps: Capabilities = serde_json::from_slice(&response.body).unwrap();
            change(&mut caps);
            response.body = serde_json::to_vec(&caps).unwrap();
        }
        response
    })
}

/// The whole log a request to `target` reads from.
fn log_of(server: &TestServer, request: &Request) -> Vec<Vec<u8>> {
    match Route::parse(&request.target) {
        Some((Route::Batches(library), _)) => server.log(library),
        _ => Vec::new(),
    }
}

/// Cuts a page to `max` bytes, or one envelope.
fn cut(page: &mut BatchPage, max: usize) {
    let mut bytes = 0;
    let held = page.batches.len();
    let mut fit = page.batches.iter().take_while(|b| {
        bytes += b.envelope.len();
        bytes <= max
    });
    let fit = fit.by_ref().count().max(1).min(held);
    page.batches.truncate(fit);
    page.more |= fit < held;
}

/// Adds to `page` the envelopes that follow it in the log, at most `most`.
fn follow_on(server: &TestServer, request: &Request, page: &mut BatchPage, most: usize) {
    let log = log_of(server, request);
    let Some(mut seq) = page.batches.last().map(|b| b.seq) else {
        return;
    };
    for envelope in log.iter().skip(seq as usize).take(most) {
        seq += 1;
        let envelope = envelope.clone();
        page.batches.push(StoredBatch { seq, envelope });
    }
    page.more = (seq as usize) < log.len();
}

/// A server that states pages of at most 2000 bytes and cuts to that the pages `at` holds for.
fn bounded_in_bytes(check: &'static str, fault: &'static str, at: fn(&BatchPage) -> bool) -> Case {
    let state = states(|caps| caps.max_page_bytes = Some(2000));
    let bound = pages(move |_, _, page| {
        if at(page) {
            cut(page, 2000);
        }
    });
    let case = case(
        check,
        fault,
        Box::new(move |server, request, response| {
            bound(server, request, state(server, request, response))
        }),
    );
    case.server.page_batches(100);
    case
}

/// The read a request makes, where it names the envelope the reader holds.
fn conditional(request: &Request) -> Option<ReadBatches> {
    let (_, query) = request.target.split_once('?')?;
    ReadBatches::parse_query_with_have(query)
        .ok()
        .filter(|r| r.have.is_some())
}

/// Whether `request` names the envelope that the log holds at its number.
fn names_what_is_held(server: &TestServer, request: &Request) -> bool {
    conditional(request).is_some_and(|read| {
        let log = log_of(server, request);
        let held = log.get(read.after as usize - 1);
        held.is_some_and(|envelope| read.have == Some(ContentHash::of(envelope).0))
    })
}

/// A server that answers a read naming the envelope it holds before it makes the check that
/// refuses the request with `refused`.
fn compares_before(refused: ErrorCode) -> Rewrite {
    Box::new(move |server, request, response| {
        if code(&response) == Some(refused) && names_what_is_held(server, request) {
            return answer(200, [1, 2, 0]);
        }
        response
    })
}

const MATCHED: &str =
    "a read that has the envelope at its number is matched and gets what follows it";
const UNMATCHED: &str =
    "a read that has another envelope gets the page from one number before, byte for byte";
const UNOFFERED: &str =
    "a read with have is malformed_request where the capabilities do not offer read_have";
const HAVE_REFUSED: &str =
    "a read with have is refused as any request is before the envelope is compared";
const EVERY_DEVICE: &str =
    "envelopes are numbered 1, 2, 3 and read back at their numbers by every device";

fn broken_log_checks() -> Vec<Case> {
    use ErrorCode::*;

    vec![
        case(
            "a new library has an empty log",
            "shows one library another's log",
            pages(|server, _, page| {
                let other = server.libraries().into_iter().map(|id| server.log(id));
                if let (true, Some(log)) = (page.batches.is_empty(), other.max_by_key(Vec::len)) {
                    let stored = log.into_iter().next();
                    page.batches
                        .extend(stored.map(|envelope| StoredBatch { seq: 1, envelope }));
                }
            }),
        ),
        case(
            EVERY_DEVICE,
            "numbers envelopes from 0",
            Box::new(|_, request, response| {
                if Endpoint::of(request) == Endpoint::Append && response.status == 200 {
                    let Appended { seq } = serde_json::from_slice(&response.body).unwrap();
                    return answer(200, format!(r#"{{"seq": {}}}"#, seq - 1));
                }
                response
            }),
        ),
        case(
            EVERY_DEVICE,
            "renumbers an envelope in a page",
            pages(|_, _, page| {
                for batch in page.batches.iter_mut().filter(|b| b.seq == 3) {
                    batch.seq = 4;
                }
            }),
        ),
        case(
            EVERY_DEVICE,
            "drops the last envelope and says that none follows",
            pages(|_, _, page| {
                if !page.more {
                    page.batches.pop();
                }
            }),
        ),
        case(
            EVERY_DEVICE,
            "swaps two envelopes in a page",
            pages(|_, _, page| {
                if let [first, second] = &mut page.batches[..] {
                    std::mem::swap(&mut first.envelope, &mut second.envelope);
                }
            }),
        ),
        case(
            EVERY_DEVICE,
            "drops an envelope and closes the gap",
            pages(|server, request, page| {
                let log = log_of(server, request);
                for batch in page.batches.iter_mut().filter(|b| b.seq >= 2) {
                    batch.envelope = log.get(batch.seq as usize).unwrap_or(&log[0]).clone();
                }
            }),
        ),
        case(
            "a body that is not exactly one envelope is malformed_envelope",
            "takes a length that is not minimal",
            serves(MalformedEnvelope, |r| r.body.get(62) == Some(&0)),
        ),
        case(
            "a body that is not exactly one envelope is malformed_envelope",
            "calls it a malformed request",
            mistakes(MalformedEnvelope, MalformedRequest, anywhere),
        ),
        case(
            "an envelope another key sealed is envelope_wrong_device",
            "does not compare the envelope's device with the request's",
            serves(EnvelopeWrongDevice, anywhere),
        ),
        case(
            "an envelope altered after it was sealed is envelope_bad_signature",
            "does not check the envelope's signature",
            serves(EnvelopeBadSignature, anywhere),
        ),
        case(
            "an envelope sealed for another library is envelope_wrong_library",
            "does not look at the envelope's library",
            serves(EnvelopeWrongLibrary, anywhere),
        ),
        case(
            "an append that is refused stores nothing and takes no number",
            "stores an envelope before it checks its signature",
            Box::new(|server, request, response| {
                if code(&response) == Some(EnvelopeBadSignature) {
                    server.append_raw(&request.body);
                }
                response
            }),
        ),
        case(
            "an envelope sent twice keeps its number or is stored again at the head",
            "answers the head for an envelope it recognised",
            {
                let seen: Mutex<HashSet<Vec<u8>>> = Mutex::default();
                Box::new(move |server, request, response| {
                    if Endpoint::of(request) == Endpoint::Append
                        && response.status == 200
                        && !seen.lock().unwrap().insert(request.body.clone())
                    {
                        let head = log_of(server, request).len();
                        return answer(200, format!(r#"{{"seq": {head}}}"#));
                    }
                    response
                })
            },
        ),
        case(
            "a page starts after the number asked for, keeps to the limit and says if more follow",
            "never says that more follow",
            pages(|_, request, page| {
                if request.target.ends_with("limit=1") {
                    page.more = false;
                }
            }),
        ),
        case(
            "a page starts after the number asked for, keeps to the limit and says if more follow",
            "says that more follow a page that ends the log",
            pages(|_, request, page| {
                if request.target.ends_with("limit=2") {
                    page.more = !page.batches.is_empty();
                }
            }),
        ),
        case(
            "a page starts after the number asked for, keeps to the limit and says if more follow",
            "does not keep to the limit",
            pages(|server, request, page| {
                let log = log_of(server, request);
                if let ([only], true) = (&page.batches[..], request.target.ends_with("limit=1")) {
                    let seq = only.seq + 1;
                    let next = log.get(only.seq as usize).cloned();
                    page.batches
                        .extend(next.map(|envelope| StoredBatch { seq, envelope }));
                    page.more = (seq as usize) < log.len();
                }
            }),
        ),
        case(
            "a read at or past the head gives an empty page with no more to follow",
            "refuses a read past the head",
            Box::new(|server, request, response| {
                let head = log_of(server, request).len() as u64;
                let query = request.target.split_once('?').map(|(_, query)| query);
                match query.and_then(|q| ReadBatches::parse_query(q).ok()) {
                    Some(read) if read.after > head => refusal(MalformedRequest),
                    _ => response,
                }
            }),
        ),
        case(
            "a page holds no more envelopes than max_page_batches, whatever the limit asks",
            "serves longer pages than it states",
            states(|caps| caps.max_page_batches = Some(1)),
        ),
        case(
            "a page holds no more bytes than max_page_bytes, unless it is a single envelope",
            "serves more bytes than it states",
            states(|caps| caps.max_page_bytes = Some(2000)),
        ),
        case(
            EVERY_DEVICE,
            "says that an envelope matched in a read that named none",
            pages(|_, request, page| {
                page.matched |= conditional(request).is_none() && !page.batches.is_empty();
            }),
        ),
        case(
            MATCHED,
            "leaves out the envelope that matched without saying so",
            pages(|_, _, page| page.matched = false),
        ),
        case(
            MATCHED,
            "sends the envelope that matched all the same",
            pages(|server, request, page| {
                if let (true, Some(read)) = (page.matched, conditional(request)) {
                    let envelope = log_of(server, request)[read.after as usize - 1].clone();
                    let seq = read.after;
                    page.batches.insert(0, StoredBatch { seq, envelope });
                }
            }),
        ),
        case(
            MATCHED,
            "never says that more follow a page that matched",
            pages(|_, _, page| page.more &= !page.matched),
        ),
        case(
            MATCHED,
            "sends more than the limit after an envelope that matched",
            pages(|server, request, page| {
                let limit = conditional(request).and_then(|read| read.limit);
                if page.matched && page.batches.len() as u32 == limit.unwrap_or(0) {
                    follow_on(server, request, page, 1);
                }
            }),
        ),
        case(
            MATCHED,
            "keeps to max_page_batches only where no envelope matched",
            pages(|server, request, page| {
                let limit = conditional(request).and_then(|read| read.limit);
                if page.matched {
                    let room = limit.unwrap_or(0) as usize - page.batches.len();
                    follow_on(server, request, page, room);
                }
            }),
        ),
        bounded_in_bytes(
            MATCHED,
            "keeps to max_page_bytes only where no envelope matched",
            |page| !page.matched,
        ),
        case(
            UNMATCHED,
            "says that every envelope matched",
            pages(|_, request, page| {
                if let Some(read) = conditional(request) {
                    page.batches.retain(|b| b.seq > read.after);
                    page.more &= !page.batches.is_empty();
                    page.matched = true;
                }
            }),
        ),
        case(
            UNMATCHED,
            "leaves out an envelope that did not match",
            pages(|_, request, page| {
                if let Some(read) = conditional(request) {
                    page.batches.retain(|b| b.seq > read.after);
                    page.more &= !page.batches.is_empty();
                }
            }),
        ),
        case(UNMATCHED, "compares with a hash it was sent before", {
            let sent: Mutex<HashSet<String>> = Mutex::default();
            pages(move |_, request, page| {
                if let Some(read) = conditional(request)
                    && !sent.lock().unwrap().insert(request.target.clone())
                {
                    page.batches.retain(|b| b.seq > read.after);
                    page.more &= !page.batches.is_empty();
                    page.matched = true;
                }
            })
        }),
        case(
            "a read whose have is in any but the documented form is malformed_request",
            "takes a hash in upper case",
            serves(MalformedRequest, |r| r.target.contains("have=0A")),
        ),
        case(
            HAVE_REFUSED,
            "tells anyone who names an envelope whether it holds it",
            compares_before(Unauthenticated),
        ),
        case(
            HAVE_REFUSED,
            "compares an envelope for a device of another library",
            compares_before(UnknownDevice),
        ),
        case(
            HAVE_REFUSED,
            "compares an envelope before it checks the signature",
            compares_before(BadSignature),
        ),
        case(
            HAVE_REFUSED,
            "compares an envelope for the recovery key",
            compares_before(Forbidden),
        ),
        case(
            HAVE_REFUSED,
            "answers a replayed read that has the envelope",
            compares_before(ReplayedRequest),
        ),
        without_read_have(case(
            UNOFFERED,
            "passes over a have it does not offer to compare",
            serves(MalformedRequest, |r| conditional(r).is_some()),
        )),
        without_read_have(case(
            UNOFFERED,
            "says that an envelope matched although it does not offer to compare it",
            Box::new(|server, request, response| {
                if names_what_is_held(server, request) {
                    return answer(200, [1, 2, 0]);
                }
                response
            }),
        )),
        case(
            "what the log held stays at its number unchanged, for every device",
            "rewrites its first envelope once the log is long",
            pages(|server, request, page| {
                let long = log_of(server, request).len() > 14;
                for batch in page.batches.iter_mut().filter(|b| long && b.seq == 1) {
                    batch.envelope.reverse();
                }
            }),
        ),
        case(
            "what the log held stays at its number unchanged, for every device",
            "shows one device another log",
            {
                let first: Mutex<HashMap<String, String>> = Mutex::default();
                pages(move |server, request, page| {
                    let library = request.target.split("/batches").next().unwrap().to_owned();
                    let device = header(request, HEADER_DEVICE);
                    let mut first = first.lock().unwrap();
                    let reader = first.entry(library).or_insert_with(|| device.clone());
                    if *reader != device && log_of(server, request).len() > 14 {
                        for batch in page.batches.iter_mut().filter(|b| b.seq > 10) {
                            batch.envelope.reverse();
                        }
                    }
                })
            },
        ),
    ]
}

#[tokio::test]
async fn each_fault_in_the_log_fails_its_check() {
    find_out(broken_log_checks()).await;
}

/// A server that rewrites every device list it answers with.
fn lists(
    rewrite: impl Fn(&TestServer, &Request, &mut Vec<DeviceRecord>) + Send + Sync + 'static,
) -> Rewrite {
    Box::new(move |server, request, mut response| {
        let list = serde_json::from_slice::<Devices>(&response.body);
        if let (200..300, Ok(mut list)) = (response.status, list) {
            rewrite(server, request, &mut list.devices);
            response.body = serde_json::to_vec(&list).unwrap();
        }
        response
    })
}

/// A server that lists each key with the first wrap key it was added with, or with the last.
fn wrap_keys(keeps_first: bool) -> Rewrite {
    let kept: Mutex<HashMap<[u8; 32], Option<SignedWrapKey>>> = Mutex::default();
    lists(move |_, request, devices| {
        let mut kept = kept.lock().unwrap();
        if let Ok(add) = serde_json::from_slice::<AddDevice>(&request.body) {
            let wrap = kept.entry(add.device_key.to_bytes()).or_insert(add.wrap);
            if !keeps_first {
                *wrap = add.wrap;
            }
        }
        for device in devices {
            if let Some(wrap) = kept.get(device.public_key.as_bytes()) {
                device.wrap = *wrap;
            }
        }
    })
}

const LISTED: &str =
    "every key is listed in the order added, with the wrap key and proof it registered";
const LIMIT: &str =
    "a device past max_devices is device_limit, the recovery key and removed ones not counted";

fn broken_device_checks() -> Vec<Case> {
    use ErrorCode::*;

    vec![
        case(
            LISTED,
            "leaves the recovery key out of the list",
            lists(|_, _, devices| devices.retain(|d| !d.recovery)),
        ),
        case(
            LISTED,
            "does not mark the recovery key",
            lists(|_, _, devices| devices.iter_mut().for_each(|d| d.recovery = false)),
        ),
        case(
            LISTED,
            "drops the proof of membership",
            lists(|_, _, devices| devices.iter_mut().for_each(|d| d.member_proof = None)),
        ),
        case(
            LISTED,
            "drops the wrap key",
            lists(|_, _, devices| devices.iter_mut().for_each(|d| d.wrap = None)),
        ),
        case(
            LISTED,
            "lists the newest device first",
            lists(|_, _, devices| devices.reverse()),
        ),
        case(
            "adding a device that is listed succeeds and changes nothing",
            "takes a new wrap key for a device that is listed",
            wrap_keys(false),
        ),
        case(
            "a device whose wrap key it did not sign is invalid_proof and is not listed",
            "does not check who signed a wrap key",
            serves(InvalidProof, on(Endpoint::AddDevice)),
        ),
        case(
            "last_seen is the start of the hour of the key's last request",
            "shows the second a device was last seen",
            lists(|server, _, devices| {
                let now = server.time();
                let second = now + u64::from(now % 3600 == 0);
                devices.iter_mut().for_each(|d| d.last_seen = Some(second));
            }),
        ),
        case(
            "last_seen is the start of the hour of the key's last request",
            "never moves last_seen",
            lists(|_, _, devices| devices.iter_mut().for_each(|d| d.last_seen = Some(3600))),
        ),
        case(
            "removing the recovery key is forbidden, and removing a stranger changes nothing",
            "lets the recovery key be removed",
            serves(Forbidden, on(Endpoint::RemoveDevice)),
        ),
        case(
            "a device that is removed stays listed, marked removed, and its envelopes stay",
            "drops the record of a removed device",
            lists(|_, _, devices| devices.retain(|d| !d.removed)),
        ),
        case(
            "a removed device is device_removed on every route",
            "lets a removed device read the log",
            serves(DeviceRemoved, on(Endpoint::Read)),
        ),
        case(
            "a removed device is device_removed on every route",
            "recognises a held envelope before it looks whether its sender was removed",
            Box::new(|server, request, response| {
                let held = log_of(server, request).contains(&request.body);
                if held && code(&response) == Some(DeviceRemoved) {
                    return served(request);
                }
                response
            }),
        ),
        case(
            "a removed device is device_removed on a read with have, before the envelope is \
             compared",
            "compares an envelope for a removed device",
            compares_before(DeviceRemoved),
        ),
        case(
            "only a request the removed key signed learns that it was removed",
            "tells anyone who names a removed device that it was",
            {
                let removed: Mutex<HashSet<String>> = Mutex::default();
                Box::new(move |_, request, response| {
                    let device = header(request, HEADER_DEVICE);
                    let mut removed = removed.lock().unwrap();
                    match code(&response) {
                        Some(DeviceRemoved) => {
                            removed.insert(device);
                        }
                        Some(BadSignature) if removed.contains(&device) => {
                            return refusal(DeviceRemoved);
                        }
                        _ => {}
                    }
                    response
                })
            },
        ),
        case(
            "a removed device that is added again is served, with the wrap key and proof it sends",
            "keeps the wrap key a removed device had",
            wrap_keys(true),
        ),
        case(
            "a device may remove itself",
            "refuses a device that names itself",
            Box::new(|_, request, response| {
                let named = serde_json::from_slice::<RemoveDevice>(&request.body);
                match named {
                    Ok(named) if named.device.to_hex() == header(request, HEADER_DEVICE) => {
                        refusal(Forbidden)
                    }
                    _ => response,
                }
            }),
        ),
        case(LIMIT, "keeps to no limit", serves(DeviceLimit, anywhere)),
        case(
            LIMIT,
            "counts the devices that were removed",
            Box::new(|_, request, response| {
                let list = serde_json::from_slice::<Devices>(&response.body);
                match (Endpoint::of(request), list) {
                    (Endpoint::AddDevice, Ok(list)) if list.devices.len() > 9 => {
                        refusal(DeviceLimit)
                    }
                    _ => response,
                }
            }),
        ),
        case(
            "devices that edit apart converge, and one that joins later reads it all",
            "holds back the newest envelope",
            pages(|_, _, page| {
                if !page.more {
                    page.batches.pop();
                }
            }),
        ),
        case(
            "a client that is removed stops syncing until it joins again",
            "serves a removed device",
            serves(DeviceRemoved, anywhere),
        ),
    ]
}

#[tokio::test]
async fn each_fault_with_devices_fails_its_check() {
    find_out(broken_device_checks()).await;
}

/// A server that rewrites the JSON it answers `endpoint` with.
fn json_of(
    endpoint: Endpoint,
    rewrite: impl Fn(&mut serde_json::Value) + Send + Sync + 'static,
) -> Rewrite {
    Box::new(move |_, request, mut response| {
        if Endpoint::of(request) == endpoint && response.status == 200 {
            let mut body = serde_json::from_slice(&response.body).unwrap();
            rewrite(&mut body);
            response.body = body.to_string().into();
        }
        response
    })
}

const IN_CHUNKS: &str =
    "a file uploaded in chunks, in any order and resumed, is read back as it was sent";
const NOT_THERE: &str = "a blob never begun is blob_not_found and one not complete is not served";
const COMPLETING: &str =
    "a blob is completed only with every chunk and the digest of the chunks held";
const QUERY_AND_CLAIM: &str =
    "a query names the blobs that are complete, and a claim those that are not";
const MOST_IDS: &str =
    "a list of max_query_ids ids is accepted and one of more is malformed_request";
const CLAIMING: &str = "a claiming append is numbered and refused as any append is";
const CLAIMED_MATCHED: &str =
    "a read that has the envelope of a claiming append is matched at its number";
const STATUS: &str = "the status counts the stored bytes of files, complete or not";
const LARGEST: &str = "a blob larger than max_blob_bytes is blob_too_large";
const TOKENS: &str =
    "a token the server takes is answered with the status, and another is not_entitled";

fn broken_file_checks() -> Vec<Case> {
    use ErrorCode::*;

    let cases = vec![
        case(
            "a begin whose size and chunk count no file has is malformed_request",
            "takes any size and chunk count",
            serves(MalformedRequest, on(Endpoint::Begin)),
        ),
        case(
            IN_CHUNKS,
            "serves a chunk with a byte changed",
            Box::new(|_, request, mut response| {
                if Endpoint::of(request) == Endpoint::ChunkDown && response.status == 200 {
                    response.body[30] ^= 1;
                }
                response
            }),
        ),
        case(
            IN_CHUNKS,
            "does not say which chunks it holds",
            json_of(Endpoint::Begin, |state| {
                state["have"] = serde_json::json!([])
            }),
        ),
        case(
            "a complete blob never changes, and requests that would not change it succeed",
            "takes other bytes for a complete blob",
            serves(BlobMismatch, on(Endpoint::ChunkUp)),
        ),
        case(
            "a complete blob never changes, and requests that would not change it succeed",
            "refuses to complete a blob again",
            {
                let completed: Mutex<HashSet<String>> = Mutex::default();
                Box::new(move |_, request, response| {
                    let served = matches!(
                        (Endpoint::of(request), response.status),
                        (Endpoint::Whole, 200)
                    );
                    let blob = request.target.rsplit_once('/').unwrap().0.to_owned();
                    let mut completed = completed.lock().unwrap();
                    if served {
                        completed.insert(blob);
                    } else if Endpoint::of(request) == Endpoint::Complete
                        && completed.contains(&blob)
                    {
                        return refusal(BlobMismatch);
                    }
                    response
                })
            },
        ),
        case(
            COMPLETING,
            "completes a blob that lacks a chunk",
            serves(BlobIncomplete, on(Endpoint::Complete)),
        ),
        case(
            COMPLETING,
            "does not compare the digest",
            serves(BlobMismatch, on(Endpoint::Complete)),
        ),
        case(
            NOT_THERE,
            "serves a chunk of a blob that is not complete",
            serves(BlobIncomplete, on(Endpoint::ChunkDown)),
        ),
        case(
            NOT_THERE,
            "takes a chunk of a blob never begun",
            serves(BlobNotFound, on(Endpoint::ChunkUp)),
        ),
        case(
            "a chunk of the wrong length or past the last is malformed_request",
            "takes a chunk of any length",
            serves(MalformedRequest, on(Endpoint::ChunkUp)),
        ),
        case(
            "a chunk longer than any can be is too_large",
            "calls a chunk that is too long malformed",
            mistakes(TooLarge, MalformedRequest, anywhere),
        ),
        case(
            LARGEST,
            "takes a larger blob than it states",
            states(|caps| caps.max_blob_bytes = Some(5 << 20)),
        ),
        case(
            "a blob of one chunk is stored whole in one request",
            "answers with another size",
            json_of(Endpoint::Whole, |info| info["size"] = 41.into()),
        ),
        case(
            "a library's blobs are not shown to another library",
            "looks for a blob in every library",
            {
                let stored: Mutex<HashMap<String, Response>> = Mutex::default();
                Box::new(move |_, request, response| {
                    let blob = request.target.split("/blobs/").nth(1).unwrap_or("");
                    let mut stored = stored.lock().unwrap();
                    match (Endpoint::of(request), response.status) {
                        (Endpoint::Whole, 200) => {
                            let blob = blob.trim_end_matches("/whole").to_owned();
                            stored.insert(blob, response.clone());
                        }
                        (Endpoint::Blob, 404) => {
                            return stored.get(blob).cloned().unwrap_or(response);
                        }
                        _ => {}
                    }
                    response
                })
            },
        ),
        case(
            QUERY_AND_CLAIM,
            "says that it holds nothing complete",
            json_of(Endpoint::Query, |named| {
                named["complete"] = serde_json::json!([])
            }),
        ),
        case(
            QUERY_AND_CLAIM,
            "says that nothing claimed is missing",
            json_of(Endpoint::Claim, |named| {
                named["missing"] = serde_json::json!([])
            }),
        ),
        case(
            MOST_IDS,
            "takes a list of any length",
            serves(MalformedRequest, on(Endpoint::Query)),
        ),
        case(
            MOST_IDS,
            "takes fewer ids than it states",
            states(|caps| caps.max_query_ids = Some(65)),
        ),
        case(
            CLAIMING,
            "answers a claiming append without a number of its own",
            Box::new(|_, request, response| match Endpoint::of(request) {
                Endpoint::ClaimingAppend if response.status == 200 => served(request),
                _ => response,
            }),
        ),
        case(
            CLAIMING,
            "does not check the signature of an envelope with claims",
            serves(EnvelopeBadSignature, on(Endpoint::ClaimingAppend)),
        ),
        case(
            CLAIMED_MATCHED,
            "keeps the hash of a claiming append's body in place of its envelope's",
            {
                let claiming: Mutex<HashSet<Vec<u8>>> = Mutex::default();
                Box::new(move |server, request, mut response| {
                    let mut claiming = claiming.lock().unwrap();
                    if Endpoint::of(request) == Endpoint::ClaimingAppend && response.status == 200 {
                        let append = ClaimingAppend::decode(&request.body).unwrap();
                        claiming.insert(append.envelope);
                    }
                    if let (200, Some(read)) = (response.status, conditional(request)) {
                        let mut page = BatchPage::decode(&response.body).unwrap();
                        let at = read.after as usize;
                        let held = log_of(server, request);
                        if page.matched && claiming.contains(&held[at - 1]) {
                            // The page a read from one before gets.
                            let (seq, envelope) = (read.after, held[at - 1].clone());
                            page.batches.insert(0, StoredBatch { seq, envelope });
                            page.batches.truncate(read.limit.unwrap() as usize);
                            page.more = at - 1 + page.batches.len() < held.len();
                            page.matched = false;
                            response.body = page.encode();
                        }
                    }
                    response
                })
            },
        ),
        case(
            "a position past the head is malformed_request, to settle at or to retire through",
            "lets a device settle past the head",
            serves(MalformedRequest, on(Endpoint::Settled)),
        ),
        case(
            "settling again or lower, and retiring a blob not held, succeed and change nothing",
            "refuses to retire a blob it does not hold",
            Box::new(|_, request, response| match Endpoint::of(request) {
                Endpoint::Retire if response.status == 204 => refusal(BlobNotFound),
                _ => response,
            }),
        ),
        case(
            STATUS,
            "counts no file",
            json_of(Endpoint::Status, |status| status["used_bytes"] = 0.into()),
        ),
        case(
            TOKENS,
            "takes any token once the library exists",
            serves(NotEntitled, on(Endpoint::Entitlement)),
        ),
    ];
    for case in &cases {
        case.server.offer_files(true);
    }
    cases
}

#[tokio::test]
async fn each_fault_with_files_fails_its_check() {
    find_out(broken_file_checks()).await;
}

/// `TestServer` states no largest blob, so a server around it keeps to one.
#[tokio::test]
async fn a_server_that_keeps_to_its_largest_blob_passes() {
    let states = states(|caps| caps.max_blob_bytes = Some(5 << 20));
    let bounded = Broken {
        server: full(),
        fault: Box::new(move |server, request, response| {
            let begun = serde_json::from_slice::<BlobInfo>(&request.body);
            match (Endpoint::of(request), begun) {
                (Endpoint::Begin, Ok(info)) if info.is_valid() && info.size > 5 << 20 => {
                    refusal(ErrorCode::BlobTooLarge)
                }
                _ => states(server, request, response),
            }
        }),
    };
    let report = run(&bounded, &bounded.server, false).await;
    assert!(report.passed(), "{report}");
    let found = report.checks.iter().find(|c| c.name == LARGEST).unwrap();
    assert_eq!(found.outcome, Outcome::Passed);
}

#[tokio::test]
async fn a_server_that_bounds_its_pages_in_bytes_passes() {
    let Case {
        server, rewrite, ..
    } = bounded_in_bytes("", "", |_| true);
    let bounded = Broken {
        server,
        fault: rewrite,
    };
    let report = run(&bounded, &bounded.server, false).await;
    assert!(report.passed(), "{report}");
    let name = "a page holds no more bytes than max_page_bytes, unless it is a single envelope";
    for name in [name, MATCHED] {
        let found = report.checks.iter().find(|c| c.name == name).unwrap();
        assert_eq!(found.outcome, Outcome::Passed);
    }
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
const APPENDS: &str = "appends sent at once take one number each and leave no gap";

/// A server that goes wrong only where requests alike in `key` are answered at once: each but the
/// first gets the answer `fault` makes of its own.
struct Racing {
    server: TestServer,
    key: fn(&Request) -> String,
    fault: fn(&Request, Response) -> Response,
    answering: Mutex<HashMap<String, usize>>,
}

impl Transport for Racing {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let key = (self.key)(&request);
        let racing = {
            let mut answering = self.answering.lock().unwrap();
            let count = answering.entry(key.clone()).or_default();
            *count += 1;
            *count > 1
        };
        let response = self.server.send(request.clone()).await?;
        tokio::task::yield_now().await;
        *self.answering.lock().unwrap().get_mut(&key).unwrap() -= 1;
        Ok(if racing {
            (self.fault)(&request, response)
        } else {
            response
        })
    }
}

/// The checks that fail against a server that goes wrong only at once.
async fn failed_racing(
    key: fn(&Request) -> String,
    fault: fn(&Request, Response) -> Response,
) -> Vec<&'static str> {
    let racing = Racing {
        server: TestServer::new(),
        key,
        fault,
        answering: Mutex::default(),
    };
    let report = run(&racing, &racing.server, false).await;
    let failed = |c: &&Check| matches!(c.outcome, Outcome::Failed(_));
    report
        .checks
        .iter()
        .filter(failed)
        .map(|c| c.name)
        .collect()
}

#[tokio::test]
async fn a_server_that_records_a_nonce_too_late_is_found_out() {
    let failed = failed_racing(
        |request| header(request, HEADER_SIGNATURE),
        |request, response| match code(&response) {
            Some(ErrorCode::ReplayedRequest) => served(request),
            _ => response,
        },
    );
    assert_eq!(failed.await, [COPIES]);
}

#[tokio::test]
async fn a_server_that_gives_two_appends_one_number_is_found_out() {
    let failed = failed_racing(
        |request| request.target.clone(),
        |request, response| match Endpoint::of(request) {
            Endpoint::Append if response.status == 200 => {
                let Appended { seq } = serde_json::from_slice(&response.body).unwrap();
                answer(200, format!(r#"{{"seq": {}}}"#, seq - 1))
            }
            _ => response,
        },
    );
    assert_eq!(failed.await, [APPENDS]);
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
    let broken = [
        broken_request_checks(),
        broken_log_checks(),
        broken_device_checks(),
        broken_file_checks(),
    ];
    let shown: BTreeSet<&str> = broken
        .iter()
        .flatten()
        .map(|c| c.check)
        .chain([COPIES, APPENDS])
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

/// Whatever a server does with appends, the checks that need envelopes in the log say so.
#[tokio::test]
async fn a_server_whose_log_stays_short_fails_the_checks_that_read_it() {
    const PAGES: &str =
        "a page starts after the number asked for, keeps to the limit and says if more follow";
    let refusing = full();
    refusing.refuse_appends(Some(ErrorCode::LibraryFull));
    let shows = |envelopes| {
        let server = full();
        server.lag_reads(Some(envelopes));
        server
    };
    for (what, server, failing) in [
        (
            "refuses every append",
            refusing,
            &[PAGES, MATCHED, UNMATCHED][..],
        ),
        ("shows an empty log", shows(0), &[PAGES, MATCHED, UNMATCHED]),
        ("shows one envelope", shows(1), &[MATCHED, UNMATCHED]),
    ] {
        let report = run(&server, &server, false).await;
        assert!(!report.passed(), "{what}: {report}");
        for name in failing {
            let found = report.checks.iter().find(|c| c.name == *name);
            let outcome = &found.unwrap().outcome;
            assert!(
                matches!(outcome, Outcome::Failed(why) if why.contains("this check needs")),
                "{what}: {name:?}: {outcome:?}"
            );
        }
    }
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
