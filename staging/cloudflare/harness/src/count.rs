//! A transport that counts what passes through it, and remembers the last exchanges, so that a
//! failure can be reported with what the server answered.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use fongo_sync_client::{Method, Request, Response, Transport, TransportError};

/// Exchanges kept as evidence.
const KEPT: usize = 12;
/// Bytes of a refusal's body kept with it.
const BODY_KEPT: usize = 500;

pub const READ_LOG: &str = "GET /v1/libraries/{library}/batches";
pub const APPEND: &str = "POST /v1/libraries/{library}/batches";
pub const APPEND_CLAIMING: &str = "POST /v1/libraries/{library}/batches/claiming";
pub const SEND_CHUNK: &str = "POST /v1/libraries/{library}/blobs/{blob}/chunks/{n}";
pub const QUERY: &str = "POST /v1/libraries/{library}/blobs/query";
pub const CLAIM: &str = "POST /v1/libraries/{library}/blobs/claim";
pub const READ_CHUNK: &str = "GET /v1/libraries/{library}/blobs/{blob}/chunks/{n}";

/// What was asked of one route, or of all of them.
#[derive(Debug, Clone, Default)]
pub struct Tally {
    pub requests: u64,
    /// Bytes of the requests' bodies, headers left out.
    pub up: u64,
    /// Bytes of the answers' bodies, headers left out.
    pub down: u64,
    /// By `2xx`, `4xx` and so on, `no answer`, or `given up` where the sync was dropped meanwhile.
    pub statuses: BTreeMap<String, u64>,
    /// The sum of the time each request took.
    pub waited: Duration,
}

impl Tally {
    pub fn add(&mut self, other: &Tally) {
        self.requests += other.requests;
        self.up += other.up;
        self.down += other.down;
        self.waited += other.waited;
        for (class, n) in &other.statuses {
            *self.statuses.entry(class.clone()).or_default() += n;
        }
    }
}

/// What several [`Counted`] transports share.
#[derive(Debug, Default)]
pub struct Log {
    /// By method and shape of the path.
    routes: BTreeMap<String, Tally>,
    last: VecDeque<String>,
    /// Requests that were not reads, since the start.
    writes: u64,
    /// Requests of each device, since the start.
    devices: BTreeMap<&'static str, u64>,
}

pub type SharedLog = Arc<Mutex<Log>>;

pub fn locked(log: &SharedLog) -> MutexGuard<'_, Log> {
    log.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Log {
    /// What was counted since the last call.
    pub fn take(&mut self) -> BTreeMap<String, Tally> {
        std::mem::take(&mut self.routes)
    }

    /// What was asked of `route` since the last [`Log::take`].
    pub fn of(&self, route: &str) -> Tally {
        self.routes.get(route).cloned().unwrap_or_default()
    }

    /// The routes asked since the last [`Log::take`].
    pub fn routes(&self) -> impl Iterator<Item = &str> {
        self.routes.keys().map(String::as_str)
    }

    /// What was asked of all routes since the last [`Log::take`].
    pub fn total(&self) -> Tally {
        let mut total = Tally::default();
        self.routes.values().for_each(|tally| total.add(tally));
        total
    }

    pub fn last(&self) -> impl Iterator<Item = &str> {
        self.last.iter().map(String::as_str)
    }

    pub fn writes(&self) -> u64 {
        self.writes
    }

    /// What `device` asked for since the start.
    pub fn asked_by(&self, device: &str) -> u64 {
        self.devices.get(device).copied().unwrap_or(0)
    }
}

/// `target` without its query and with a word for each id and index, so that requests to one route
/// are counted together.
fn shape(target: &str) -> String {
    let path = target.split('?').next().unwrap_or(target);
    let hex = |part: &str| part.bytes().all(|b| b.is_ascii_hexdigit());
    path.split('/')
        .map(|part| match part.len() {
            32 if hex(part) => "{library}",
            64 if hex(part) => "{blob}",
            1.. if part.bytes().all(|b| b.is_ascii_digit()) => "{n}",
            _ => part,
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// One device's way to the server.
pub struct Counted<T> {
    pub device: &'static str,
    pub inner: T,
    pub log: SharedLog,
}

/// A request on its way, which is counted when it is answered, and also when it is given up.
struct Underway<'a> {
    log: &'a SharedLog,
    device: &'static str,
    route: String,
    asked: String,
    write: bool,
    up: u64,
    begun: Instant,
    /// The class of its answer, the length of that, and what is told of it.
    answer: (String, u64, String),
}

impl Drop for Underway<'_> {
    fn drop(&mut self) {
        let (class, down, told) = std::mem::take(&mut self.answer);
        let mut log = locked(self.log);
        log.writes += u64::from(self.write);
        *log.devices.entry(self.device).or_default() += 1;
        let route = std::mem::take(&mut self.route);
        log.routes.entry(route).or_default().add(&Tally {
            requests: 1,
            up: self.up,
            down,
            statuses: BTreeMap::from([(class, 1)]),
            waited: self.begun.elapsed(),
        });
        if log.last.len() == KEPT {
            log.last.pop_front();
        }
        log.last.push_back(format!("{} -> {told}", self.asked));
    }
}

impl<T: Transport> Transport for Counted<T> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let given_up = "given up before it was answered".to_owned();
        let mut underway = Underway {
            log: &self.log,
            device: self.device,
            route: format!("{} {}", request.method.as_str(), shape(&request.target)),
            asked: format!(
                "{}: {} {} ({} bytes)",
                self.device,
                request.method.as_str(),
                request.target,
                request.body.len()
            ),
            write: request.method != Method::Get,
            up: request.body.len() as u64,
            begun: Instant::now(),
            answer: ("given up".to_owned(), 0, given_up),
        };
        let answer = self.inner.send(request).await;
        underway.answer = match &answer {
            Ok(answer) => {
                let mut told = format!("{} ({} bytes)", answer.status, answer.body.len());
                if answer.status >= 300 {
                    let body = &answer.body[..answer.body.len().min(BODY_KEPT)];
                    told += &format!(" {} {:?}", String::from_utf8_lossy(body), answer.headers);
                }
                let class = format!("{}xx", answer.status / 100);
                (class, answer.body.len() as u64, told)
            }
            Err(error) => ("no answer".to_owned(), 0, format!("no answer: {error:?}")),
        };
        answer
    }
}

#[cfg(test)]
mod tests {
    use super::shape;

    #[test]
    fn a_shape_names_no_id_index_or_query() {
        let (library, blob) = ("0a".repeat(16), "b1".repeat(32));
        for (target, wanted) in [
            ("/v1/capabilities".to_owned(), "/v1/capabilities"),
            (
                format!("/v1/libraries/{library}/batches?after=3"),
                "/v1/libraries/{library}/batches",
            ),
            (
                format!("/v1/libraries/{library}/blobs/{blob}/chunks/12"),
                "/v1/libraries/{library}/blobs/{blob}/chunks/{n}",
            ),
        ] {
            assert_eq!(shape(&target), wanted);
        }
    }
}
