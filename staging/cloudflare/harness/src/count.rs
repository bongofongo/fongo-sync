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
pub const SEND_CHUNK: &str = "POST /v1/libraries/{library}/blobs/{blob}/chunks/{n}";
pub const READ_CHUNK: &str = "GET /v1/libraries/{library}/blobs/{blob}/chunks/{n}";

/// What was asked of one route, or of all of them.
#[derive(Debug, Clone, Default)]
pub struct Tally {
    pub requests: u64,
    /// Bytes of the requests' bodies, headers left out.
    pub up: u64,
    /// Bytes of the answers' bodies, headers left out.
    pub down: u64,
    /// By `2xx`, `4xx` and so on, or `no answer`.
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

impl<T: Transport> Transport for Counted<T> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let route = format!("{} {}", request.method.as_str(), shape(&request.target));
        let asked = format!(
            "{}: {} {} ({} bytes)",
            self.device,
            request.method.as_str(),
            request.target,
            request.body.len()
        );
        let write = request.method != Method::Get;
        let up = request.body.len() as u64;
        let begun = Instant::now();
        let answer = self.inner.send(request).await;
        let (class, down, answered) = match &answer {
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
        let mut log = locked(&self.log);
        log.writes += u64::from(write);
        log.routes.entry(route).or_default().add(&Tally {
            requests: 1,
            up,
            down,
            statuses: BTreeMap::from([(class, 1)]),
            waited: begun.elapsed(),
        });
        if log.last.len() == KEPT {
            log.last.pop_front();
        }
        log.last.push_back(format!("{asked} -> {answered}"));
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
