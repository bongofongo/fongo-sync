//! What the checks share: requests signed as a device signs them or not quite so, and the
//! judgement of an answer.

use std::future::poll_fn;
use std::task::Poll;

use fongo_sync_client::protocol::api::{
    AddDevice, Appended, BatchPage, BlobIds, BlobInfo, CAPABILITIES_PATH, Capabilities,
    ClaimingAppend, CompleteBlob, CreateLibrary, Devices, Entitlement, ErrorCode, LIBRARIES_PATH,
    ReadBatches, RemoveDevice, RetireBlobs, Route, Settled, StoredBatch, batches_path,
    devices_path,
};
use fongo_sync_client::protocol::{
    BlobId, DeviceId, HEADER_DEVICE, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP, LibraryId,
    PROTOCOL_VERSION, SigningKey, encode_batch, random_nonce, random_request_nonce, seal,
    sealed_len, sign_request,
};
use fongo_sync_client::sqlite::core::{Change, Gid, Hlc, Value};
use fongo_sync_client::{Credentials, Method, Request, Response, Transport};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::Options;

const RANDOM: &str = "the operating system gives random bytes";

/// Why a check ended before its end.
pub(super) enum Stop {
    Failed(String),
    Skipped(String),
}

pub(super) type Checked<V = ()> = Result<V, Stop>;

pub(super) fn failed<V>(why: impl Into<String>) -> Checked<V> {
    Err(Stop::Failed(why.into()))
}

pub(super) fn skipped<V>(why: impl Into<String>) -> Checked<V> {
    Err(Stop::Skipped(why.into()))
}

/// Fails with `why` unless `holds`.
pub(super) fn ensure(holds: bool, why: impl FnOnce() -> String) -> Checked {
    if holds { Ok(()) } else { failed(why()) }
}

pub(super) fn get(target: impl Into<String>) -> Request {
    Request {
        method: Method::Get,
        target: target.into(),
        headers: Vec::new(),
        body: Vec::new(),
    }
}

pub(super) fn post(target: impl Into<String>, body: impl Into<Vec<u8>>) -> Request {
    Request {
        method: Method::Post,
        target: target.into(),
        headers: vec![("content-type", "application/octet-stream".to_owned())],
        body: body.into(),
    }
}

pub(super) fn post_json(target: impl Into<String>, body: &impl Serialize) -> Request {
    post_text(
        target,
        &serde_json::to_string(body).expect("protocol messages serialise"),
    )
}

/// A `POST` of `body` as JSON, which it need not be.
pub(super) fn post_text(target: impl Into<String>, body: &str) -> Request {
    Request {
        headers: vec![("content-type", "application/json".to_owned())],
        ..post(target, body)
    }
}

/// `request` signed by `key` at `timestamp` with `nonce`.
pub(super) fn sign_at(
    key: &SigningKey,
    mut request: Request,
    timestamp: u64,
    nonce: [u8; 16],
) -> Request {
    let auth = sign_request(
        key,
        request.method.as_str(),
        &request.target,
        &request.body,
        timestamp,
        nonce,
    );
    request.headers.extend(auth.headers());
    request
}

/// `request` with the header `name` replaced by `value`, or left out.
pub(super) fn with_header(
    mut request: Request,
    name: &'static str,
    value: Option<&str>,
) -> Request {
    request.headers.retain(|(n, _)| *n != name);
    request
        .headers
        .extend(value.map(|value| (name, value.to_owned())));
    request
}

pub(super) fn header<'r>(request: &'r Request, name: &str) -> &'r str {
    request
        .headers
        .iter()
        .find(|(n, _)| *n == name)
        .map_or("", |(_, value)| value)
}

/// `request` with one digit of its signature changed.
pub(super) fn forged(request: Request) -> Request {
    let mut signature = header(&request, HEADER_SIGNATURE).to_owned();
    let other = if signature.starts_with('0') { "1" } else { "0" };
    signature.replace_range(..1, other);
    with_header(request, HEADER_SIGNATURE, Some(&signature))
}

pub(super) const SIGNED_HEADERS: [&str; 4] = [
    HEADER_DEVICE,
    HEADER_TIMESTAMP,
    HEADER_NONCE,
    HEADER_SIGNATURE,
];

pub(super) fn random_16() -> [u8; 16] {
    random_request_nonce().expect(RANDOM)
}

pub(super) fn random_blob() -> BlobId {
    let mut id = [0; 32];
    id[..16].copy_from_slice(&random_16());
    id[16..].copy_from_slice(&random_16());
    BlobId(id)
}

pub(super) fn new_credentials() -> Credentials {
    Credentials::for_new_library().expect(RANDOM)
}

/// Credentials of a device yet to join the library of `member`.
pub(super) fn another_device(member: &Credentials) -> Credentials {
    Credentials::for_new_device(member.library().clone()).expect(RANDOM)
}

/// The request that adds the device of `credentials` to its library.
pub(super) fn adding(credentials: &Credentials) -> AddDevice {
    let wrap = credentials.wrap_key().expect("new credentials have one");
    AddDevice::with_wrap_key(credentials.library_id(), credentials.device(), wrap)
        .with_member_proof(credentials.library())
        .expect("the wrap key is signed for these keys' library")
}

fn change(field: &str, text: String) -> Change {
    Change {
        collection: "conformance".to_owned(),
        gid: Gid(random_16()),
        field: field.to_owned(),
        value: Value::Text(text),
        clock: Hlc::zero(Gid(random_16())),
    }
}

/// An envelope the device of `by` seals, unlike any other.
pub(super) fn envelope(by: &Credentials) -> Vec<u8> {
    sealed(by, change("text", "a check".to_owned()))
}

fn sealed(by: &Credentials, change: Change) -> Vec<u8> {
    let nonce = random_nonce().expect(RANDOM);
    seal(&[change], by.library(), by.epoch(), by.device(), nonce)
}

/// An envelope of exactly `len` bytes, or `None` where that is too few for one.
pub(super) fn envelope_of(by: &Credentials, len: usize) -> Option<Vec<u8>> {
    // Lengths inside grow by a byte at some sizes, which can step over `len` for one field name.
    ["t", "te", "tex"].into_iter().find_map(|field| {
        let size = |text: usize| sealed_len(encode_batch(&[change(field, "x".repeat(text))]).len());
        let mut text = len.checked_sub(size(0))?;
        for _ in 0..4 {
            text = text.checked_sub(size(text).saturating_sub(len))?;
        }
        (size(text) == len).then(|| sealed(by, change(field, "x".repeat(text))))
    })
}

/// A request and its answer, for a check to judge.
pub(super) struct Exchange {
    /// What was sent, for a person to read.
    sent: String,
    pub(super) response: Response,
}

impl Exchange {
    pub(super) fn is_success(&self) -> bool {
        (200..300).contains(&self.response.status)
    }

    /// What came back in place of `expected`.
    pub(super) fn unexpected(&self, expected: &str) -> Stop {
        let body = &self.response.body;
        let body = match std::str::from_utf8(body) {
            Ok(text) => text.chars().take(300).collect(),
            Err(_) => format!("{} bytes that are not text", body.len()),
        };
        Stop::Failed(format!(
            "sent {}; expected {expected}; got status {} with body: {body}",
            self.sent, self.response.status
        ))
    }

    pub(super) fn body(self) -> Checked<Vec<u8>> {
        if self.is_success() {
            Ok(self.response.body)
        } else {
            Err(self.unexpected("success"))
        }
    }

    pub(super) fn json<V: DeserializeOwned>(self) -> Checked<V> {
        if !self.is_success() {
            return Err(self.unexpected("success"));
        }
        serde_json::from_slice(&self.response.body)
            .map_err(|error| self.unexpected(&format!("the documented JSON ({error})")))
    }

    /// Passes where the request was refused with one of `codes`: with the code's own status, and
    /// the error body the contract describes.
    pub(super) fn refused(&self, codes: &[ErrorCode]) -> Checked {
        let expected = || {
            let codes: Vec<String> = codes
                .iter()
                .map(|code| format!("{} ({})", code.as_str(), code.status()))
                .collect();
            format!("the error {}", codes.join(" or "))
        };
        let body: Option<serde_json::Value> = serde_json::from_slice(&self.response.body).ok();
        let text = |field: &str| body.as_ref()?.get(field)?.as_str();
        let matches = codes
            .iter()
            .any(|c| text("code") == Some(c.as_str()) && self.response.status == c.status());
        if matches && text("message").is_some() {
            Ok(())
        } else {
            Err(self.unexpected(&expected()))
        }
    }
}

/// A library made for checks, and two of its devices.
pub(super) struct Library {
    pub(super) id: LibraryId,
    pub(super) first: Credentials,
    pub(super) second: Credentials,
}

/// A server under check.
pub(super) struct Suite<'a, T> {
    pub(super) transport: &'a T,
    pub(super) options: Options<'a>,
    pub(super) caps: Capabilities,
}

impl<'a, T: Transport> Suite<'a, T> {
    /// Reads the server's capabilities.
    pub(super) async fn new(transport: &'a T, options: Options<'a>) -> Checked<Suite<'a, T>> {
        let exchange = exchange(transport, "an unsigned request", get(CAPABILITIES_PATH)).await?;
        let caps: Capabilities = exchange.json()?;
        ensure(caps.serves(PROTOCOL_VERSION), || {
            format!("the capabilities do not name protocol version {PROTOCOL_VERSION}: {caps:?}")
        })?;
        ensure(caps.serves(caps.protocol_version), || {
            format!("protocol_versions lacks protocol_version: {caps:?}")
        })?;
        Ok(Suite {
            transport,
            options,
            caps,
        })
    }

    pub(super) fn now(&self) -> u64 {
        (self.options.now)()
    }

    /// Sends `request` as it is; `what` says what it is, for a failure.
    pub(super) async fn send(&self, what: &str, request: Request) -> Checked<Exchange> {
        exchange(self.transport, what, request).await
    }

    /// `request` signed by `key` now, with a new nonce.
    pub(super) fn sign(&self, key: &SigningKey, request: Request) -> Request {
        sign_at(key, request, self.now(), random_16())
    }

    /// Signs `request` with `key` and sends it.
    pub(super) async fn ask(
        &self,
        what: &str,
        key: &SigningKey,
        request: Request,
    ) -> Checked<Exchange> {
        self.send(what, self.sign(key, request)).await
    }

    /// Sends every request before waiting for any answer.
    pub(super) async fn at_once(
        &self,
        what: &str,
        requests: Vec<Request>,
    ) -> Checked<Vec<Exchange>> {
        let mut waiting: Vec<_> = requests
            .into_iter()
            .map(|request| (Box::pin(self.send(what, request)), None))
            .collect();
        poll_fn(|cx| {
            let mut done = true;
            for (future, answer) in &mut waiting {
                if answer.is_none() {
                    match future.as_mut().poll(cx) {
                        Poll::Ready(ready) => *answer = Some(ready),
                        Poll::Pending => done = false,
                    }
                }
            }
            if done { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
        waiting
            .into_iter()
            .map(|(_, answer)| answer.expect("every request was answered"))
            .collect()
    }

    /// The request that creates the library of `credentials`, with an entitlement where the
    /// server wants one.
    pub(super) fn creating(&self, credentials: &Credentials) -> CreateLibrary {
        let library = credentials.library();
        let recovery = library.recovery_signing_key().verifying_key();
        let wrap = credentials.wrap_key().expect("new credentials have one");
        CreateLibrary {
            entitlement: self.options.entitlement.map(|token| token(library.id)),
            ..CreateLibrary::with_wrap_key(library.id, credentials.device(), recovery, wrap)
                .with_member_proof(library)
                .expect("the request is made for these keys' library")
        }
    }

    pub(super) async fn create(&self, credentials: &Credentials) -> Checked<Devices> {
        let request = post_json(LIBRARIES_PATH, &self.creating(credentials));
        self.ask("a new library", credentials.device(), request)
            .await?
            .json()
    }

    /// A new library with two devices, the second added with the recovery key as one that joins is.
    pub(super) async fn library(&self) -> Checked<Library> {
        let first = new_credentials();
        self.create(&first).await?;
        let second = another_device(&first);
        self.add(
            &first.library().recovery_signing_key(),
            first.library_id(),
            &adding(&second),
        )
        .await?;
        Ok(Library {
            id: first.library_id(),
            first,
            second,
        })
    }

    pub(super) async fn add(
        &self,
        key: &SigningKey,
        library: LibraryId,
        add: &AddDevice,
    ) -> Checked<Devices> {
        self.ask("a new device", key, post_json(devices_path(library), add))
            .await?
            .json()
    }

    pub(super) async fn devices(&self, by: &Credentials) -> Checked<Devices> {
        let request = get(devices_path(by.library_id()));
        self.ask("a request for the device list", by.device(), request)
            .await?
            .json()
    }

    /// A well-formed request, not yet signed, to each route the server offers to devices alone.
    pub(super) fn device_routes(&self, by: &Credentials) -> Vec<Request> {
        let library = by.library_id();
        let blob = random_blob();
        let mut requests = vec![
            get(ReadBatches {
                after: 0,
                limit: None,
                have: None,
            }
            .target(library)),
            post(batches_path(library), envelope(by)),
        ];
        if self.caps.device_removal {
            // An id no library lists, so that a server that serves this removes nothing.
            let device = DeviceId(random_16());
            let path = Route::RemoveDevice(library).path();
            requests.push(post_json(path, &RemoveDevice { device }));
        }
        if self.caps.blobs {
            let ids = vec![blob];
            let claiming = ClaimingAppend {
                ids: ids.clone(),
                envelope: envelope(by),
            };
            let info = BlobInfo {
                size: 41,
                chunks: 1,
            };
            let digest = CompleteBlob { digest: [0; 32] };
            let token = Entitlement {
                entitlement: "conformance".to_owned(),
            };
            let asked = BlobIds { ids: ids.clone() };
            let retired = RetireBlobs { through: 0, ids };
            requests.extend([
                post(Route::BatchesClaiming(library).path(), claiming.encode()),
                post_json(Route::Blob(library, blob).path(), &info),
                get(Route::Blob(library, blob).path()),
                post(Route::BlobChunk(library, blob, 0).path(), [0; 41]),
                get(Route::BlobChunk(library, blob, 0).path()),
                post_json(Route::BlobComplete(library, blob).path(), &digest),
                post(Route::BlobWhole(library, blob).path(), [0; 41]),
                post_json(Route::BlobsQuery(library).path(), &asked),
                post_json(Route::BlobsClaim(library).path(), &asked),
                post_json(Route::BlobsRetire(library).path(), &retired),
                post_json(Route::Settled(library).path(), &Settled { seq: 0 }),
                get(Route::Status(library).path()),
                post_json(Route::Entitlement(library).path(), &token),
            ]);
        }
        requests
    }

    /// Appends `envelope` as the device of `by`; the number it was given.
    pub(super) async fn append(&self, by: &Credentials, envelope: &[u8]) -> Checked<u64> {
        let request = post(batches_path(by.library_id()), envelope);
        let appended: Appended = self
            .ask("an envelope", by.device(), request)
            .await?
            .json()?;
        Ok(appended.seq)
    }

    /// One page of the log, which has to start after `after` and have no gaps.
    pub(super) async fn page(
        &self,
        by: &Credentials,
        after: u64,
        limit: Option<u32>,
    ) -> Checked<BatchPage> {
        let have = None;
        let (page, _) = self.read(by, ReadBatches { after, limit, have }).await?;
        ensure(!page.matched, || {
            format!("a page read after {after} without `have` says that an envelope matched")
        })?;
        Ok(page)
    }

    /// The page `read` gets, which has to go on without gaps from where it says it starts, and its
    /// bytes.
    pub(super) async fn read(
        &self,
        by: &Credentials,
        read: ReadBatches,
    ) -> Checked<(BatchPage, Vec<u8>)> {
        let request = get(read.target(by.library_id()));
        let exchange = self
            .ask("a request for a page of the log", by.device(), request)
            .await?;
        if !exchange.is_success() {
            return Err(exchange.unexpected("a page"));
        }
        let page = BatchPage::decode(&exchange.response.body)
            .map_err(|error| exchange.unexpected(&format!("the documented page ({error})")))?;
        let after = match read.have {
            Some(_) if !page.matched => read.after - 1,
            _ => read.after,
        };
        let numbers: Vec<u64> = page.batches.iter().map(|b| b.seq).collect();
        ensure(
            numbers.iter().zip(after + 1..).all(|(n, at)| *n == at),
            || format!("a page read after {after} holds envelopes numbered {numbers:?}"),
        )?;
        ensure(!(page.more && page.batches.is_empty()), || {
            format!("an empty page read after {after} says that more follow")
        })?;
        Ok((page, exchange.response.body))
    }

    /// The whole log, as the device of `by` reads it.
    pub(super) async fn log(&self, by: &Credentials) -> Checked<Vec<StoredBatch>> {
        let mut log = Vec::new();
        loop {
            let page = self.page(by, log.len() as u64, None).await?;
            log.extend(page.batches);
            if !page.more {
                return Ok(log);
            }
        }
    }
}

async fn exchange<T: Transport>(transport: &T, what: &str, request: Request) -> Checked<Exchange> {
    let sent = format!(
        "{what} ({} {}, {} bytes)",
        request.method.as_str(),
        request.target,
        request.body.len()
    );
    match transport.send(request).await {
        Ok(response) => Ok(Exchange { sent, response }),
        Err(error) => failed(format!("sent {sent}; got no answer: {error}")),
    }
}
