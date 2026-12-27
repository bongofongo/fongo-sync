//! The checks of `docs/self-hosting.md`, "Files (blobs)", for a server that offers them.

use fongo_sync_client::protocol::api::{
    Appended, BlobDigest, BlobIds, BlobInfo, BlobState, ClaimingAppend, CompleteBlob,
    CompleteBlobs, Entitlement, ErrorCode, HaveChunk, LibraryStatus, MissingBlobs, ReadBatches,
    RetireBlobs, Route, Settled,
};
use fongo_sync_client::protocol::{
    BlobId, ContentHash, FILE_CHUNK_LEN, FileOpener, FileRef, FileSealer, SEALED_CHUNK_LEN,
    SealedChunk,
};
use fongo_sync_client::{Credentials, Request, Transport};

use super::Report;
use super::log::{hash, offers_read_have};
use super::probe::{
    Checked, Exchange, Library, Suite, ensure, envelope, failed, forged, get, post, post_json,
    post_text, random_blob, skipped,
};

const UPLOADING: &str = "Uploading and reading";
const SHAPE: &str = "Shape and chunks";
const LIMITS: &str = "Body limits";
const CLAIMS: &str = "Claims";
const READING: &str = "Reading";
const RETIREMENT: &str = "Retirement, `settled` and deletion";
const ENTITLEMENTS: &str = "Entitlements and the hosted site";

/// The most ids sent in one list to find out whether a server keeps to the limit it states.
const MOST_IDS: u32 = 20_000;

pub(super) async fn run<T: Transport>(suite: &Suite<'_, T>, report: &mut Report) {
    let mut made = None;
    report
        .run(
            SHAPE,
            "a begin whose size and chunk count no file has is malformed_request",
            async {
                offered(suite)?;
                let lib = suite.library().await?;
                impossible(suite, &lib).await?;
                made = Some(lib);
                Ok(())
            },
        )
        .await;
    // Where files are not offered every check below says so before it looks at the library.
    let lib = made.as_ref();

    report
        .run(
            UPLOADING,
            "a file uploaded in chunks, in any order and resumed, is read back as it was sent",
            in_chunks(suite, lib),
        )
        .await;
    report
        .run(
            UPLOADING,
            "a complete blob never changes, and requests that would not change it succeed",
            never_changes(suite, lib),
        )
        .await;
    report
        .run(
            UPLOADING,
            "a blob is completed only with every chunk and the digest of the chunks held",
            completing(suite, lib),
        )
        .await;
    report
        .run(
            UPLOADING,
            "a blob never begun is blob_not_found and one not complete is not served",
            not_there(suite, lib),
        )
        .await;
    report
        .run(
            SHAPE,
            "a chunk of the wrong length or past the last is malformed_request",
            wrong_chunks(suite, lib),
        )
        .await;
    report
        .run(
            LIMITS,
            "a chunk longer than any can be is too_large",
            too_long(suite, lib),
        )
        .await;
    report
        .run(
            "Capabilities",
            "a blob larger than max_blob_bytes is blob_too_large",
            too_large(suite, lib),
        )
        .await;
    report
        .run(
            UPLOADING,
            "a blob of one chunk is stored whole in one request",
            whole(suite, lib),
        )
        .await;
    report
        .run(
            UPLOADING,
            "a library's blobs are not shown to another library",
            apart(suite, lib),
        )
        .await;

    report
        .run(
            CLAIMS,
            "a query names the blobs that are complete, and a claim those that are not",
            query_and_claim(suite, lib),
        )
        .await;
    report
        .run(
            LIMITS,
            "a list of max_query_ids ids is accepted and one of more is malformed_request",
            most_ids(suite, lib),
        )
        .await;
    report
        .run(
            CLAIMS,
            "a claiming append is numbered and refused as any append is",
            claiming(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read that has the envelope of a claiming append is matched at its number",
            claimed_matched(suite, lib),
        )
        .await;
    report
        .run(
            RETIREMENT,
            "a position past the head is malformed_request, to settle at or to retire through",
            past_the_head(suite, lib),
        )
        .await;
    report
        .run(
            RETIREMENT,
            "settling again or lower, and retiring a blob not held, succeed and change nothing",
            settling(suite, lib),
        )
        .await;
    report
        .run(
            ENTITLEMENTS,
            "the status counts the stored bytes of files, complete or not",
            status(suite, lib),
        )
        .await;
    report
        .run(
            ENTITLEMENTS,
            "a token the server takes is answered with the status, and another is not_entitled",
            entitlement(suite, lib),
        )
        .await;
}

fn offered<T>(suite: &Suite<'_, T>) -> Checked {
    if suite.caps.blobs {
        Ok(())
    } else {
        skipped("the capabilities do not offer blobs")
    }
}

/// The library to check files in, where files are offered and it was made.
fn library<'l, T>(suite: &Suite<'_, T>, lib: Option<&'l Library>) -> Checked<&'l Library> {
    offered(suite)?;
    match lib {
        Some(lib) => Ok(lib),
        None => skipped("the first check of files failed, and left no library to check in"),
    }
}

/// A file sealed for a library, and what a server is told of it.
struct Sealed {
    file: FileRef,
    id: BlobId,
    info: BlobInfo,
    chunks: Vec<SealedChunk>,
}

impl Sealed {
    /// Seals `len` bytes unlike any other file's.
    fn new(by: &Credentials, len: usize) -> Sealed {
        let mut bytes = random_blob().0.to_vec();
        bytes.resize(len.max(bytes.len()), 7);
        let file = FileRef::of(&bytes);
        let fits = "a file this suite makes seals";
        let mut sealer = FileSealer::new(by.library(), file).expect(fits);
        let mut chunks = Vec::new();
        let mut left = &bytes[..];
        while !left.is_empty() || (chunks.len() as u64) < sealer.layout().chunk_count() {
            let taken = sealer.feed(left).expect(fits);
            left = &left[taken..];
            chunks.extend(sealer.next_chunk().expect(fits));
        }
        Sealed {
            file,
            id: sealer.blob_id(),
            info: sealer.layout().into(),
            chunks,
        }
    }

    fn digest(&self) -> CompleteBlob {
        let mut digest = BlobDigest::new(self.info.chunks);
        for chunk in &self.chunks {
            digest.add_chunk(chunk).expect("a chunk of the file");
        }
        CompleteBlob {
            digest: digest.finish().expect("every chunk was added"),
        }
    }

    fn have(&self) -> Vec<HaveChunk> {
        let have = |chunk: &SealedChunk| HaveChunk::of(chunk.index, &chunk.bytes);
        self.chunks.iter().map(have).collect()
    }

    fn begin(&self, lib: &Library) -> Request {
        post_json(Route::Blob(lib.id, self.id).path(), &self.info)
    }

    fn put(&self, lib: &Library, n: usize) -> Request {
        self.put_bytes(lib, n as u64, self.chunks[n].bytes.clone())
    }

    fn put_bytes(&self, lib: &Library, n: u64, bytes: Vec<u8>) -> Request {
        post(Route::BlobChunk(lib.id, self.id, n).path(), bytes)
    }

    fn complete(&self, lib: &Library, digest: CompleteBlob) -> Request {
        post_json(Route::BlobComplete(lib.id, self.id).path(), &digest)
    }

    fn whole(&self, lib: &Library, bytes: Vec<u8>) -> Request {
        post(Route::BlobWhole(lib.id, self.id).path(), bytes)
    }

    fn info_of(&self, lib: &Library) -> Request {
        get(Route::Blob(lib.id, self.id).path())
    }

    fn chunk_of(&self, lib: &Library, n: u64) -> Request {
        get(Route::BlobChunk(lib.id, self.id, n).path())
    }
}

/// A file of two chunks, or `None` where the server states that it takes none so large.
fn two_chunks<T>(suite: &Suite<'_, T>, by: &Credentials) -> Option<Sealed> {
    let sealed = Sealed::new(by, FILE_CHUNK_LEN + 1);
    let max = suite.caps.max_blob_bytes.unwrap_or(u64::MAX);
    (sealed.info.size <= max).then_some(sealed)
}

/// `bytes` with their last one changed.
fn changed(bytes: &[u8]) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    if let Some(last) = bytes.last_mut() {
        *last ^= 1;
    }
    bytes
}

async fn ask<T: Transport>(
    suite: &Suite<'_, T>,
    by: &Credentials,
    what: &str,
    request: Request,
) -> Checked<Exchange> {
    suite.ask(what, by.device(), request).await
}

/// Fails unless the server holds exactly `sealed`, complete, for the device of `by`.
async fn holds<T: Transport>(
    suite: &Suite<'_, T>,
    by: &Credentials,
    lib: &Library,
    sealed: &Sealed,
) -> Checked {
    let info: BlobInfo = ask(suite, by, "a request for a blob", sealed.info_of(lib))
        .await?
        .json()?;
    ensure(info == sealed.info, || {
        format!("a blob of {:?} is answered as {info:?}", sealed.info)
    })?;
    let opener = FileOpener::new(by.library(), sealed.file).expect("the file was sealed");
    for chunk in &sealed.chunks {
        let request = sealed.chunk_of(lib, chunk.index);
        let stored = ask(suite, by, "a request for a chunk", request)
            .await?
            .body()?;
        let opens = opener.open(chunk.index, &stored).is_ok();
        ensure(stored == chunk.bytes && opens, || {
            format!(
                "chunk {} was sent as {} bytes and read back as {}, not the same",
                chunk.index,
                chunk.bytes.len(),
                stored.len()
            )
        })?;
    }
    Ok(())
}

async fn begin<T: Transport>(
    suite: &Suite<'_, T>,
    by: &Credentials,
    lib: &Library,
    sealed: &Sealed,
) -> Checked<BlobState> {
    ask(suite, by, "the begin of an upload", sealed.begin(lib))
        .await?
        .json()
}

fn state_is(state: &BlobState, complete: bool, have: &[HaveChunk]) -> Checked {
    ensure(state.complete == complete && state.have == have, || {
        format!(
            "a begin was answered complete: {}, with the chunks {:?}; expected complete: \
             {complete}, with the chunks {:?} and the hashes of their bytes",
            state.complete,
            state.have.iter().map(|h| h.n).collect::<Vec<_>>(),
            have.iter().map(|h| h.n).collect::<Vec<_>>(),
        )
    })
}

/// Uploads `sealed` whole, as the first device; it has one chunk.
async fn store<T: Transport>(suite: &Suite<'_, T>, lib: &Library, sealed: &Sealed) -> Checked {
    let request = sealed.whole(lib, sealed.chunks[0].bytes.clone());
    let info: BlobInfo = ask(suite, &lib.first, "a blob whole", request)
        .await?
        .json()?;
    ensure(info == sealed.info, || {
        format!("a blob of {:?} was stored as {info:?}", sealed.info)
    })
}

async fn impossible<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let full = SEALED_CHUNK_LEN as u64;
    for (size, chunks) in [
        (0, 0),
        (41, 0),
        (39, 1),
        (49, 1),
        (full + 1, 1),
        (full + 40, 2),
    ] {
        let info = BlobInfo { size, chunks };
        debug_assert!(!info.is_valid(), "{info:?}");
        let path = Route::Blob(lib.id, random_blob()).path();
        ask(
            suite,
            &lib.first,
            &format!("the begin of a blob of {size} bytes in {chunks} chunks"),
            post_json(path, &info),
        )
        .await?
        .refused(&[ErrorCode::MalformedRequest])?;
    }
    Ok(())
}

async fn in_chunks<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let Some(sealed) = two_chunks(suite, &lib.first) else {
        return skipped("max_blob_bytes is less than a file of two chunks");
    };
    let have = sealed.have();
    state_is(&begin(suite, &lib.first, lib, &sealed).await?, false, &[])?;
    // The last first, once with other bytes, which the second time replaces.
    let wrong = changed(&sealed.chunks[1].bytes);
    for request in [sealed.put_bytes(lib, 1, wrong), sealed.put(lib, 1)] {
        ask(suite, &lib.first, "a chunk", request).await?.body()?;
    }
    // Another device resumes it.
    let state = begin(suite, &lib.second, lib, &sealed).await?;
    state_is(&state, false, &have[1..])?;
    let first = sealed.put(lib, 0);
    ask(suite, &lib.second, "a chunk", first).await?.body()?;
    let state = begin(suite, &lib.second, lib, &sealed).await?;
    state_is(&state, false, &have)?;
    let complete = sealed.complete(lib, sealed.digest());
    let info: BlobInfo = ask(suite, &lib.second, "the completion of a blob", complete)
        .await?
        .json()?;
    ensure(info == sealed.info, || {
        format!("a blob of {:?} was completed as {info:?}", sealed.info)
    })?;
    holds(suite, &lib.first, lib, &sealed).await
}

async fn never_changes<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let sealed = Sealed::new(&lib.first, 100);
    store(suite, lib, &sealed).await?;
    let bytes = &sealed.chunks[0].bytes;
    let other = changed(bytes);
    let digest = CompleteBlob { digest: [1; 32] };
    for (what, request) in [
        (
            "another chunk of a complete blob",
            sealed.put_bytes(lib, 0, other.clone()),
        ),
        ("other bytes for a complete blob", sealed.whole(lib, other)),
        (
            "the completion of a complete blob with another digest",
            sealed.complete(lib, digest),
        ),
    ] {
        ask(suite, &lib.second, what, request)
            .await?
            .refused(&[ErrorCode::BlobMismatch])?;
    }
    for (what, request) in [
        ("the chunk a complete blob holds", sealed.put(lib, 0)),
        (
            "the bytes a complete blob holds",
            sealed.whole(lib, bytes.clone()),
        ),
        (
            "the completion of a complete blob again",
            sealed.complete(lib, sealed.digest()),
        ),
    ] {
        ask(suite, &lib.second, what, request).await?.body()?;
    }
    let state = begin(suite, &lib.second, lib, &sealed).await?;
    state_is(&state, true, &sealed.have())?;
    holds(suite, &lib.first, lib, &sealed).await
}

async fn completing<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let sealed = Sealed::new(&lib.first, 200);
    begin(suite, &lib.first, lib, &sealed).await?;
    let complete = || sealed.complete(lib, sealed.digest());
    ask(
        suite,
        &lib.first,
        "the completion of a blob without its chunk",
        complete(),
    )
    .await?
    .refused(&[ErrorCode::BlobIncomplete])?;
    let wrong = sealed.put_bytes(lib, 0, changed(&sealed.chunks[0].bytes));
    ask(suite, &lib.first, "a chunk", wrong).await?.body()?;
    ask(
        suite,
        &lib.first,
        "the completion of a blob that holds another chunk than the digest names",
        complete(),
    )
    .await?
    .refused(&[ErrorCode::BlobMismatch])?;
    ask(
        suite,
        &lib.first,
        "a request for a blob whose completion was refused",
        sealed.info_of(lib),
    )
    .await?
    .refused(&[ErrorCode::BlobIncomplete])?;
    let malformed = post_text(Route::BlobComplete(lib.id, sealed.id).path(), "{}");
    ask(suite, &lib.first, "a completion with no digest", malformed)
        .await?
        .refused(&[ErrorCode::MalformedRequest])?;

    let right = sealed.put(lib, 0);
    ask(suite, &lib.first, "the right chunk", right)
        .await?
        .body()?;
    ask(suite, &lib.first, "the completion of a blob", complete())
        .await?
        .body()?;
    holds(suite, &lib.second, lib, &sealed).await
}

async fn not_there<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let sealed = Sealed::new(&lib.first, 300);
    let reads = || [sealed.info_of(lib), sealed.chunk_of(lib, 0)];
    let writes = [sealed.put(lib, 0), sealed.complete(lib, sealed.digest())];
    for request in reads().into_iter().chain(writes) {
        ask(
            suite,
            &lib.first,
            "a request to a blob never begun",
            request,
        )
        .await?
        .refused(&[ErrorCode::BlobNotFound])?;
    }
    begin(suite, &lib.first, lib, &sealed).await?;
    ask(suite, &lib.first, "a chunk", sealed.put(lib, 0))
        .await?
        .body()?;
    for request in reads() {
        ask(suite, &lib.first, "a read of a blob not complete", request)
            .await?
            .refused(&[ErrorCode::BlobIncomplete])?;
    }
    let other = BlobInfo {
        size: 41,
        chunks: 1,
    };
    ask(
        suite,
        &lib.first,
        "the begin of a blob begun with another size",
        post_json(Route::Blob(lib.id, sealed.id).path(), &other),
    )
    .await?
    .refused(&[ErrorCode::BlobMismatch])
}

async fn wrong_chunks<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let sealed = Sealed::new(&lib.first, 400);
    begin(suite, &lib.first, lib, &sealed).await?;
    let bytes = &sealed.chunks[0].bytes;
    let mut longer = bytes.clone();
    longer.push(0);
    for (what, request) in [
        (
            "a chunk one byte short",
            sealed.put_bytes(lib, 0, bytes[1..].to_vec()),
        ),
        ("a chunk one byte long", sealed.put_bytes(lib, 0, longer)),
        (
            "a chunk past the last",
            sealed.put_bytes(lib, 1, bytes.clone()),
        ),
        (
            "a read of a chunk past the last of a blob not complete",
            sealed.chunk_of(lib, 1),
        ),
        (
            "a blob whole of a length no blob has",
            sealed.whole(lib, vec![0; 39]),
        ),
    ] {
        ask(suite, &lib.first, what, request)
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    let state = begin(suite, &lib.first, lib, &sealed).await?;
    state_is(&state, false, &[])
}

async fn too_long<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let sealed = Sealed::new(&lib.first, 500);
    begin(suite, &lib.first, lib, &sealed).await?;
    let body = vec![0; SEALED_CHUNK_LEN + 1];
    for (what, request) in [
        (
            "a chunk one byte longer than any",
            sealed.put_bytes(lib, 0, body.clone()),
        ),
        (
            "a blob whole, one byte longer than any",
            sealed.whole(lib, body),
        ),
    ] {
        ask(suite, &lib.first, what, request)
            .await?
            .refused(&[ErrorCode::TooLarge])?;
    }
    Ok(())
}

async fn too_large<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let Some(max) = suite.caps.max_blob_bytes else {
        return skipped("the capabilities state no max_blob_bytes");
    };
    // A power of two is a size files are padded to, and with what each chunk adds is above it.
    let larger = max.checked_next_power_of_two().and_then(|size| {
        let hash = ContentHash([0; 32]);
        FileRef { hash, size }.layout().ok()
    });
    let Some(larger) = larger.map(BlobInfo::from) else {
        return skipped(format!("max_blob_bytes is {max}, and no blob is larger"));
    };
    ask(
        suite,
        &lib.first,
        "the begin of a blob larger than max_blob_bytes",
        post_json(Route::Blob(lib.id, random_blob()).path(), &larger),
    )
    .await?
    .refused(&[ErrorCode::BlobTooLarge])
}

async fn whole<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let straight = Sealed::new(&lib.first, 600);
    store(suite, lib, &straight).await?;
    holds(suite, &lib.second, lib, &straight).await?;
    // One already begun is completed by it.
    let begun = Sealed::new(&lib.first, 700);
    begin(suite, &lib.first, lib, &begun).await?;
    store(suite, lib, &begun).await?;
    holds(suite, &lib.second, lib, &begun).await
}

async fn apart<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let sealed = Sealed::new(&lib.first, 800);
    store(suite, lib, &sealed).await?;
    let other = suite.library().await?;
    for request in [sealed.info_of(&other), sealed.chunk_of(&other, 0)] {
        ask(
            suite,
            &other.first,
            "a request in one library for a blob of another",
            request,
        )
        .await?
        .refused(&[ErrorCode::BlobNotFound])?;
    }
    let asked = post_json(
        Route::BlobsQuery(other.id).path(),
        &BlobIds {
            ids: vec![sealed.id],
        },
    );
    let CompleteBlobs { complete } = ask(suite, &other.first, "a query of blob ids", asked)
        .await?
        .json()?;
    ensure(complete.is_empty(), || {
        "a query in one library named a blob complete in another".to_owned()
    })
}

async fn query_and_claim<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let complete = Sealed::new(&lib.first, 900);
    store(suite, lib, &complete).await?;
    let begun = Sealed::new(&lib.first, 1000);
    begin(suite, &lib.first, lib, &begun).await?;
    let never = random_blob();
    // One id twice, which counts once.
    let ids = vec![complete.id, begun.id, never, complete.id, never];
    let asked = BlobIds { ids };

    let query = post_json(Route::BlobsQuery(lib.id).path(), &asked);
    let named: CompleteBlobs = ask(suite, &lib.first, "a query of blob ids", query)
        .await?
        .json()?;
    ensure(named.complete == [complete.id], || {
        format!(
            "of a blob that is complete, one begun and one never begun, a query named {} \
             complete, and not the first alone",
            named.complete.len()
        )
    })?;
    // Twice, since the first claim makes a record for an id the server did not know.
    for _ in 0..2 {
        let claim = post_json(Route::BlobsClaim(lib.id).path(), &asked);
        let mut named: MissingBlobs = ask(suite, &lib.first, "a claim of blob ids", claim)
            .await?
            .json()?;
        named.missing.sort();
        let mut due = [begun.id, never];
        due.sort();
        ensure(named.missing == due, || {
            format!(
                "of a blob that is complete, one begun and one never begun, a claim named {} \
                 missing, and not the last two",
                named.missing.len()
            )
        })?;
    }
    // What was claimed before it was stored is stored as any other.
    store(suite, lib, &begun).await?;
    let claim = BlobIds {
        ids: vec![begun.id],
    };
    let claim = post_json(Route::BlobsClaim(lib.id).path(), &claim);
    let named: MissingBlobs = ask(suite, &lib.first, "a claim of a blob now complete", claim)
        .await?
        .json()?;
    ensure(named.missing.is_empty(), || {
        "a claim named a complete blob missing".to_owned()
    })
}

async fn most_ids<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let Some(max) = suite.caps.max_query_ids else {
        return skipped("the capabilities state no max_query_ids");
    };
    if max > MOST_IDS {
        return skipped(format!(
            "max_query_ids is {max}, more than this suite sends"
        ));
    }
    let list = |n: u32| -> Vec<BlobId> { (0..n).map(|_| random_blob()).collect() };
    let query = |ids| post_json(Route::BlobsQuery(lib.id).path(), &BlobIds { ids });
    let mut repeating = list(max);
    repeating.extend(repeating.first().copied());
    for (what, ids) in [
        ("a query of max_query_ids ids", list(max)),
        ("a query of max_query_ids ids, one of them twice", repeating),
    ] {
        ask(suite, &lib.first, what, query(ids)).await?.body()?;
    }

    let ids = list(max + 1);
    let head = suite.log(&lib.first).await?.len();
    let append = ClaimingAppend {
        ids: ids.clone(),
        envelope: envelope(&lib.first),
    };
    let asked = BlobIds { ids: ids.clone() };
    let retired = RetireBlobs { through: 0, ids };
    for request in [
        post_json(Route::BlobsQuery(lib.id).path(), &asked),
        post_json(Route::BlobsClaim(lib.id).path(), &asked),
        post_json(Route::BlobsRetire(lib.id).path(), &retired),
        post(Route::BatchesClaiming(lib.id).path(), append.encode()),
    ] {
        ask(
            suite,
            &lib.first,
            "a list of one id more than max_query_ids",
            request,
        )
        .await?
        .refused(&[ErrorCode::MalformedRequest])?;
    }
    let after = suite.log(&lib.first).await?.len();
    ensure(head == after, || {
        "a claiming append with too many ids was refused and appended".to_owned()
    })
}

async fn claiming<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let path = Route::BatchesClaiming(lib.id).path();
    let request = |envelope: Vec<u8>, ids: Vec<BlobId>| {
        post(path.clone(), ClaimingAppend { ids, envelope }.encode())
    };
    let before = suite.log(&lib.first).await?;
    let mut due = before.len() as u64;
    let mut sent = Vec::new();
    for ids in [vec![random_blob()], vec![], vec![random_blob(); 2]] {
        let envelope = envelope(&lib.first);
        let append = request(envelope.clone(), ids);
        let Appended { seq } = ask(suite, &lib.first, "a claiming append", append)
            .await?
            .json()?;
        due += 1;
        ensure(seq == due, || {
            format!("a claiming append as number {due} was answered {seq}")
        })?;
        sent.push(envelope);
    }
    let log = suite.log(&lib.second).await?;
    let added = log.get(before.len()..).unwrap_or_default();
    ensure(added.iter().map(|b| &b.envelope).eq(&sent), || {
        "claiming appends are not in the log as they were sent".to_owned()
    })?;

    let ids = || vec![random_blob()];
    let mut altered = envelope(&lib.first);
    let last = altered.len() - 1;
    altered[last - 63] ^= 1;
    // Which of the two codes a malformed envelope gets here is unclear (U6).
    let malformed = [ErrorCode::MalformedEnvelope, ErrorCode::MalformedRequest];
    for (what, request, codes) in [
        (
            "a claiming append of an envelope another device sealed",
            request(envelope(&lib.second), ids()),
            &[ErrorCode::EnvelopeWrongDevice][..],
        ),
        (
            "a claiming append of an envelope with a changed signature",
            request(altered, ids()),
            &[ErrorCode::EnvelopeBadSignature],
        ),
        (
            "a claiming append of no envelope",
            request(b"no envelope".to_vec(), ids()),
            &malformed,
        ),
        (
            "a claiming append with fewer ids than it counts",
            post(path.clone(), [3, 1, 2]),
            &[ErrorCode::MalformedRequest],
        ),
    ] {
        ask(suite, &lib.first, what, request)
            .await?
            .refused(codes)?;
    }
    let signed = suite.sign(lib.first.device(), request(envelope(&lib.first), ids()));
    suite
        .send("a claiming append, its signature altered", forged(signed))
        .await?
        .refused(&[ErrorCode::BadSignature])?;
    ensure(suite.log(&lib.first).await? == log, || {
        "claiming appends that were refused changed the log".to_owned()
    })
}

/// The body of a claiming append is its ids and then the envelope: a server that kept the hash of
/// the body would match no read here.
async fn claimed_matched<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    offers_read_have(suite)?;
    for ids in [vec![random_blob()], vec![]] {
        let envelope = envelope(&lib.first);
        let have = Some(hash(&envelope));
        let claiming = ClaimingAppend { ids, envelope };
        let append = post(Route::BatchesClaiming(lib.id).path(), claiming.encode());
        let Appended { seq: after } = ask(suite, &lib.first, "a claiming append", append)
            .await?
            .json()?;
        let limit = Some(1);
        for by in [&lib.first, &lib.second] {
            let (page, _) = suite.read(by, ReadBatches { after, limit, have }).await?;
            ensure(page.matched, || {
                format!(
                    "a read that has envelope {after}, which a claiming append with {} ids \
                     stored, is not matched",
                    claiming.ids.len()
                )
            })?;
        }
    }
    Ok(())
}

async fn past_the_head<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let head = suite.log(&lib.first).await?.len() as u64;
    let past = RetireBlobs {
        through: head + 1,
        ids: vec![random_blob()],
    };
    for (what, request) in [
        (
            "a retirement through a position past the head",
            post_json(Route::BlobsRetire(lib.id).path(), &past),
        ),
        (
            "a device settled past the head",
            post_json(Route::Settled(lib.id).path(), &Settled { seq: head + 1 }),
        ),
    ] {
        ask(suite, &lib.first, what, request)
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    Ok(())
}

async fn settling<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    suite.append(&lib.first, &envelope(&lib.first)).await?;
    let head = suite.log(&lib.first).await?.len() as u64;
    let unknown = RetireBlobs {
        through: head,
        ids: vec![random_blob()],
    };
    let settled = |seq| post_json(Route::Settled(lib.id).path(), &Settled { seq });
    for (what, request) in [
        ("a device settled at the head", settled(head)),
        ("a device settled at the head again", settled(head)),
        ("a device settled below where it was", settled(0)),
        (
            "a retirement of a blob the server does not hold",
            post_json(Route::BlobsRetire(lib.id).path(), &unknown),
        ),
    ] {
        ask(suite, &lib.first, what, request).await?.body()?;
    }
    Ok(())
}

async fn status_of<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked<LibraryStatus> {
    let request = get(Route::Status(lib.id).path());
    ask(suite, &lib.first, "a request for the status", request)
        .await?
        .json()
}

async fn status<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let before = status_of(suite, lib).await?;
    ensure(before.entitled, || {
        "a library the server serves in full says that it is not entitled".to_owned()
    })?;
    let complete = Sealed::new(&lib.first, 1100);
    store(suite, lib, &complete).await?;
    let begun = Sealed::new(&lib.first, 1200);
    begin(suite, &lib.first, lib, &begun).await?;
    ask(suite, &lib.first, "a chunk", begun.put(lib, 0))
        .await?
        .body()?;
    suite.append(&lib.first, &envelope(&lib.first)).await?;
    let after = status_of(suite, lib).await?;
    let stored = complete.info.size + begun.info.size;
    ensure(after.used_bytes == before.used_bytes + stored, || {
        format!(
            "storing {stored} bytes of files took used_bytes from {} to {}",
            before.used_bytes, after.used_bytes
        )
    })
}

async fn entitlement<T: Transport>(suite: &Suite<'_, T>, lib: Option<&Library>) -> Checked {
    let lib = library(suite, lib)?;
    let Some(token) = suite.options.entitlement else {
        return skipped("the options give no entitlement, so the server is taken to want none");
    };
    let present = |entitlement: String| {
        let path = Route::Entitlement(lib.id).path();
        post_json(path, &Entitlement { entitlement })
    };
    let request = present("conformance".to_owned());
    ask(suite, &lib.first, "a token nobody issued", request)
        .await?
        .refused(&[ErrorCode::NotEntitled])?;
    let request = present(token(lib.id));
    let status: LibraryStatus = ask(suite, &lib.first, "a token", request).await?.json()?;
    if status.entitled {
        Ok(())
    } else {
        failed("a library that has just given a token the server takes is not entitled")
    }
}
