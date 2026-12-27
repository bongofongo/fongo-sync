//! The checks of `docs/self-hosting.md`, "The log": which envelopes a server takes, the numbers it
//! gives them, and that every device reads them back as they were.

use fongo_sync_client::protocol::api::{
    Appended, BatchPage, ErrorCode, ReadBatches, StoredBatch, batches_path,
};
use fongo_sync_client::protocol::{ContentHash, Envelope, SigningKey, random_nonce, seal};
use fongo_sync_client::{Credentials, Request, Transport};

use super::Report;
use super::probe::{
    Checked, Library, Suite, ensure, envelope, envelope_of, failed, forged, get, new_credentials,
    post, skipped,
};

const NUMBERING: &str = "Numbering";
const APPENDING: &str = "Appending";
const TWICE: &str = "The same envelope twice";
const READING: &str = "Reading";
const NEVER: &str = "What a server may never do to the log";

/// How many envelopes are appended at once.
const AT_ONCE: usize = 8;
/// The most envelopes appended to make a log longer than one page.
const MOST: u32 = 300;
/// The most bytes appended to make a log longer than one page.
const MOST_BYTES: u64 = 16 << 20;

pub(super) async fn run<T: Transport>(suite: &Suite<'_, T>, report: &mut Report) {
    let mut made = None;
    report
        .run(NUMBERING, "a new library has an empty log", async {
            let lib = suite.library().await?;
            let log = suite.log(&lib.first).await?;
            ensure(log.is_empty(), || {
                format!("a new library's log holds {} envelopes", log.len())
            })?;
            made = Some(lib);
            Ok(())
        })
        .await;
    // Every check below needs that library, and the report has failed without it.
    let Some(lib) = &made else { return };

    let mut early = Vec::new();
    report
        .run(
            NUMBERING,
            "envelopes are numbered 1, 2, 3 and read back at their numbers by every device",
            async {
                early = numbered(suite, lib).await?;
                Ok(())
            },
        )
        .await;
    report
        .run(
            NUMBERING,
            "appends sent at once take one number each and leave no gap",
            at_once(suite, lib),
        )
        .await;

    report
        .run(
            APPENDING,
            "a body that is not exactly one envelope is malformed_envelope",
            malformed(suite, lib),
        )
        .await;
    report
        .run(
            APPENDING,
            "an envelope another key sealed is envelope_wrong_device",
            wrong_device(suite, lib),
        )
        .await;
    report
        .run(
            APPENDING,
            "an envelope altered after it was sealed is envelope_bad_signature",
            altered(suite, lib),
        )
        .await;
    report
        .run(
            APPENDING,
            "an envelope sealed for another library is envelope_wrong_library",
            wrong_library(suite, lib),
        )
        .await;
    report
        .run(
            NUMBERING,
            "an append that is refused stores nothing and takes no number",
            refused_takes_no_number(suite, lib),
        )
        .await;
    report
        .run(
            TWICE,
            "an envelope sent twice keeps its number or is stored again at the head",
            twice(suite, lib),
        )
        .await;

    report
        .run(
            READING,
            "a page starts after the number asked for, keeps to the limit and says if more follow",
            pages(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read at or past the head gives an empty page with no more to follow",
            past_the_head(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a page holds no more envelopes than max_page_batches, whatever the limit asks",
            most_envelopes(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a page holds no more bytes than max_page_bytes, unless it is a single envelope",
            most_bytes(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read that has the envelope at its number is matched and gets what follows it",
            matched(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read that has another envelope gets the page from one number before, byte for byte",
            unmatched(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read whose have is in any but the documented form is malformed_request",
            malformed_have(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read with have is refused as any request is before the envelope is compared",
            refused_have(suite, lib),
        )
        .await;
    report
        .run(
            READING,
            "a read with have is malformed_request where the capabilities do not offer read_have",
            unoffered_have(suite, lib),
        )
        .await;
    report
        .run(
            NEVER,
            "what the log held stays at its number unchanged, for every device",
            unchanged(suite, lib, &early),
        )
        .await;
}

/// The log as the device of `by` reads it, for a check that needs `least` envelopes of those
/// appended before it.
async fn log_with<T: Transport>(
    suite: &Suite<'_, T>,
    by: &Credentials,
    least: usize,
) -> Checked<Vec<StoredBatch>> {
    let log = suite.log(by).await?;
    ensure(log.len() >= least, || {
        format!(
            "the log holds {} envelopes after the appends before, and this check needs {least}",
            log.len()
        )
    })?;
    Ok(log)
}

/// Appends as both devices in turn; the log after it.
async fn numbered<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked<Vec<StoredBatch>> {
    let mut sent = Vec::new();
    for by in [&lib.first, &lib.second, &lib.first, &lib.first, &lib.second] {
        let envelope = envelope(by);
        let seq = suite.append(by, &envelope).await?;
        sent.push(StoredBatch { seq, envelope });
        let due = sent.len() as u64;
        ensure(seq == due, || {
            format!("the envelope appended as number {due} was answered {seq}")
        })?;
    }
    for by in [&lib.first, &lib.second] {
        same(&sent, &suite.log(by).await?)?;
    }
    Ok(sent)
}

/// Fails unless `read` begins with every envelope of `sent`, at its number.
fn same(sent: &[StoredBatch], read: &[StoredBatch]) -> Checked {
    for (i, stored) in sent.iter().enumerate() {
        let found = read.get(i);
        ensure(found == Some(stored), || match found {
            None => format!(
                "envelope {} was stored, and the log read now holds {}",
                stored.seq,
                read.len()
            ),
            Some(found) => format!(
                "envelope {} was stored with {} bytes; the log read now has at that place number \
                 {}, of {} bytes, and not the same",
                stored.seq,
                stored.envelope.len(),
                found.seq,
                found.envelope.len()
            ),
        })?;
    }
    Ok(())
}

async fn at_once<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let head = suite.log(&lib.first).await?.len() as u64;
    let mut envelopes = Vec::new();
    let mut requests = Vec::new();
    for by in [&lib.first, &lib.second].into_iter().cycle().take(AT_ONCE) {
        let envelope = envelope(by);
        requests.push(suite.sign(by.device(), post(batches_path(lib.id), envelope.clone())));
        envelopes.push(envelope);
    }
    let mut stored = Vec::new();
    let answers = suite.at_once("one of 8 appends at once", requests).await?;
    for (answer, envelope) in answers.into_iter().zip(envelopes) {
        let Appended { seq } = answer.json()?;
        stored.push(StoredBatch { seq, envelope });
    }
    stored.sort_by_key(|s| s.seq);
    let numbers: Vec<u64> = stored.iter().map(|s| s.seq).collect();
    let due: Vec<u64> = (head + 1..).take(AT_ONCE).collect();
    ensure(numbers == due, || {
        format!("appends sent at once to a log of {head} envelopes were answered {numbers:?}")
    })?;
    let log = suite.log(&lib.first).await?;
    same(&stored, log.get(head as usize..).unwrap_or_default())
}

async fn malformed<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let whole = envelope(&lib.first);
    let mut longer = whole.clone();
    longer.push(0);
    let mut other_format = whole.clone();
    other_format[0] = 2;
    // The ciphertext's length follows the format, two ids, the epoch and the nonce. Its last byte
    // is written again as two that mean the same.
    let mut padded = whole.clone();
    let mut last = 1 + 16 + 16 + 4 + 24;
    while padded[last] & 0x80 != 0 {
        last += 1;
    }
    padded[last] |= 0x80;
    padded.insert(last + 1, 0);
    for (what, body) in [
        ("an empty append", Vec::new()),
        ("an append that is no envelope", b"no envelope".to_vec()),
        (
            "an envelope without its last byte",
            whole[..whole.len() - 1].to_vec(),
        ),
        ("an envelope with a byte after it", longer),
        ("an envelope of format 2", other_format),
        ("an envelope whose length is not minimal", padded),
    ] {
        refuse(suite, lib, what, body, ErrorCode::MalformedEnvelope).await?;
    }
    Ok(())
}

async fn refuse<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    what: &str,
    body: Vec<u8>,
    code: ErrorCode,
) -> Checked {
    suite
        .ask(what, lib.first.device(), post(batches_path(lib.id), body))
        .await?
        .refused(&[code])
}

fn sealed_by(lib: &Library, key: &SigningKey) -> Vec<u8> {
    let nonce = random_nonce().expect("the operating system gives random bytes");
    seal(&[], lib.first.library(), 0, key, nonce)
}

async fn wrong_device<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let recovery = lib.first.library().recovery_signing_key();
    for (what, body) in [
        (
            "an envelope another device of the library sealed",
            envelope(&lib.second),
        ),
        (
            "an envelope the recovery key sealed",
            sealed_by(lib, &recovery),
        ),
        (
            "an envelope sealed by a key the library does not list",
            sealed_by(lib, new_credentials().device()),
        ),
    ] {
        refuse(suite, lib, what, body, ErrorCode::EnvelopeWrongDevice).await?;
    }
    Ok(())
}

/// Two envelopes of the first device that its key did not sign as they are.
fn tampered(lib: &Library) -> [(&'static str, Vec<u8>); 2] {
    let whole = Envelope::decode(&envelope(&lib.first)).expect("the envelope was just sealed");
    let mut ciphertext = whole.clone();
    ciphertext.ciphertext[0] ^= 1;
    let mut epoch = whole;
    epoch.epoch += 1;
    [
        ("an envelope with a changed ciphertext", ciphertext.encode()),
        ("an envelope with a changed epoch", epoch.encode()),
    ]
}

async fn altered<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let mut signature = envelope(&lib.first);
    let last = signature.len() - 64;
    signature[last] ^= 1;
    for (what, body) in tampered(lib)
        .into_iter()
        .chain([("an envelope with a changed signature", signature)])
    {
        refuse(suite, lib, what, body, ErrorCode::EnvelopeBadSignature).await?;
    }
    Ok(())
}

/// An envelope the first device's key signed, for a library that is not the one under check.
fn elsewhere(lib: &Library) -> Vec<u8> {
    let other = new_credentials();
    envelope(&Credentials::new(
        other.library().clone(),
        lib.first.device().clone(),
        0,
    ))
}

async fn wrong_library<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let what = "an envelope the device sealed for another library";
    refuse(
        suite,
        lib,
        what,
        elsewhere(lib),
        ErrorCode::EnvelopeWrongLibrary,
    )
    .await
}

async fn refused_takes_no_number<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let before = suite.log(&lib.first).await?;
    let [(_, altered), _] = tampered(lib);
    for body in [
        b"no envelope".to_vec(),
        envelope(&lib.second),
        altered,
        elsewhere(lib),
    ] {
        let request = post(batches_path(lib.id), body);
        let answer = suite
            .ask("an append to refuse", lib.first.device(), request)
            .await?;
        if answer.is_success() {
            return Err(answer.unexpected("a refusal"));
        }
    }
    let after = suite.log(&lib.first).await?;
    ensure(before == after, || {
        format!(
            "the log held {} envelopes before appends that were refused and {} after",
            before.len(),
            after.len()
        )
    })?;
    let seq = suite.append(&lib.first, &envelope(&lib.first)).await?;
    let due = before.len() as u64 + 1;
    ensure(seq == due, || {
        format!("the append after some that were refused was answered {seq}, not {due}")
    })
}

async fn twice<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let copied = envelope(&lib.first);
    let first = suite.append(&lib.first, &copied).await?;
    suite.append(&lib.second, &envelope(&lib.second)).await?;
    let before = suite.log(&lib.first).await?;
    let second = suite.append(&lib.first, &copied).await?;
    let after = suite.log(&lib.first).await?;
    same(&before, &after)?;
    let added = after.get(before.len()..).unwrap_or_default();
    let recognised = second == first && added.is_empty();
    let stored_again = matches!(added, [copy] if copy.seq == second && copy.envelope == copied);
    ensure(recognised || stored_again, || {
        format!(
            "an envelope stored at {first} and sent again with the head at {} was answered \
             {second}, and the log grew by {}",
            before.len(),
            added.len()
        )
    })
}

/// Fails unless `page` is what a log of `head` envelopes holds after `after`, at most `limit`.
fn judge(page: &BatchPage, after: u64, limit: Option<u32>, head: u64) -> Checked {
    let count = page.batches.len() as u64;
    let asked = match limit {
        Some(limit) => format!("a page after {after} with limit {limit} of a log of {head}"),
        None => format!("a page after {after} with no limit of a log of {head}"),
    };
    ensure(limit.is_none_or(|limit| count <= u64::from(limit)), || {
        format!("{asked} holds {count} envelopes")
    })?;
    ensure(count > 0 || after >= head, || format!("{asked} is empty"))?;
    let more = after + count < head;
    ensure(page.more == more, || {
        format!(
            "{asked} holds {count} envelopes and says that more follow: {}",
            page.more
        )
    })
}

async fn pages<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let log = log_with(suite, &lib.first, 1).await?;
    let head = log.len() as u64;
    for after in [0, 1, head / 2, head - 1] {
        for limit in [Some(1), Some(2), Some(u32::MAX), None] {
            let page = suite.page(&lib.second, after, limit).await?;
            judge(&page, after, limit, head)?;
            let from = log.get(after as usize..).unwrap_or_default();
            ensure(from.starts_with(&page.batches), || {
                format!("a page after {after} holds other envelopes than the log read whole")
            })?;
        }
    }
    Ok(())
}

async fn past_the_head<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let head = suite.log(&lib.first).await?.len() as u64;
    for after in [head, head + 1, head + 1000, i64::MAX as u64] {
        for limit in [Some(1), None] {
            let page = suite.page(&lib.first, after, limit).await?;
            ensure(page.batches.is_empty() && !page.more, || {
                format!(
                    "a page after {after} of a log of {head} holds {} envelopes and says that \
                     more follow: {}",
                    page.batches.len(),
                    page.more
                )
            })?;
        }
    }
    Ok(())
}

async fn most_envelopes<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let Some(max) = suite.caps.max_page_batches else {
        return skipped("the capabilities state no max_page_batches");
    };
    if max > MOST {
        return skipped(format!(
            "max_page_batches is {max}, and a log longer than that is more than this suite appends"
        ));
    }
    // One more than a page and the envelope before it, so that the pages after an envelope that
    // matched, which `matched` reads, are held to it too.
    let head = suite.log(&lib.first).await?.len() as u64;
    for _ in head..u64::from(max) + 2 {
        suite.append(&lib.first, &envelope(&lib.first)).await?;
    }
    for limit in [None, Some(max.saturating_add(1)), Some(u32::MAX)] {
        let count = suite.page(&lib.first, 0, limit).await?.batches.len();
        ensure(count as u64 <= u64::from(max), || {
            format!("max_page_batches is {max}, and a page held {count}")
        })?;
    }
    Ok(())
}

async fn most_bytes<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let Some(max) = suite.caps.max_page_bytes else {
        return skipped("the capabilities state no max_page_bytes");
    };
    if max > MOST_BYTES {
        return skipped(format!(
            "max_page_bytes is {max}, and a log longer than that is more than this suite appends"
        ));
    }
    let before = suite.log(&lib.first).await?;
    // Of two such envelopes a page holds one. Where the server takes none that long, enough of the
    // longest it takes.
    let longest = suite.caps.max_batch_bytes.unwrap_or(MOST_BYTES);
    let len = (max / 2 + 1).max(1024).min(longest);
    let Some(copies) = (2 * max + 1).checked_div(len).filter(|n| *n <= 64) else {
        return skipped(format!(
            "max_page_bytes is {max}, too many times the longest envelope"
        ));
    };
    for _ in 0..copies + 2 {
        let Some(envelope) = envelope_of(&lib.first, len as usize) else {
            return failed(format!(
                "max_batch_bytes is {longest}, too few for an envelope"
            ));
        };
        suite.append(&lib.first, &envelope).await?;
    }
    let mut after = 0;
    let head = before.len() as u64 + copies + 2;
    while after < head {
        let page = suite.page(&lib.first, after, None).await?;
        judge(&page, after, None, head)?;
        let count = page.batches.len();
        let bytes: usize = page.batches.iter().map(|b| b.envelope.len()).sum();
        ensure(count == 1 || bytes as u64 <= max, || {
            format!("max_page_bytes is {max}, and a page held {count} envelopes of {bytes} bytes")
        })?;
        after += count as u64;
    }
    Ok(())
}

/// Skips a check of conditional reads where the server does not offer them.
pub(super) fn offers_read_have<T>(suite: &Suite<'_, T>) -> Checked {
    if suite.caps.read_have {
        Ok(())
    } else {
        skipped("the capabilities do not offer read_have")
    }
}

/// SHA-256 of `envelope`: the hash the protocol crate gives for a file's bytes.
pub(super) fn hash(envelope: &[u8]) -> [u8; 32] {
    ContentHash::of(envelope).0
}

/// Fails where `page` holds more than the capabilities say that a page does.
fn within_caps<T>(suite: &Suite<'_, T>, page: &BatchPage) -> Checked {
    let count = page.batches.len();
    if let Some(max) = suite.caps.max_page_batches {
        ensure(count as u64 <= u64::from(max), || {
            format!("max_page_batches is {max}, and a matched page held {count}")
        })?;
    }
    if let Some(max) = suite.caps.max_page_bytes {
        let bytes: usize = page.batches.iter().map(|b| b.envelope.len()).sum();
        ensure(count <= 1 || bytes as u64 <= max, || {
            format!(
                "max_page_bytes is {max}, and a matched page held {count} envelopes of {bytes} \
                 bytes"
            )
        })?;
    }
    Ok(())
}

/// The page after `after` that a read with the envelope there in `log` gets, judged.
async fn matched_page<T: Transport>(
    suite: &Suite<'_, T>,
    by: &Credentials,
    log: &[StoredBatch],
    after: u64,
    limit: u32,
) -> Checked<BatchPage> {
    let head = log.len() as u64;
    let have = Some(hash(&log[after as usize - 1].envelope));
    let limit = Some(limit);
    let (page, _) = suite.read(by, ReadBatches { after, limit, have }).await?;
    ensure(page.matched, || {
        format!("a read that has envelope {after} of {head} is not matched")
    })?;
    judge(&page, after, limit, head)?;
    within_caps(suite, &page)?;
    ensure(log[after as usize..].starts_with(&page.batches), || {
        format!("a matched page after {after} holds other envelopes than the log")
    })?;
    Ok(page)
}

async fn matched<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    offers_read_have(suite)?;
    let log = log_with(suite, &lib.first, 2).await?;
    let head = log.len() as u64;
    for (by, after) in [
        (&lib.first, 1),
        (&lib.second, head / 2),
        (&lib.first, head - 1),
        (&lib.second, head),
    ] {
        for limit in [1, 2, u32::MAX] {
            matched_page(suite, by, &log, after, limit).await?;
        }
    }
    // The whole log, so that the envelopes appended to fill pages are read in matched ones.
    let mut after = 1;
    while after < head {
        let page = matched_page(suite, &lib.first, &log, after, u32::MAX).await?;
        after += page.batches.len() as u64;
    }
    Ok(())
}

async fn unmatched<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    offers_read_have(suite)?;
    let log = log_with(suite, &lib.first, 2).await?;
    let head = log.len() as u64;
    let last = &log[head as usize - 1].envelope;
    let mut cut = last.clone();
    cut.pop();
    for (what, after, have) in [
        ("the hash of no envelope", 1, [0; 32]),
        ("the hash of the envelope before", 2, hash(&log[0].envelope)),
        ("the hash of the envelope after", 1, hash(&log[1].envelope)),
        ("the hash of an envelope cut short", head, hash(&cut)),
        ("the last envelope's hash", head + 1, hash(last)),
        ("the last envelope's hash", head + 1000, hash(last)),
        ("the last envelope's hash", i64::MAX as u64, hash(last)),
    ] {
        // Asked twice, so that a server that keeps the hash it was sent is found out.
        for limit in [1, 1, u32::MAX] {
            let limit = Some(limit);
            let conditional = ReadBatches {
                after,
                limit,
                have: Some(have),
            };
            let plain = ReadBatches {
                after: after - 1,
                limit,
                have: None,
            };
            let (page, found) = suite.read(&lib.first, conditional).await?;
            ensure(!page.matched, || {
                format!("a read after {after} of {head} that has {what} is matched")
            })?;
            let (_, due) = suite.read(&lib.first, plain).await?;
            ensure(found == due, || {
                format!(
                    "a read after {after} of {head} that has {what} got {} bytes, and not the {} \
                     of the page after {}",
                    found.len(),
                    due.len(),
                    after - 1
                )
            })?;
        }
    }
    Ok(())
}

async fn malformed_have<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    offers_read_have(suite)?;
    let path = batches_path(lib.id);
    let hash = "0a".repeat(32);
    for query in [
        format!("after=0&limit=1&have={hash}"),
        format!("after=1&have={hash}"),
        format!("after=1&have={hash}&limit=1"),
        format!("after=1&limit=1&have={}", hash.to_uppercase()),
        format!("after=1&limit=1&have={}", &hash[2..]),
        format!("after=1&limit=1&have={hash}&have={hash}"),
        "after=1&limit=1&have=".to_owned(),
    ] {
        suite
            .ask("a read", lib.first.device(), get(format!("{path}?{query}")))
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    Ok(())
}

/// Every request here names the envelope the log holds, so that a server that compares first and
/// answers a match, perhaps from the hash alone, is found out.
async fn refused_have<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    offers_read_have(suite)?;
    let log = log_with(suite, &lib.first, 1).await?;
    let held = hash(&log[log.len() - 1].envelope);
    let naming = |have| {
        let read = ReadBatches {
            after: log.len() as u64,
            limit: Some(1),
            have: Some(have),
        };
        get(read.target(lib.id))
    };
    let first = lib.first.device();
    let recovery = lib.first.library().recovery_signing_key();
    let stranger = new_credentials();
    suite.create(&stranger).await?;
    let by_stranger = suite.sign(stranger.device(), naming(held));
    let other_have = Request {
        target: naming(held).target,
        ..suite.sign(first, naming([0; 32]))
    };
    for (what, request, code) in [
        (
            "a read with have, unsigned",
            naming(held),
            ErrorCode::Unauthenticated,
        ),
        (
            "a read with have by a device of another library, its signature altered",
            forged(by_stranger.clone()),
            ErrorCode::UnknownDevice,
        ),
        (
            "a read with have by a device of another library",
            by_stranger,
            ErrorCode::UnknownDevice,
        ),
        (
            "a read with have, its signature altered",
            forged(suite.sign(first, naming(held))),
            ErrorCode::BadSignature,
        ),
        (
            "a read with another have than was signed",
            other_have,
            ErrorCode::BadSignature,
        ),
        (
            "a read with have signed by the recovery key",
            suite.sign(&recovery, naming(held)),
            ErrorCode::Forbidden,
        ),
    ] {
        suite.send(what, request).await?.refused(&[code])?;
    }
    let request = suite.sign(first, naming(held));
    suite
        .send("a read with have", request.clone())
        .await?
        .body()?;
    suite
        .send("the same read with have again", request)
        .await?
        .refused(&[ErrorCode::ReplayedRequest])
}

/// A server that passed over `have` would answer the page after the envelope it names, which a
/// device cannot tell from a log that lost that envelope.
async fn unoffered_have<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    if suite.caps.read_have {
        return skipped("the capabilities offer read_have");
    }
    let log = log_with(suite, &lib.first, 1).await?;
    for (what, have) in [
        (
            "a read with the hash of the last envelope",
            hash(&log[log.len() - 1].envelope),
        ),
        ("a read with the hash of no envelope", [0; 32]),
    ] {
        let read = ReadBatches {
            after: log.len() as u64,
            limit: Some(1),
            have: Some(have),
        };
        suite
            .ask(what, lib.first.device(), get(read.target(lib.id)))
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    Ok(())
}

async fn unchanged<T: Transport>(
    suite: &Suite<'_, T>,
    lib: &Library,
    early: &[StoredBatch],
) -> Checked {
    if early.is_empty() {
        return skipped("the log could not be read when it was new");
    }
    let first = suite.log(&lib.first).await?;
    same(early, &first)?;
    let second = suite.log(&lib.second).await?;
    ensure(first == second, || {
        "two devices reading the whole log were given different envelopes".to_owned()
    })?;
    // Read once more, one envelope at a time.
    let mut single = Vec::new();
    for after in 0..early.len() as u64 {
        single.extend(suite.page(&lib.second, after, Some(1)).await?.batches);
    }
    same(early, &single)
}
