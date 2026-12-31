//! The checks of `docs/self-hosting.md`, "Checking a request": what a server refuses, in which
//! order, and that nothing it refuses takes effect.

use fongo_sync_client::protocol::api::{
    CAPABILITIES_PATH, ErrorCode, LIBRARIES_PATH, ReadBatches, Route, SignedWrapKey, batches_path,
    devices_path,
};
use fongo_sync_client::protocol::{
    DeviceId, HEADER_DEVICE, HEADER_NONCE, HEADER_SIGNATURE, HEADER_TIMESTAMP, SigningKey,
};
use fongo_sync_client::{Request, Transport, clock_offset};

use super::Report;
use super::probe::{
    Checked, Library, SIGNED_HEADERS, Suite, adding, another_device, ensure, envelope, envelope_of,
    failed, forged, get, header, new_credentials, post, post_json, post_text, random_16,
    random_blob, sign_at, skipped, with_header,
};

const ORDER: &str = "The order of checks";
const SIGNATURE: &str = "The signature";
const NONCES: &str = "Nonces";
const CLOCK: &str = "The clock and the `Date` header";
const LIMITS: &str = "Body limits";
const ROUTES: &str = "Routes";
const ENTITLEMENTS: &str = "Entitlements and the hosted site";

/// The longest body sent to find out whether a server keeps to a limit it states.
const LONGEST: u64 = 32 << 20;
/// How many copies of one request are sent at once.
const COPIES: usize = 8;

pub(super) async fn run<T: Transport>(suite: &Suite<'_, T>, report: &mut Report) {
    report
        .run(
            CLOCK,
            "the capabilities carry the server's time in a Date header",
            date(suite),
        )
        .await;
    let mut made = None;
    report
        .run(
            ORDER,
            "a library is created and a second device joins it with the recovery key",
            async {
                made = Some(suite.library().await?);
                Ok(())
            },
        )
        .await;
    // Every check below needs a library, and the report has failed without one.
    let Some(lib) = &made else { return };

    report
        .run(
            ROUTES,
            "a path in any but the documented form is not_found",
            unknown_paths(suite, lib),
        )
        .await;
    report
        .run(
            ROUTES,
            "a served route called with another method is method_not_allowed",
            other_methods(suite, lib),
        )
        .await;
    report
        .run(
            ROUTES,
            "a route the capabilities do not offer is not_found",
            unserved_routes(suite, lib),
        )
        .await;

    report
        .run(
            ORDER,
            "a signed request with a header missing or malformed is unauthenticated",
            malformed_headers(suite, lib),
        )
        .await;
    report
        .run(
            ORDER,
            "a request for a library that does not exist is library_not_found, whatever its \
             signature",
            unknown_library(suite),
        )
        .await;
    report
        .run(
            ORDER,
            "a key the library does not list is unknown_device, whatever its signature",
            unknown_device(suite, lib),
        )
        .await;
    report
        .run(
            SIGNATURE,
            "a request altered after it was signed is bad_signature and takes no effect",
            altered(suite, lib),
        )
        .await;
    report
        .run(
            ORDER,
            "a signature that does not verify is refused before the body or query is judged",
            signature_before_body(suite, lib),
        )
        .await;
    report
        .run(
            CLOCK,
            "a timestamp inside the skew is accepted on either side of the clock",
            inside_the_skew(suite, lib),
        )
        .await;
    report
        .run(
            CLOCK,
            "a timestamp outside the skew is stale_request on either side of the clock",
            outside_the_skew(suite, lib),
        )
        .await;
    report
        .run(
            ORDER,
            "a stale timestamp is refused before the signature is checked",
            stale_before_signature(suite, lib),
        )
        .await;

    report
        .run(
            NONCES,
            "a request sent again is replayed_request, a read as well as a write",
            replayed(suite, lib),
        )
        .await;
    report
        .run(
            NONCES,
            "a nonce the device has used is refused on another request",
            nonce_used_elsewhere(suite, lib),
        )
        .await;
    report
        .run(
            NONCES,
            "a request refused after its signature verified has used up its nonce",
            nonce_of_a_refusal(suite, lib),
        )
        .await;
    report
        .run(
            NONCES,
            "a request whose signature does not verify uses up no nonce",
            nonce_of_a_forgery(suite, lib),
        )
        .await;
    report
        .run(
            NONCES,
            "two devices may use the same nonce",
            nonce_of_another_device(suite, lib),
        )
        .await;
    report
        .run(
            NONCES,
            "of copies of one request sent at once, one is served",
            copies_at_once(suite, lib),
        )
        .await;

    report
        .run(
            ORDER,
            "the recovery key is forbidden every route but reading and adding devices",
            recovery_key(suite, lib),
        )
        .await;
    report
        .run(
            ORDER,
            "a body that does not parse is malformed_request",
            malformed_bodies(suite, lib),
        )
        .await;
    report
        .run(
            ORDER,
            "a query in any but the documented form is malformed_request",
            malformed_queries(suite, lib),
        )
        .await;

    report
        .run(
            ORDER,
            "a create whose body does not parse is malformed_request, signed or not",
            create_malformed(suite),
        )
        .await;
    report
        .run(
            ORDER,
            "a create is checked as any request is, under the key its body names",
            create_unsigned(suite),
        )
        .await;
    report
        .run(
            ORDER,
            "a create whose proof does not verify is invalid_proof and takes no id",
            create_unproven(suite),
        )
        .await;
    report
        .run(
            ORDER,
            "a create of an id already taken is library_exists and changes nothing",
            create_taken(suite, lib),
        )
        .await;
    report
        .run(
            ENTITLEMENTS,
            "a create without a token the server takes is not_entitled",
            create_unentitled(suite),
        )
        .await;

    report
        .run(
            LIMITS,
            "an envelope of max_batch_bytes is accepted and a longer one is too_large",
            longest_envelope(suite, lib),
        )
        .await;
}

fn list(lib: &Library) -> Request {
    get(devices_path(lib.id))
}

async fn date<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let exchange = suite
        .send("an unsigned request", get(CAPABILITIES_PATH))
        .await?;
    let Some((_, value)) = exchange
        .response
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("date"))
    else {
        return skipped(
            "the answer has no Date header; the contract says a server should send one, and \
             devices then cannot say how far their clock is off",
        );
    };
    match clock_offset(suite.transport, suite.options.now).await {
        Ok(Some(offset)) if offset.unsigned_abs() <= suite.caps.skew_secs => Ok(()),
        Ok(Some(offset)) => failed(format!(
            "the Date header {value:?} is {offset} seconds behind the time given to this suite, \
             more than the skew of {}; one of the two clocks is wrong",
            suite.caps.skew_secs
        )),
        Ok(None) => failed(format!(
            "the Date header {value:?} is not in the form `Sun, 06 Nov 1994 08:49:37 GMT`"
        )),
        Err(error) => failed(format!("reading the server's time: {error}")),
    }
}

async fn unknown_paths<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let id = lib.id.to_hex();
    let blob = random_blob().to_hex();
    for target in [
        "/v1/nothing".to_owned(),
        format!("/v1/libraries/{id}/nothing"),
        format!("/v1/libraries/{id}/devices/"),
        format!("/v1/libraries/{id}/%64evices"),
        format!("/v1/libraries/{}/devices", &id[1..]),
        format!("/v1/libraries/{id}/batches/claiming/more"),
        format!("/v1/libraries/{id}/blobs/{blob}/chunks/00"),
        format!("/v1/libraries/{id}/blobs/{}/chunks/0", &blob[1..]),
    ] {
        suite
            .ask("a signed request", lib.first.device(), get(target))
            .await?
            .refused(&[ErrorCode::NotFound])?;
    }
    Ok(())
}

async fn other_methods<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let mut requests = vec![get(LIBRARIES_PATH), post(CAPABILITIES_PATH, "")];
    if suite.caps.device_removal {
        requests.push(get(Route::RemoveDevice(lib.id).path()));
    }
    if suite.caps.blobs {
        requests.extend([
            get(Route::BatchesClaiming(lib.id).path()),
            get(Route::Settled(lib.id).path()),
            post(Route::Status(lib.id).path(), ""),
        ]);
    }
    for request in requests {
        suite
            .ask("a signed request", lib.first.device(), request)
            .await?
            .refused(&[ErrorCode::MethodNotAllowed])?;
    }
    Ok(())
}

async fn unserved_routes<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let blob = random_blob();
    let mut requests = Vec::new();
    if !suite.caps.device_removal {
        requests.push(post(Route::RemoveDevice(lib.id).path(), "{}"));
    }
    if !suite.caps.notifications {
        requests.push(get(Route::Notifications(lib.id).path()));
    }
    if !suite.caps.blobs {
        requests.extend([
            post(Route::BatchesClaiming(lib.id).path(), ""),
            post(Route::Blob(lib.id, blob).path(), "{}"),
            get(Route::Blob(lib.id, blob).path()),
            post(Route::BlobChunk(lib.id, blob, 0).path(), ""),
            get(Route::BlobChunk(lib.id, blob, 0).path()),
            post(Route::BlobComplete(lib.id, blob).path(), "{}"),
            post(Route::BlobWhole(lib.id, blob).path(), ""),
            post(Route::BlobsQuery(lib.id).path(), "{}"),
            post(Route::BlobsClaim(lib.id).path(), "{}"),
            post(Route::BlobsRetire(lib.id).path(), "{}"),
            post(Route::Settled(lib.id).path(), "{}"),
            get(Route::Status(lib.id).path()),
            post(Route::Entitlement(lib.id).path(), "{}"),
        ]);
    }
    if requests.is_empty() {
        return skipped("the capabilities offer every route");
    }
    for request in requests {
        suite
            .ask("a signed request", lib.first.device(), request)
            .await?
            .refused(&[ErrorCode::NotFound])?;
    }
    Ok(())
}

async fn malformed_headers<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    for name in SIGNED_HEADERS {
        let request = suite.sign(lib.first.device(), list(lib));
        let value = header(&request, name).to_owned();
        let mut cases = vec![
            (format!("a request without {name}"), None),
            (
                format!("a request with {name} cut short"),
                Some(value[..value.len() - 1].to_owned() + "x"),
            ),
        ];
        if name == HEADER_TIMESTAMP {
            cases.push((
                format!("a request with a sign in {name}"),
                Some(format!("+{value}")),
            ));
        } else {
            cases.push((
                format!("a request with {name} one digit short"),
                Some(value[1..].to_owned()),
            ));
        }
        for (what, value) in cases {
            let request = suite.sign(lib.first.device(), list(lib));
            suite
                .send(&what, with_header(request, name, value.as_deref()))
                .await?
                .refused(&[ErrorCode::Unauthenticated])?;
        }
    }
    Ok(())
}

async fn unknown_library<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let nobody = new_credentials();
    let request = || suite.sign(nobody.device(), get(devices_path(nobody.library_id())));
    for (what, request) in [
        ("a request for a library never created", request()),
        (
            "a request for a library never created, its signature altered",
            forged(request()),
        ),
    ] {
        suite
            .send(what, request)
            .await?
            .refused(&[ErrorCode::LibraryNotFound])?;
    }
    Ok(())
}

async fn unknown_device<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    // A device of another library on the same server, so that a server that looks for the key
    // among all it knows is found out.
    let stranger = new_credentials();
    suite.create(&stranger).await?;
    let read = get(ReadBatches {
        after: 0,
        limit: None,
        have: None,
    }
    .target(lib.id));
    for request in [
        list(lib),
        read,
        post(batches_path(lib.id), envelope(&stranger)),
    ] {
        let signed = suite.sign(stranger.device(), request);
        suite
            .send(
                "a request signed by a device of another library, its signature altered",
                forged(signed.clone()),
            )
            .await?
            .refused(&[ErrorCode::UnknownDevice])?;
        suite
            .send("a request signed by a device of another library", signed)
            .await?
            .refused(&[ErrorCode::UnknownDevice])?;
    }
    Ok(())
}

async fn altered<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let before = suite.log(&lib.first).await?;
    let first = lib.first.device();
    let signed = |request| suite.sign(first, request);
    let page = |after| {
        get(ReadBatches {
            after,
            limit: None,
            have: None,
        }
        .target(lib.id))
    };
    let append = || post(batches_path(lib.id), envelope(&lib.first));

    let other_key = |key: &SigningKey, request| {
        let id = DeviceId::of(&first.verifying_key()).to_hex();
        with_header(suite.sign(key, request), HEADER_DEVICE, Some(&id))
    };
    let timestamp = |request: Request| {
        let later = header(&request, HEADER_TIMESTAMP).parse().unwrap_or(0) + 1;
        with_header(request, HEADER_TIMESTAMP, Some(&later.to_string()))
    };
    let nonce = |request: Request| {
        let other = signed(list(lib));
        with_header(request, HEADER_NONCE, Some(header(&other, HEADER_NONCE)))
    };
    let recovery = lib.first.library().recovery_signing_key();
    for (what, request) in [
        (
            "an append with one digit of its signature changed",
            forged(signed(append())),
        ),
        (
            "an append whose signature is all zeros",
            with_header(signed(append()), HEADER_SIGNATURE, Some(&"0".repeat(128))),
        ),
        (
            "an append with another envelope than was signed",
            Request {
                body: append().body,
                ..signed(append())
            },
        ),
        (
            "a read with another query than was signed",
            Request {
                target: page(0).target,
                ..signed(page(1))
            },
        ),
        (
            "a request with another method than was signed",
            Request {
                method: fongo_sync_client::Method::Get,
                ..signed(post(devices_path(lib.id), ""))
            },
        ),
        (
            "an append with a later timestamp than was signed",
            timestamp(signed(append())),
        ),
        (
            "an append with another nonce than was signed",
            nonce(signed(append())),
        ),
        (
            "an append that names one device and is signed by another",
            other_key(lib.second.device(), append()),
        ),
        (
            "an append that names a device and is signed by the recovery key",
            other_key(&recovery, append()),
        ),
    ] {
        suite
            .send(what, request)
            .await?
            .refused(&[ErrorCode::BadSignature])?;
    }
    let after = suite.log(&lib.first).await?;
    ensure(after == before, || {
        format!(
            "the log held {} envelopes before appends that were refused and {} after",
            before.len(),
            after.len()
        )
    })
}

async fn signature_before_body<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    for (what, request) in [
        (
            "a device to add that is not JSON, its signature altered",
            post_text(devices_path(lib.id), "not JSON"),
        ),
        (
            "an append that is no envelope, its signature altered",
            post(batches_path(lib.id), "no envelope"),
        ),
        (
            "a read without a query, its signature altered",
            get(batches_path(lib.id)),
        ),
    ] {
        suite
            .send(what, forged(suite.sign(lib.first.device(), request)))
            .await?
            .refused(&[ErrorCode::BadSignature])?;
    }
    Ok(())
}

async fn inside_the_skew<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    // Half of it, which leaves the other half for the two clocks to differ by.
    let half = suite.caps.skew_secs / 2;
    let now = suite.now();
    for (what, at) in [
        (
            "a request stamped half the skew ago",
            now.saturating_sub(half),
        ),
        ("a request stamped half the skew ahead", now + half),
    ] {
        let request = sign_at(lib.first.device(), list(lib), at, random_16());
        suite.send(what, request).await?.body()?;
    }
    Ok(())
}

/// Timestamps outside the skew whatever the clocks differ by, given that the server accepts this
/// suite's other requests.
fn stale<T: Transport>(suite: &Suite<'_, T>) -> [(&'static str, u64); 2] {
    let far = suite.caps.skew_secs.saturating_mul(2).saturating_add(60);
    let now = suite.now();
    [
        ("long ago", now.saturating_sub(far)),
        ("far ahead", now.saturating_add(far)),
    ]
}

async fn outside_the_skew<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    for (when, at) in stale(suite) {
        for request in [list(lib), post(batches_path(lib.id), envelope(&lib.first))] {
            let request = sign_at(lib.first.device(), request, at, random_16());
            suite
                .send(&format!("a request stamped {when}"), request)
                .await?
                .refused(&[ErrorCode::StaleRequest])?;
        }
    }
    Ok(())
}

async fn stale_before_signature<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    for (when, at) in stale(suite) {
        let request = sign_at(lib.first.device(), list(lib), at, random_16());
        suite
            .send(
                &format!("a request stamped {when}, its signature altered"),
                forged(request),
            )
            .await?
            .refused(&[ErrorCode::StaleRequest])?;
    }
    Ok(())
}

async fn replayed<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let before = suite.log(&lib.first).await?.len();
    let read = get(ReadBatches {
        after: 0,
        limit: None,
        have: None,
    }
    .target(lib.id));
    let append = post(batches_path(lib.id), envelope(&lib.first));
    let add = post_json(devices_path(lib.id), &adding(&lib.second));
    for request in [list(lib), read, append, add] {
        let request = suite.sign(lib.first.device(), request);
        suite.send("a request", request.clone()).await?.body()?;
        suite
            .send("the same request again", request)
            .await?
            .refused(&[ErrorCode::ReplayedRequest])?;
    }
    let after = suite.log(&lib.first).await?.len();
    ensure(after == before + 1, || {
        format!("an append and its replay took the log from {before} envelopes to {after}")
    })?;

    let new = new_credentials();
    let create = suite.sign(
        new.device(),
        post_json(LIBRARIES_PATH, &suite.creating(&new)),
    );
    suite.send("a new library", create.clone()).await?.body()?;
    suite
        .send("the same create again", create)
        .await?
        .refused(&[ErrorCode::ReplayedRequest])
}

async fn nonce_used_elsewhere<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let nonce = random_16();
    let sign = |request| sign_at(lib.first.device(), request, suite.now(), nonce);
    suite.send("a request", sign(list(lib))).await?.body()?;
    let append = post(batches_path(lib.id), envelope(&lib.first));
    suite
        .send("an append signed with that request's nonce", sign(append))
        .await?
        .refused(&[ErrorCode::ReplayedRequest])
}

async fn nonce_of_a_refusal<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let request = suite.sign(lib.first.device(), get(batches_path(lib.id)));
    suite
        .send("a read without a query", request.clone())
        .await?
        .refused(&[ErrorCode::MalformedRequest])?;
    suite
        .send("the same read again", request)
        .await?
        .refused(&[ErrorCode::ReplayedRequest])
}

async fn nonce_of_a_forgery<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let request = suite.sign(lib.first.device(), list(lib));
    suite
        .send("a request, its signature altered", forged(request.clone()))
        .await?
        .refused(&[ErrorCode::BadSignature])?;
    suite
        .send("the request as it was signed", request)
        .await?
        .body()?;
    Ok(())
}

async fn nonce_of_another_device<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let nonce = random_16();
    for (what, device) in [
        ("a request", &lib.first),
        ("another device's request with the same nonce", &lib.second),
    ] {
        let request = sign_at(device.device(), list(lib), suite.now(), nonce);
        suite.send(what, request).await?.body()?;
    }
    Ok(())
}

async fn copies_at_once<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let append = post(batches_path(lib.id), envelope(&lib.first));
    for request in [list(lib), append] {
        let request = suite.sign(lib.first.device(), request);
        let copies = vec![request; COPIES];
        let answers = suite.at_once("one of 8 copies at once", copies).await?;
        let (served, refused): (Vec<_>, Vec<_>) = answers.iter().partition(|a| a.is_success());
        for answer in &refused {
            answer.refused(&[ErrorCode::ReplayedRequest])?;
        }
        if served.len() != 1 {
            let answer = served.last().or(refused.last()).expect("copies were sent");
            return Err(answer.unexpected(&format!(
                "one of the copies to be served, and {} were",
                served.len()
            )));
        }
    }
    Ok(())
}

async fn recovery_key<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let recovery = lib.first.library().recovery_signing_key();
    let before = suite.log(&lib.first).await?.len();
    for request in suite.device_routes(&lib.first) {
        suite
            .ask("a request signed by the recovery key", &recovery, request)
            .await?
            .refused(&[ErrorCode::Forbidden])?;
    }
    let after = suite.log(&lib.first).await?.len();
    ensure(before == after, || {
        format!("refused appends took the log from {before} envelopes to {after}")
    })?;
    suite
        .ask(
            "a request for the device list signed by the recovery key",
            &recovery,
            list(lib),
        )
        .await?
        .body()?;
    Ok(())
}

async fn malformed_bodies<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let new = another_device(&lib.first);
    let full = serde_json::to_value(adding(&new)).expect("protocol messages serialise");
    let with = |field: &str, value: serde_json::Value| {
        let mut body = full.clone();
        body[field] = value;
        body.to_string()
    };
    for (what, body) in [
        ("a device to add that is empty", String::new()),
        ("a device to add that is not JSON", "not JSON".to_owned()),
        ("a device to add with no key", "{}".to_owned()),
        (
            "a device to add whose key is too short",
            with("device_key", "00".into()),
        ),
        (
            "a device to add with a wrap key and no proof of it",
            with("wrap_proof", serde_json::Value::Null),
        ),
        (
            "a device to add with a proof of a wrap key it lacks",
            with("wrap_key", serde_json::Value::Null),
        ),
        (
            "a device to add whose member_proof is not hex",
            with("member_proof", "zz".into()),
        ),
    ] {
        suite
            .ask(
                what,
                lib.first.device(),
                post_text(devices_path(lib.id), &body),
            )
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    let listed = suite.devices(&lib.first).await?;
    let key = new.device().verifying_key();
    ensure(listed.devices.iter().all(|d| d.public_key != key), || {
        "a device whose add was refused is listed".to_owned()
    })
}

async fn malformed_queries<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let path = batches_path(lib.id);
    for query in [
        "",
        "?after=",
        "?after=x",
        "?after=-1",
        "?after=+1",
        "?after=00",
        "?after=18446744073709551616",
        "?limit=1",
        "?limit=1&after=0",
        "?after=0&",
        "?after=0&limit=0",
        "?after=0&limit=4294967296",
        "?after=0&limit=1&more=1",
    ] {
        let request = get(format!("{path}{query}"));
        suite
            .ask("a read", lib.first.device(), request)
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    Ok(())
}

async fn create_malformed<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let new = new_credentials();
    let mut half = serde_json::to_value(suite.creating(&new)).expect("messages serialise");
    half["wrap_proof"] = serde_json::Value::Null;
    for (what, body) in [
        ("a create that is not JSON", "not JSON".to_owned()),
        ("a create that names no library", "{}".to_owned()),
        (
            "a create with a wrap key and no proof of it",
            half.to_string(),
        ),
    ] {
        let request = post_text(LIBRARIES_PATH, &body);
        suite
            .send(&format!("{what}, unsigned"), request.clone())
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
        suite
            .ask(what, new.device(), request)
            .await?
            .refused(&[ErrorCode::MalformedRequest])?;
    }
    Ok(())
}

async fn create_unsigned<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let new = new_credentials();
    let request = post_json(LIBRARIES_PATH, &suite.creating(&new));
    suite
        .send("a create, unsigned", request.clone())
        .await?
        .refused(&[ErrorCode::Unauthenticated])?;
    suite
        .send(
            "a create, its signature altered",
            forged(suite.sign(new.device(), request.clone())),
        )
        .await?
        .refused(&[ErrorCode::BadSignature])?;
    suite
        .ask(
            "a create signed by another key than its device_key",
            new_credentials().device(),
            request.clone(),
        )
        .await?
        .refused(&[ErrorCode::BadSignature])?;
    for (when, at) in stale(suite) {
        suite
            .send(
                &format!("a create stamped {when}"),
                sign_at(new.device(), request.clone(), at, random_16()),
            )
            .await?
            .refused(&[ErrorCode::StaleRequest])?;
    }
    suite
        .ask(
            "a request for the library whose creates were refused",
            new.device(),
            get(devices_path(new.library_id())),
        )
        .await?
        .refused(&[ErrorCode::LibraryNotFound])
}

async fn create_unproven<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    let new = new_credentials();
    let other = new_credentials();
    let right = suite.creating(&new);

    let mut proof = right.clone();
    proof.proof = suite.creating(&other).proof;
    let mut recovery = right.clone();
    recovery.recovery_key = other.library().recovery_signing_key().verifying_key();
    let mut wrap = right.clone();
    let wrap_key = new.wrap_key().expect("new credentials have one");
    wrap.wrap = Some(SignedWrapKey::new(
        new.library_id(),
        other.device(),
        wrap_key,
    ));
    for (what, create) in [
        ("a create with another library's proof", proof),
        (
            "a create with another recovery key than was proven",
            recovery,
        ),
        ("a create whose wrap key another device signed", wrap),
    ] {
        suite
            .ask(what, new.device(), post_json(LIBRARIES_PATH, &create))
            .await?
            .refused(&[ErrorCode::InvalidProof])?;
    }
    suite.create(&new).await?;
    Ok(())
}

async fn create_taken<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let before = suite.devices(&lib.first).await?;
    let intruder = another_device(&lib.first);
    for (what, by) in [
        ("the create of a library, by its own device", &lib.first),
        ("the create of a library, by another device", &intruder),
    ] {
        let create = post_json(LIBRARIES_PATH, &suite.creating(by));
        suite
            .ask(what, by.device(), create)
            .await?
            .refused(&[ErrorCode::LibraryExists])?;
    }
    let after = suite.devices(&lib.first).await?;
    let keys = |list: &fongo_sync_client::protocol::api::Devices| {
        let key = |d: &fongo_sync_client::protocol::api::DeviceRecord| d.public_key;
        list.devices.iter().map(key).collect::<Vec<_>>()
    };
    ensure(keys(&before) == keys(&after), || {
        "a create that was refused changed the library's device list".to_owned()
    })
}

async fn create_unentitled<T: Transport>(suite: &Suite<'_, T>) -> Checked {
    if suite.options.entitlement.is_none() {
        return skipped("the options give no entitlement, so the server is taken to want none");
    }
    let new = new_credentials();
    for (what, entitlement) in [
        ("a create without a token", None),
        (
            "a create with a token nobody issued",
            Some("conformance".to_owned()),
        ),
    ] {
        let mut create = suite.creating(&new);
        create.entitlement = entitlement;
        suite
            .ask(what, new.device(), post_json(LIBRARIES_PATH, &create))
            .await?
            .refused(&[ErrorCode::NotEntitled])?;
    }
    Ok(())
}

async fn longest_envelope<T: Transport>(suite: &Suite<'_, T>, lib: &Library) -> Checked {
    let Some(max) = suite.caps.max_batch_bytes else {
        return skipped("the capabilities state no max_batch_bytes");
    };
    if max > LONGEST {
        return skipped(format!(
            "max_batch_bytes is {max}, more than this suite sends"
        ));
    }
    let max = max as usize;
    let (Some(longest), Some(longer)) = (
        envelope_of(&lib.first, max),
        envelope_of(&lib.first, max + 1),
    ) else {
        return failed(format!("max_batch_bytes is {max}, too few for an envelope"));
    };
    suite.append(&lib.first, &longest).await?;
    suite
        .ask(
            "an envelope one byte longer than max_batch_bytes",
            lib.first.device(),
            post(batches_path(lib.id), longer),
        )
        .await?
        .refused(&[ErrorCode::TooLarge])
}
