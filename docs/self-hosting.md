# Building a server

What you have to build to serve fongo-sync libraries, for a backend developer who has not read the
Rust. It covers protocol version 1.

This repository holds no server to run. It holds the protocol ([api][api]), a client, and an
in-memory server for tests, `TestServer` ([server.rs][testserver]). The client's own tests use a
second in-memory server ([client tests' server][clientserver]). Where this page says "both test
servers", it means these two.

Each rule names the file it comes from. A rule that this page derives, and no file states, is marked
*derived*. Where the documentation and the code disagree or are silent, the rule carries a number
such as (U3), which is an entry in [Where the contract is unclear](#where-the-contract-is-unclear).

## What a server is trusted with

A server stores sealed envelopes and files that it can neither read nor alter unnoticed. It is
trusted to keep every envelope it accepted, to show every device the same log in the same order, to
keep the device list and refuse removed devices, and to delete files only by the rules
([protocol][protocol], "What a device relies on the server for"). [security.md](security.md) says
what a dishonest server can still do and what it learns.

Some terms:

- A **library** has a 16-byte id. Its **log** is the server's ordered list of its **envelopes**,
  each a sealed and signed batch of changes.
- A **device** has an Ed25519 signing key. Its device id is the first 16 bytes of the SHA-256 of the
  public key ([keys.rs][keys], `DeviceId::of`).
- The **recovery key** is a signing key that every holder of the library's secret can derive. It is
  listed beside the devices and may only read the device list and add a device.
- A **blob** is a stored file, named by a 32-byte id.
- The **head** is the number of the last envelope in the log, or 0.

The crate `fongo-sync-protocol` builds for `wasm32-unknown-unknown`, needs no threads or async
runtime, and holds the checks a server makes ([protocol][protocol]): `Route::parse`,
`verify_request_digest`, `verify_envelope`, `CreateLibrary::verify`, `BlobInfo::is_valid`,
`BlobDigest`, `Devices::remove`. A server in another language has to reproduce them. The JSON field
names, binary layouts, signed bytes and error bodies are pinned as literal values in
[pinned_contract.rs][pinned].

## Routes

`{library}` is 32 lowercase hex digits, `{id}` 64 lowercase hex digits, and `{n}` a decimal number
with no sign or leading zero. A path in any other form, with a trailing slash or percent-encoding
for example, is no route ([route.rs][route], `Route::parse`). All but the first two paths are under
`/v1/libraries/{library}`.

| Method and path | Signed by | Served when | What it does |
|---|---|---|---|
| `GET /v1/capabilities` | nobody | always | the capabilities document |
| `POST /v1/libraries` | the new device's key | always | creates a library with its first device and its recovery key |
| `GET …/devices` | device or recovery key | always | the device list |
| `POST …/devices` | device or recovery key | always | adds a device, or restores a removed one |
| `POST …/devices/remove` | device | `device_removal` | removes a device, possibly the sender |
| `POST …/batches` | device | always | appends an envelope |
| `GET …/batches?after=N&limit=M` | device | always | a page of the log |
| `GET …/batches?after=N&limit=M&have=X` | device | `read_have` | the same, compared first with the envelope at N |
| `POST …/batches/claiming` | device | `blobs` | appends an envelope and claims blobs in one step |
| `GET …/notifications` | device | `notifications` | upgrades to a WebSocket |
| `POST …/blobs/{id}` | device | `blobs` | begins or resumes an upload |
| `GET …/blobs/{id}` | device | `blobs` | a complete blob's size and chunk count |
| `POST …/blobs/{id}/chunks/{n}` | device | `blobs` | stores one chunk |
| `GET …/blobs/{id}/chunks/{n}` | device | `blobs` | one chunk of a complete blob |
| `POST …/blobs/{id}/complete` | device | `blobs` | completes an upload |
| `POST …/blobs/{id}/whole` | device | `blobs` | stores a one-chunk blob in one request |
| `POST …/blobs/query` | device | `blobs` | which of these blobs are complete |
| `POST …/blobs/claim` | device | `blobs` | claims blobs at the head; answers which are missing |
| `POST …/blobs/retire` | device | `blobs` | marks blobs as no longer referred to |
| `POST …/settled` | device | `blobs` | how far the sender has dealt with the log |
| `GET …/status` | device | `blobs` | entitlement and file storage used |
| `POST …/entitlement` | device | `blobs` | presents an entitlement token |

Paths and methods are from [route.rs][route] and the constants of [api][api]. The "Served when"
column is from [api][api], "Versions and later additions"; the eleven paths under `blobs` are
served all together or not at all. Who may call each is from [api][api], "Versions and later
additions", and agrees with both test servers (`State::handle` in each), except that neither serves
the notification route.

A path that is no route, or a route not served, answers `not_found`. A served route called with
another method answers `method_not_allowed` ([server.rs][testserver], `State::handle`). See (U1) for
where these come in the order of checks.

## Checking a request

### Answers and errors

Any 2xx status is success, and the client does not depend on which. Every error is JSON,
`{"code": "...", "message": "..."}`, with `"fallback": "..."` on codes added since the first
version. The client acts on the code, not on the status ([api][api], first section;
[error.rs][error], `ErrorBody`). [error.rs][error] lists every code with its HTTP status. Two carry
a fallback: `library_lapsed` (`not_entitled`) and `library_deleted` (`library_not_found`).

Requests and answers other than envelopes, pages and chunks are JSON; those three are
`application/octet-stream` ([api][api], `BINARY_CONTENT_TYPE`). Neither test server checks a
request's content type.

### The signature

Every request but `GET /v1/capabilities` carries four headers ([request.rs][request]):

| Header | Value |
|---|---|
| `x-fongo-device` | device id, 32 hex digits |
| `x-fongo-timestamp` | signing time in Unix seconds, decimal |
| `x-fongo-nonce` | 16 random bytes, 32 hex digits |
| `x-fongo-signature` | Ed25519 signature, 128 hex digits |

The signed bytes are, in order ([request.rs][request], `message`):

1. `fongo-sync/v1/request` and a zero byte;
2. the 16-byte device id;
3. the method, as an 8-byte big-endian length and its bytes;
4. the request target with its query, in the same form;
5. the SHA-256 of the body;
6. the timestamp as 8 big-endian bytes;
7. the 16-byte nonce.

Consequences for a deployment:

- The target is signed exactly as sent. A proxy must not rewrite or normalise it, and the server has
  to sit at the root of its origin, with no path prefix ([transport.rs][transport], `Request`).
- The hash is of the whole body, so nothing may take effect before the body has arrived and the
  signature verifies. A body can be hashed as it streams (`verify_request_digest`).
- The Rust code verifies with ed25519-dalek's `verify_strict`, which refuses some signatures that
  other libraries accept. Use an equally strict check, above all for envelopes: one that your server
  accepts and devices refuse stays in the log (*derived*).

### The order of checks

For a request under a library's path ([api][api], "Checking a request"; [server.rs][testserver],
`State::answer`, `handle`, `member`, `device` and `authenticate`; [request.rs][request],
`verify_request_digest`):

| | Check | Failure |
|---|---|---|
| 1 | the library was not deleted | `library_deleted`, on every route, served or not, signed or not |
| 2 | the path is a route that is served, and the method fits (U1) | `not_found`, `method_not_allowed` |
| 3 | the device header is present and well formed | `unauthenticated` |
| 4 | the library exists | `library_not_found` |
| 5 | the library lists the device's key | `unknown_device` |
| 6 | the other three headers are present and well formed | `unauthenticated` |
| 7 | the timestamp is at most `skew_secs` from the server's clock, either side | `stale_request` |
| 8 | the signature verifies under the listed key | `bad_signature` |
| 9 | this device has not used the nonce; it is then recorded | `replayed_request` |
| 10 | the key was not removed | `device_removed` |
| 11 | on a device-only route, the key is not the recovery key | `forbidden` |
| 12 | the body or query parses | `malformed_request` |
| 13 | the route's own checks | below |

The removal check must come after the signature, so that only the holder of a key learns that it was
removed ([api][api], "Versions and later additions"). It applies to every signed route, and to an
append of an envelope the log already holds.

An unsigned request, which is only `GET /v1/capabilities`, needs the path and method alone.

To create a library ([api][api], "Checking a request"; [server.rs][testserver], `State::create`):

| | Check | Failure |
|---|---|---|
| 1 | the body parses, and carries a wrap key and its proof together or neither | `malformed_request` |
| 2 | the headers, timestamp, signature and nonce, as above, under the body's `device_key` | as above |
| 3 | `proof` verifies, and the wrap key's proof if there is one | `invalid_proof` |
| 4 | the device key is not also the recovery key (U2) | `malformed_request` |
| 5 | the id is not taken, by a deleted library either | `library_exists` |
| 6 | the server's policy takes the entitlement, if it wants one | `not_entitled` |

Checks 5 and 6 may come in either order. A device that lost the answer to a create repeats it, is
refused by one or the other, and then reads the device list to learn that the first one worked
([library.rs][library], `create`).

`proof` is the device key's signature over `fongo-sync/v1/create-library`, a zero byte, the library
id, the device key and the recovery key. A wrap key's proof is the device key's signature over
`fongo-sync/v1/wrap-key`, a zero byte, the library id, the device key and the wrap key ([api][api],
`CreateLibrary`, `SignedWrapKey`). `member_proof` cannot be checked by a server: store it and return
it unchanged.

### Nonces

A server must refuse a second request with the same device id and nonce, and this is the whole
defence against replay ([request.rs][request], `RequestAuth`). It holds for every signed request,
reads and chunk uploads included.

- Record a nonce only once the signature verifies ([server.rs][testserver], `State::authenticate`).
- Record it and check it in one atomic step, or two copies of one request sent together both pass
  (*derived*).
- Keep it until the request's timestamp is more than `skew_secs` behind the server's clock. A
  request stamped `skew_secs` ahead stays acceptable for twice `skew_secs` after it arrives, so
  deleting a nonce `skew_secs` after arrival is too early ([api][api], "Checking a request").
- The client signs every request with a fresh nonce, a repeat included ([rpc.rs][rpc],
  `Rpc::exchange`), so a nonce used up by a request that then failed costs it nothing.

### The clock and the `Date` header

`skew_secs` is stated in the capabilities; both test servers use 300. A device whose clock is
further off has every signed request refused with `stale_request`. A link too slow to deliver a 4
MiB chunk within the skew fails in the same way ([client][client], "Files").

Send a `Date` header with the answer to `GET /v1/capabilities`, from the same clock, in the form
`Sun, 06 Nov 1994 08:49:37 GMT`. The client reads it for `SyncReport::clock_offset` and
`clock_offset`, which tell the user by how much their clock is off. It reads no other date format. A
missing header breaks nothing else ([rpc.rs][rpc], `capabilities_and_offset`, `http_date`;
[clock.rs][clock]). A cached capabilities answer would carry an old date, so do not let it be cached
(*derived*).

### Body limits

| Body | Limit | Over it |
|---|---|---|
| an envelope | `max_batch_bytes` | `too_large` |
| a claiming append | the envelope alone counts against `max_batch_bytes`; the ids against `max_query_ids` | `too_large`, `malformed_request` |
| a chunk or `whole` | 4,194,344 bytes | `too_large`, before the body is read |
| a JSON list of blob ids | at least 1024 + 67 × `max_query_ids` bytes must be accepted | `too_large` |
| other JSON | none stated | |

These are from [api][api], "Limits on requests". An id repeated in one list counts once. Where the
size check falls relative to the signature is not settled (U3). To bound what an unauthenticated
sender can make you read, refuse by length first (*derived*).

`rate_limited` (429) is for limits on how often, on any route. Nothing of the refused request may
take effect. Never use `quota_exceeded` for it ([api][api], "Temporary limits").

### What the HTTP client expects

`fongo-sync-http` ([http][http]; [origin.rs][origin]) sets some bounds of its own:

- It trusts the web PKI's root certificates only, so a self-signed certificate is refused. It
  accepts plain `http://` for `localhost` and for loopback, private and link-local IP addresses, not
  for other host names.
- It follows no redirect and decompresses nothing.
- It reads at most 128 MiB of a page, one chunk's length of a chunk, and 1 MiB of anything else,
  the device list among them. The answer to a begin lists every chunk held, at some 88 bytes each,
  so an upload past about 11,900 chunks, some 46 GiB, cannot be resumed (*derived*).
- It gives up after 30 seconds without a byte of the answer, or 300 seconds in all. A request with
  a body gets time to be sent on top of the 30 seconds: 4 KiB a second, so 300 seconds alone bound
  a body of more than about a megabyte.
- It keeps a connection open for the next request for 30 seconds, then opens another. Over HTTP/1.1
  they count from the end of the last request, over HTTP/2 from its start, so one that took longer
  leaves no connection to use again once it ends.

An application may supply a transport of its own with other bounds.

### Capabilities

`GET /v1/capabilities` answers one JSON object ([api][api], `Capabilities`). The client reads it at
the start of every sync. Offering something obliges the server as follows.

| Field | Meaning | What stating it obliges |
|---|---|---|
| `protocol_version` | newest version served; required | serve it; it is 1 today |
| `protocol_versions` | every version served | a list with `protocol_version` in it; absent means that one alone |
| `blobs` | required | true: serve all eleven paths under `blobs`, and keep claims, settled positions and the deletion rules. False: answer them `not_found` and delete no blob. When it turns true, first or again, raise the resume floor of every library ([Files](#files-blobs)) |
| `notifications` | required | true: serve the WebSocket |
| `skew_secs` | required | accept timestamps that far off, and keep nonces accordingly |
| `max_batch_bytes` | largest envelope | accept envelopes up to it. The client cuts its batches to fit, and holds back a row that cannot |
| `max_library_bytes` | envelope bytes per library | (U4) |
| `max_devices` | devices per library, the recovery key and removed ones not counted | accept that many |
| `max_page_batches` | envelopes per page | send no more, whatever `limit` asks |
| `max_page_bytes` | envelope bytes per page | send no more, but a single larger envelope comes alone |
| `max_blob_bytes` | largest blob, in stored bytes | refuse larger ones with `blob_too_large` |
| `max_query_ids` | distinct ids per list | accept that many. The client sends at most 1,000 where it is absent ([files.rs][files], `MAX_IDS`) |
| `blob_wait_days` | least time from a retirement's arrival to the deletion | keep the file that long (U5) |
| `blob_incomplete_days` | idle days after which an incomplete upload may be dropped | do not drop one sooner (U5) |
| `device_removal` | absent means false | true: serve the removal route and refuse removed devices |
| `read_have` | absent means false | true: compare the envelope at the reader's position when it asks ([Conditional reads](#conditional-reads)). False: refuse a query with `have` |

An absent limit means unlimited or undisclosed. A server without a file store can serve libraries
with `blobs` false, but then it has no status or entitlement route, so a subscription can be renewed
only by its operator ([status.rs][status], `present_entitlement`).

## The log

### Numbering

Each library's envelopes are numbered 1, 2, 3 and so on without gaps. The number in the answer to an
append is the one the envelope is read back at, for every device ([protocol][protocol], "What a
device relies on the server for"). Numbers have to fit a signed 64-bit integer ([sync.rs][sync],
`append`).

So each library needs one serialising writer: the next number is the head plus one, and two appends
must never both take it, nor may one take a number and then fail (*derived*). A database sequence
that leaves gaps on rollback will not do.

### Appending

The body of `POST …/batches` is an envelope: format byte 1, library id (16 bytes), device id (16),
key epoch (4, big-endian), nonce (24), ciphertext (LEB128 length, then bytes), Ed25519 signature
(64). The signature is over `fongo-sync/v1/envelope`, a zero byte and everything before the
signature ([envelope.rs][envelope], `Envelope`, `signed_message`).

After the checks above, in the order of [server.rs][testserver], `State::append`, which has no check
for room:

| Check | Failure |
|---|---|
| it is no longer than `max_batch_bytes` | `too_large` |
| it parses, with minimal lengths and nothing after it | `malformed_envelope` (U6) |
| its device id is that of the requesting device | `envelope_wrong_device` |
| its signature verifies under that device's key | `envelope_bad_signature` |
| its library id is that of the path | `envelope_wrong_library` |
| unless the log holds it already: the library is entitled | `not_entitled` |
| unless the log holds it already: there is room | `library_full` (U4) |

The server neither checks nor orders key epochs ([protocol][protocol], "Limits of version 1"). The
answer is `{"seq": N}`.

Send it only once the envelope is stored for good. An envelope whose number was answered and which
is then lost stops the device that sent it with a stored fault that its application has to resolve
([fault.rs][fault], `LogFault`).

`POST …/batches/claiming` takes a LEB128 count, that many 32-byte blob ids, and then the envelope
([blobs.rs][blobs], `ClaimingAppend`). It makes the same checks, and in the same atomic step as the
append records each id as claimed at the envelope's number. If it is refused, neither happens.

### The same envelope twice

A device that lost the answer to an append may send the same bytes again. A server may recognise the
copy or store it as a new envelope; devices apply a copy without effect ([api][api], "Appending an
envelope twice"). A server that recognises one:

- stores nothing and answers the original number;
- for a claiming append, records the claims at that number or later, the head for instance;
- does so also when the library is not entitled.

Recognising needs an index on a hash of the envelope's bytes per library. It must be read in the
transaction that appends (*derived*).

### Reading

`after` is the last number the reader has; `limit` is at least 1 and optional. The query must be
exactly `after=N` or `after=N&limit=M`, else `malformed_request` ([route.rs][route],
`ReadBatches::parse_query`). A server that states `read_have` takes one more form,
[below](#conditional-reads). The page is: format byte 1, a flag byte (1 if more follow, else 0), a
LEB128 count, then for each envelope its number (8 bytes, big-endian), its LEB128 length and its
bytes ([api][api], `BatchPage`).

- A page starts at `after + 1` and has no gaps. An `after` at or past the head gives an empty page.
- It holds at most `limit` envelopes, and may hold fewer. An empty page must not say that more
  follow ([sync.rs][sync], `check_page`).
- The client asks for `max_page_batches`, or 256 where that is absent ([sync.rs][sync],
  `DEFAULT_PAGE`). 256 envelopes of 1 MiB are more than `fongo-sync-http` reads, so bound pages in
  bytes too, and state `max_page_bytes` (*derived*). Where a page takes longer to arrive than the
  transport allows, or is longer than it reads, the client asks again for half as many envelopes
  ([sync.rs][sync], `read_fitting`), having received much of the larger page for nothing.
- A sync begins by reading the last envelope the device already has again, or by asking a server
  that states `read_have` to [compare it](#conditional-reads) ([sync.rs][sync], "What the server is
  relied on for"). An idle sync is therefore at least one unsigned and one signed request.

### Conditional reads

Optional, and worth offering: without it each sync, one with nothing to do included, downloads the
last envelope its device already has, whole. With it the server compares hashes, and an idle sync
gets a page of 3 bytes. A server that offers it states `read_have` and takes
`after=N&limit=M&have=X`, in exactly that order, with N at least 1 and X the SHA-256 of an envelope
as 64 lowercase hex digits ([api][api], "Conditional reads"; [route.rs][route],
`ReadBatches::parse_query_with_have`). `limit`, optional in a plain read, is required here:
`after=N&have=X` is `malformed_request`.

- If the envelope stored at N has the hash X, answer the page after N, with 2 added to the flag byte:
  2 where it ends the log, 3 where more follow. With nothing after N that is the bytes `01 02 00`.
- Otherwise, also where the log ends before N, answer byte for byte what `after=N-1&limit=M` would
  get, without that flag. The device then finds for itself what is wrong with the log.
- X is compared with the SHA-256 of the envelope's bytes, exactly the bytes a read returns at N. It
  is not the hash of an append's request body, which for a claiming append holds the blob ids too,
  nor whatever other hash the server [recognises a copy](#the-same-envelope-twice) by; a hash kept
  for that serves here only if it is this one. Compute it as the envelope is stored, and never keep
  one a reader sent. The answer then needs no read of the envelope's body.
- A match says that the server took that envelope at N, and nothing of whether its stored body can
  still be read. A server that compares kept hashes does not notice a body that was lost or damaged
  since; a device that reads the log from before N does.
- The log the comparison reads has to be as current as a page's: one that lags gives a log that
  ends before N ([below](#what-a-server-may-never-do-to-the-log)).
- Never set that flag in an answer to a query without `have`. A client takes such a page for
  malformed.

A server that does not state `read_have` refuses the query with `malformed_request`, as one written
before it existed does. It must not pass over `have` and answer the rest: the page after N lacks the
envelope at N and does not say that it matched, which looks to a device like a log that lost it. In
Rust `ReadBatches::parse_query` refuses the query, and only a server that states `read_have` calls
`parse_query_with_have`, which gives it `have` to answer by. While a deployment replaces its
instances one by one, state `read_have` only once every instance answers it.

### What a server may never do to the log

- Change, renumber, compact, reorder or drop an envelope. Once it has served bytes at a position it
  serves those bytes there for good, a damaged envelope included ([fault.rs][fault], `LogFault`).
- Serve a shorter log than it has served, even for a moment. A read from a lagging replica does
  that. A device takes it for lost data and stops ([protocol][protocol], "What a device relies on
  the server for"; [fault.rs][fault], `LogFault::Behind`).
- Skip an envelope whose body it cannot read. Fail the request instead (*derived*).

Restoring a library from an older backup breaks the second rule, so every device that had read
further stops until its application resolves the fault. No route removes an envelope; the only way
the log ends is with the library ([Deleting and lapsing
libraries](#deleting-and-lapsing-libraries)).

## Devices and removal

The device list holds every key the library knows, in the order they were added
([api][api], `Devices`, `DeviceRecord`). Each record has the public key, whether it is the recovery
key, the wrap key and its proof and the membership proof as registered, whether it is removed, and
`last_seen`.

- The list must include the recovery key, marked so. The client refuses one without it
  ([devices.rs][devices], `device_list`).
- **Adding** ([api][api], "Devices"). A new key needs a free slot, else `device_limit`, and answers
  201. A key listed and not removed changes nothing and answers 200, stored wrap key and proof
  included. A removed key is restored: it needs a free slot, answers 201, takes the wrap key and
  proof of the new request, and keeps the settled position it had reported. A wrap key whose proof
  does not verify is `invalid_proof` (U7). The answer is the device list.
- **Removing** ([blobs.rs][blobs], `RemoveDevice`; `Devices::remove`). Mark the record removed.
  Naming the recovery key is `forbidden`. Naming an unknown or already removed device changes
  nothing and succeeds. The answer is the device list. From then on refuse the device's requests,
  close its notification channels, and stop waiting for it before deleting files.
- **Never drop a record**, removed ones included. A device stops reading the log at an envelope
  whose signer the list does not hold ([blobs.rs][blobs], `RemoveDevice`).
- **`last_seen`** is the start of the hour in which the key last made a request that authenticated
  ([api][api], "Devices"). So it needs one write an hour at most.

Removal takes effect with its answer, so the check that a device is not removed must read current
state on every request, never a cache or a lagging replica (*derived* from "from then on").

## Files (blobs)

### Shape and chunks

A file is stored as sealed chunks. Every chunk but the last is 4,194,344 bytes: 4 MiB of ciphertext,
a 24-byte nonce and a 16-byte tag. A begin names the total stored size and the chunk count. A server
checks that they are possible ([blobs.rs][blobs], `BlobInfo::is_valid`):

- the last chunk is 41 to 4,194,344 bytes, or from 40 if it is the only one;
- with `p` = size − 40 × chunks, `p` is a padded length: `p` is below 2, or its lowest `e − s` bits
  are zero, where `e` = ⌊log₂ p⌋ and `s` = ⌊log₂ e⌋ + 1 ([file.rs][file], `padme`).

### Uploading and reading

1. **Begin** answers `{"complete": false, "have": [{"n": 0, "sha256": "..."}]}`: the chunks held,
   by increasing index, each with the SHA-256 of its stored bytes, computed by the server. Repeating
   it changes nothing. It is how an upload is resumed.
2. **Chunks** arrive in any order. Until the blob is complete, a chunk sent again replaces the one
   stored.
3. **Complete** names a digest: SHA-256 over the concatenated 32-byte SHA-256 hashes of the chunks,
   in index order. The server compares it with the digest of the chunks it holds at that moment,
   atomically with marking the blob complete, so that no chunk is replaced in between.
4. From then on the blob is readable and never changes.

`whole` does all three for a one-chunk blob. These are from [blobs.rs][blobs], `BlobState`,
`CompleteBlob` and `BlobDigest`. The full table of answers at the edges, such as a chunk sent to a
complete blob, is in [api][api], "Blob routes at their edges"; follow it row by row. A malformed
request is answered before an error about the blob's state, and that before `library_full`,
`not_entitled` or `quota_exceeded`.

A server cannot tell whether the bytes are the file they claim to be. Readers check that.

### Claims

A claim says that an envelope at some position, or a device, refers to a blob. For each blob id only
the greatest position claimed matters.

- A claiming append claims at the envelope's number, and `POST …/blobs/claim` at the current head.
- Record a claim for every id named, whether the server holds that blob complete, incomplete or not
  at all. Claims usually arrive before the file does.
- The answer to `…/blobs/claim` lists the ids that are not complete, and the client uploads those.

Claims cannot be reconstructed later: the server cannot see inside envelopes. For appends that may
have carried none, there are two floors per library ([api][api], "Deleting files", "A server"):

- The **resume floor**. Whenever `blobs` turns true, raise it to the head or above before deleting
  anything. Every id counts as claimed there.
- The **forgotten-claims floor**. A server that drops the record of an id it holds no complete blob
  for first raises this to the highest position that record was claimed at. An id that has no record
  counts as claimed there from when it gets one. Raising the resume floor to the head instead is
  allowed, and simpler.

A server may bound the records per library. A request that needs a new record then answers
`library_full`, and a claiming append so refused appends nothing ([api][api], "Limits on requests").
The bound is not in the capabilities.

### Retirement, `settled` and deletion

- `POST …/blobs/retire` with `{"through": N, "ids": [...]}` says that the log through N does not
  refer to these blobs. `through` above the head is `malformed_request`. Ignore an id that is not
  held complete.
- A retirement is void once its id is claimed at `through` or later, whether the claim came before
  or after it.
- Keep the earliest retirements that are not void, at most four per id, each with its arrival time.
  One sent again must not restart the wait.
- `POST …/settled` with `{"seq": N}` says that the device has dealt with the log through N and has
  nothing unsent. Keep the greatest per device. A `seq` above the head is `malformed_request`; one
  not above the last changes nothing and succeeds.

Delete a complete blob only when all of these hold at once ([api][api], "Deleting files"):

1. the server offers `blobs`;
2. the blob has a retirement that is not void;
3. every device that is neither removed nor the recovery key has reported `settled` at or above that
   retirement's `through`, where one that never reported counts as 0;
4. `blob_wait_days` have passed since that retirement arrived.

A deletion and a claim of the same id must be ordered, so that a claim after the deletion finds the
blob missing. Deleting too little is always safe, so a first server can leave deletion out. It
should still record claims, retirements and settled positions, or it cannot begin deleting safely
later (*derived*).

Incomplete uploads and records with only claims may be dropped once idle, whether or not devices
have settled ([api][api], "Limits on requests"; (U5)).

## Notifications

The upgrade is a `GET` with an empty body and the usual signed headers, for devices only. The server
sends binary messages of nine bytes: format byte 1, then the head as 8 big-endian bytes. It sends
the head on connecting and again after appends, and may send only the latest. It may close at any
time. Two close codes tell the device not to reconnect: 4000, when the same device has opened newer
channels, and 4001, when the device was removed ([notify.rs][notify]).

A notification is only a hint, and devices do not rely on them ([protocol][protocol], "What a device
relies on the server for"). A server can do without. Nothing in this repository serves the channel
or opens it; the client only decodes messages and close codes ([client notify.rs][clientnotify])
(U8).

## Entitlements and the hosted site

A server may have a policy on who is served. A server without one ignores tokens
([blobs.rs][blobs], `Entitlement`), and its status says `"entitled": true`, as `TestServer`'s does.

A token is an opaque string. The protocol sets no format, and nothing ties the token to its bearer,
so verifying it is wholly between the server and whoever issues it. The server has to establish that
it issued or trusts the token, that it has not expired and that it is for this library
([standing.rs][standing], `Standing::NotEntitled`). A token arrives in two places:

- in `entitlement` when creating a library;
- at `POST …/entitlement`, answered with the library's status. One the server cannot verify is
  `not_entitled`. One it can read but no longer acts on, such as one older than the last taken,
  changes nothing and is answered with the status ([blobs.rs][blobs], `Entitlement`).

Never log a token ([status.rs][status], `present_entitlement`).

A library that is **not entitled** is read-only. Appends, claims, retirements and blob writes are
`not_entitled`; every `GET`, blob queries, adding and removing devices, `settled`, status and
entitlement still work. A library **over its file allowance** is refused `quota_exceeded` for
begins, chunks and `whole`, and for nothing else (U9). [api][api], "Entitlement and allowance", has
the table of exceptions. The status counts stored blob bytes, complete or not, and no envelope
bytes.

A hosted service that sells subscriptions also needs a site that issues tokens. The client side of
one is `Library::start_link` and `poll_link` ([hosted.rs][hosted]), which follow OAuth 2.0 device
authorisation (RFC 8628). The site is separate from the sync server. An application names three
paths in `SiteApi`, each a `POST` that succeeds with status 200 exactly:

| Endpoint | Request | Answer |
|---|---|---|
| `start` | `{"library_id", "label"}` | `device_code`, `user_code`, `verification_uri`, `expires_in`, and optionally `interval` |
| `poll` | `{"device_code"}` | 400 with `{"error": ...}` until confirmed; then, once, `{"grant", "library_id", "token_type"}` |
| `entitlement` | no body; `authorization: Bearer <grant>` | `{"token", "library_id"}` |

- `verification_uri` has to be a page of the site itself. `user_code` is at most 16 letters, digits
  and hyphens. Codes and grants are at most 512 printable ASCII characters, tokens 4,096, and an
  answer 16 KiB.
- `poll` errors are `authorization_pending`, `slow_down`, `access_denied`, `expired_token` and
  `invalid_grant`.
- `library_id` has to be the library asked about, and `token_type` the one in `SiteApi::grant_type`.
- 401 from `entitlement` means the grant was revoked. 429 means busy, with `retry-after` in seconds.
- The client fetches a token just before it uses it and never stores it, so a token need live only a
  few minutes.

## Deleting and lapsing libraries

The protocol has no route to delete a library. A server may delete one of its own accord
([api][api], "Deleted libraries"):

- Every route under its path, served or not, answers `library_deleted` before anything else is
  checked.
- A create of its id answers `library_exists`. An id once created is never created again.
- A server that keeps no record of the ids it deleted must still refuse to create one while it keeps
  that library's storage. Keeping the id for good is the simple way.

`library_lapsed` (402) is for a library that is kept but not served until its subscription is
renewed, a stage after read-only ([error.rs][error]; [standing.rs][standing],
`Standing::LibraryLapsed`). Its rules are not written down (U10).

## What must be stored, and how consistently

"One step" means one transaction, or the same effect by other means. Every consistency need below is
within one library: no operation spans two.

| State | Size | Consistency | Kept |
|---|---|---|---|
| Library record: id, recovery key, floors, entitlement | under 1 KB | created only if the id is free, in one step with its first two device records | while the library exists; the id for good |
| Device list | a few hundred bytes a key | read current on every signed request; adding counts the live devices in the same step | for good, removed keys included |
| Log index: number, envelope hash, length, where the body is | about 100 bytes an envelope | one writer per library; read current | for good |
| Envelope bodies | up to `max_batch_bytes` each | durable before the number is answered; never overwritten | for good |
| Nonces | about 50 bytes a signed request | checked and inserted in one step, strongly consistent across all of the server's instances | until timestamp + `skew_secs` |
| Blob records: shape, hash of each chunk, complete or not, last activity | under 100 bytes, and as much again a chunk | completing compares the digest and sets the mark in one step; no chunk changes after | until the blob is deleted or an idle upload dropped |
| Blob bytes | up to 4,194,344 bytes a chunk | a chunk is durable before it is acknowledged; reads are of complete blobs only | as the record |
| Claims: greatest position per blob id | under 100 bytes an id | in one step with the append that carries them; ordered with deletion | until the record is dropped, then through the floor |
| Retirements: `through` and arrival time, at most four per blob | small | ordered with claims and deletion | until void or the blob is deleted |
| Settled position per device | 8 bytes a device | never goes back; read in the step that deletes | as the device record, through removal |
| File bytes used | 8 bytes a library | counted with the chunks stored, if there is an allowance | with the library |

The steps that must each be atomic:

- **Create**: the id is free, then the library and its two keys.
- **Append**: the device is not removed, is this a known envelope, entitled, room, take head + 1,
  write the index row, record all claims.
- **Nonce**: check and insert.
- **Add a device**: count, then insert or restore.
- **Complete a blob**: compare hashes, then mark.
- **Delete a blob**: all four conditions, then mark it gone.
- **Begin to offer `blobs`**: raise the floor to the head, before any deletion. An append made with
  no claim has to end up at or below the floor.

These lists are *derived* from the rules in the sections above.

### Mapping this to a platform: guidance, not tested here

No such server has been built or tested in this repository. This is a reading of the contract
against the kind of parts a cloud platform offers, with Cloudflare's as the example. Statements
about Cloudflare are from its documentation as read in December 2026; check them.

- **A strongly consistent coordinator per library**, such as a Durable Object named by the library
  id, with its own transactional storage. It fits everything in the list of atomic steps: the device
  list, the log index, nonces, blob records, claims, retirements, settled positions, entitlement and
  the note that a library was deleted. It is also the natural holder of notification channels.
- **Or a transactional row store**, such as D1, with a uniqueness constraint on library and number,
  on library and envelope hash, and on device and nonce. Each step then has to be one transaction
  that rechecks its conditions. D1's read replicas [can lag][d1-replicas], so a read of the log
  index, the device list or a nonce has to go to the primary or be bound to the latest write. D1's
  [largest row][d1-limits] is 2 MB, so a full chunk does not fit in one.
- **An object store**, such as R2, for envelope bodies and chunks, which are large and written once.

What cannot live in an object store alone:

- *The log's order and claims.* Position, index row and claims have to commit together, and an
  object store has no transaction over several objects. Listing keys is no substitute for an index:
  it gives neither the next number nor a guard against two writers. A create-only-if-absent write,
  which [R2 has][r2], could give out numbers, but not commit claims and retirements with them.
- *Nonces.* The check has to see every earlier request at once, on every instance.
- *The device list and settled positions.* A stale read lets a removed device in, or lets a file be
  deleted while a device still holds it back.

An eventually consistent store, such as [Workers KV][kv], fits none of the state that has to be
current. A log page read through one can be shorter than one already served, which devices take for
lost data. R2
documents strong consistency, but a cache in front of it does not have it.

An order of writes that follows from the rules:

1. Write the envelope body to the object store under a key never used before, a hash of its bytes
   for instance, and wait until it is durable.
2. Commit the append in the coordinator, naming that key, and only then answer.
3. A failure between the two leaves an object that no row names, which can be collected later. The
   other order can leave a number with no body, which breaks the log.

Chunks go the same way. Give each stored chunk its own key rather than overwriting one per index, so
that a replacement in flight cannot change a blob that has just been completed. To delete a blob,
commit its removal first and delete the objects after, so that a new upload of the same id is not
hit by an old deletion.

Restoring the coordinator's storage to an earlier point rolls the log back, and devices will notice.

## Checking your server

`fongo_sync_testkit::conformance::check` ([conformance][conformance]) sends requests to any server
through a transport and judges the answers by this page. Run it against a test deployment: it
leaves libraries behind, with some four megabytes of files where the server offers files, and sends
some hundreds of requests, several at once, which a rate limit has to let through. `HttpTransport`
is a transport for a real address. The example is not compiled as part of this repository; the one
in the module's documentation, which checks a `TestServer`, is.

```rust
use std::time::{SystemTime, UNIX_EPOCH};

use fongo_sync_http::{HttpTransport, Origin};
use fongo_sync_testkit::conformance::{Options, check};

let now = || {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
};
let server = HttpTransport::new(Origin::parse("http://127.0.0.1:8080")?)?;
let report = check(&server, Options { now: &now, entitlement: None }).await;
println!("{report}");
assert!(report.passed());
```

A server that creates a library only with an entitlement needs `entitlement`, a function that gives
a token the server takes for the library id it is called with.

The report names every check, the section of this page it tests, and whether it passed, failed or
was skipped, with the reason. The checks cover:

- requests: the capabilities, the order of the checks, signatures, nonces sent twice and at once,
  the skew, body limits and the error codes;
- the log: numbering, appends at once, the same envelope twice, refused envelopes, pages, and
  conditional reads where the capabilities offer them, or that they are refused where not;
- devices: adding, listing, the limit, removal, and what a removed device is refused;
- two and three devices with SQLite databases that edit apart and converge;
- files, where the capabilities offer them: uploads in chunks and whole, reading, queries, claims,
  claiming appends, `settled` and the bytes counted.

What the capabilities do not offer is skipped, and so is what this page lists as unclear, unless
both readings have a part in common, which is then checked.

Passing is necessary, not sufficient. The suite sees only answers. It cannot move the server's
clock, stop the server, lapse or delete a library, or wait for days, and a race that a server loses
only sometimes may not show. Test the rest yourself, in particular:

- a crash between storing an envelope and answering its number;
- a request sent again just inside the skew, up to twice `skew_secs` after it was first sent;
- a log read from a lagging replica, or after a backup was restored;
- a claim racing a deletion, and a removal racing an append;
- the deletion of retired blobs, with the waits before it;
- notifications;
- a library that is not entitled, over its allowance, lapsed or deleted, and a full log;
- rate limits.

The other executable statements of the contract are:

- [pinned_contract.rs][pinned] and [pinned.rs][pinnedbytes], the exact bytes of messages,
  signatures and envelopes, which a server in another language can use as test vectors;
- `TestServer` and its tests ([testkit tests][testkittests]), and the client's own test server and
  tests ([client tests][clienttests]). Both servers pass the suite ([testkit][conformancetests],
  [client][clientconformance]), and servers broken on purpose fail it.

The tests of [membership.rs][membershiptests] with `over_http` in their names run whole
applications through `HttpTransport`, and are the closest model to copy for a test of your own
application.

`TestServer` covers less than the protocol. It has no notifications, waits before deletion, bound
on blob records or rate limits ([server.rs][testserver], `TestServer`). It also has no
`max_library_bytes`, `max_page_bytes` or `max_blob_bytes`, no `library_lapsed`, and sends no `Date`
header.

## Where the contract is unclear

Here the protocol's documentation, the two test servers and the client disagree or are silent. Until
one of them is changed, the choice is yours; what a client tolerates is given where it was checked.

- **U1. Unserved routes and methods against authentication.** The protocol says that an unserved
  route answers `not_found`, not when. Both test servers answer `not_found` and `method_not_allowed`
  before they authenticate. `Route::methods` ([route.rs][route]) says that it is for an `allow`
  header, which no documentation asks for and neither test server sends.
- **U2. A library whose device key is its recovery key.** `TestServer` refuses it with
  `malformed_request`. The client's test server accepts it, and the protocol does not mention it.
- **U3. Size limits against the signature.** The protocol says that an oversized chunk is refused
  before the body is read, which has to be before the signature can be checked. Both test servers
  authenticate first for chunks and envelopes. `TestServer` checks the size first for claiming
  appends and lists of ids. No limit is stated for the JSON of creating a library, adding a device
  or the other small messages.
- **U4. A log that is full.** `max_library_bytes` says how large a log may be, but not which code
  refuses an append past it, nor that a recognised copy is still accepted. The client's test server
  answers `library_full`, and the client is documented to expect it ([fault.rs][fault],
  `resend_all`). `TestServer` has no such limit. [api][api], "Limits on requests", describes
  `library_full` for blobs only.
- **U5. Waits that are not stated.** The rule for deleting needs `blob_wait_days` to have passed,
  and that field may be absent. Nothing says what then holds; the client's test server waits 7 days.
  Likewise nothing says when an idle upload may be dropped where `blob_incomplete_days` is absent,
  how long a record with only claims must be idle, or what counts as activity.
- **U6. A malformed envelope in a claiming append.** `ClaimingAppend` ([blobs.rs][blobs]) promises
  the same errors as a plain append, so `malformed_envelope`. Both test servers answer
  `malformed_request`. The client seals again after either ([sync.rs][sync], `run`).
- **U7. A bad wrap key proof for a key already listed.** The protocol leaves open whether it is
  `invalid_proof` or a success that changes nothing ([api][api], "Devices"). Both test servers
  refuse it.
- **U8. Notifications.** Untested in this repository on either side. Not stated: how many channels a
  device may have before 4000 closes one, what keeps a channel alive, whether an empty log announces
  0, and what happens to open channels when a library lapses or is deleted.
- **U9. "Over its allowance".** The protocol refuses a library that is over. Both test servers
  refuse a chunk that would take it over, let an upload begin while the use is at or below the
  allowance, and let an upload already begun be begun again even when it is over.
- **U10. `library_lapsed`.** [error.rs][error] and the README say that the server "serves nothing"
  until renewal. The protocol's documentation does not say which routes answer it, whether before
  authentication, or how a device can renew if the entitlement route answers it too. It is not in
  the table of [api][api], "Entitlement and allowance". Neither test server has such a stage. The
  safe reading is to answer it after authentication and keep the entitlement route working
  (*derived*).
- **U11. How long nonces are kept, and for whom.** [request.rs][request] says while the first
  request "is inside the skew window", which reads as `skew_secs` and has to be up to twice that. It
  keys nonces by device, not by library. As the signed path names the library, a store per library
  catches every replay under a library's path as well (*derived*).
- **U12. Claims of a deleted blob.** The forgotten-claims floor is stated for ids with no complete
  blob. Nothing says whether deleting a complete blob may drop its claims. `TestServer` drops them
  and raises no floor. The client's test server keeps them until they are idle and then raises its
  floor, which is the safe choice.
- **U13. Malformed against not entitled.** The protocol answers a malformed request first. The
  client's test server checks entitlement before a retirement's `through`, and whether a blob exists
  before the body of `complete`. `TestServer` follows the protocol.
- **U14. A bound on device records.** [standing.rs][standing] says that a server may also bound all
  the records a library keeps, removed ones included, with `device_limit`. The protocol describes
  `device_limit` for live devices only, and no capability states such a bound.
- **U15. Rate limits against authentication.** Not stated whether `rate_limited` comes before or
  after the signature, or whether a request so refused uses up its nonce. The client signs afresh
  either way.

[api]: ../crates/protocol/src/api/mod.rs
[blobs]: ../crates/protocol/src/api/blobs.rs
[client]: ../crates/client/src/lib.rs
[clientconformance]: ../crates/client/tests/conformance.rs
[clientnotify]: ../crates/client/src/notify.rs
[clientserver]: ../crates/client/tests/support/mod.rs
[clienttests]: ../crates/client/tests
[clock]: ../crates/client/src/clock.rs
[conformance]: ../crates/testkit/src/conformance/mod.rs
[conformancetests]: ../crates/testkit/tests/conformance.rs
[d1-limits]: https://developers.cloudflare.com/d1/platform/limits/
[d1-replicas]: https://developers.cloudflare.com/d1/best-practices/read-replication/
[devices]: ../crates/client/src/devices.rs
[envelope]: ../crates/protocol/src/envelope.rs
[error]: ../crates/protocol/src/api/error.rs
[fault]: ../crates/client/src/fault.rs
[file]: ../crates/protocol/src/file.rs
[files]: ../crates/client/src/files.rs
[hosted]: ../crates/app/src/hosted.rs
[http]: ../crates/http/src/lib.rs
[keys]: ../crates/protocol/src/keys.rs
[kv]: https://developers.cloudflare.com/kv/concepts/how-kv-works/
[library]: ../crates/client/src/library.rs
[membershiptests]: ../crates/app/tests/membership.rs
[notify]: ../crates/protocol/src/api/notify.rs
[origin]: ../crates/http/src/origin.rs
[pinned]: ../crates/protocol/tests/pinned_contract.rs
[pinnedbytes]: ../crates/protocol/tests/pinned.rs
[protocol]: ../crates/protocol/src/lib.rs
[r2]: https://developers.cloudflare.com/r2/reference/consistency/
[request]: ../crates/protocol/src/request.rs
[route]: ../crates/protocol/src/api/route.rs
[rpc]: ../crates/client/src/rpc.rs
[standing]: ../crates/client/src/standing.rs
[status]: ../crates/client/src/status.rs
[sync]: ../crates/client/src/sync.rs
[testkittests]: ../crates/testkit/tests/server.rs
[testserver]: ../crates/testkit/src/server.rs
[transport]: ../crates/client/src/transport.rs
