# Batch format 2 and three contract changes

Status: a proposal, all but C4. Nothing else here has been built or tested, and nothing in the code
reads or writes format 2. It was written against revision `c55c1d4`; the sizes come from a short
script that encodes the layouts below. Names marked *new* do not exist yet. Line numbers are
approximate. Section 8 lists what the owner has to decide before any of it is built.

Since it was written, client layout 8 has been taken by the table of skipped envelopes
(`fongo_client_refused`), and layout 9 by the facts layout 8 packed into `blobs_seen`. The layout
this design adds is therefore **10**, and is called that below.
C4, the conditional read of 2.8, has been built as designed there: [self-hosting.md](self-hosting.md)
and `crates/protocol/src/api/mod.rs` are its contract now.

Terms. *Position*: an envelope's number in a library's log, from 1. *Content*: the bytes of a batch
before padding. *Statement*: what a batch says its author had read of the log. *K1*, *K2*: the kernel
release that can read format 2, and the later one that can write it.

Throughout, `H` is SHA-256, integers are big-endian, and *varint* is the minimal unsigned LEB128 that
`wire.rs` already reads and writes. `zigzag(n)` for a signed 64-bit n is `(n << 1) ^ (n >> 63)`.

---

## 1. Scope

| Item | Decision | Security value | Bytes | Server cost | Risk |
|---|---|---|---|---|---|
| S6 padding | in, batch format 2 | high: today an envelope's size gives the edit's length to the byte | adds about 10% on average above 512 bytes; a one-field edit grows from 229 to 655 | none | low |
| C7 encoding | in, batch format 2 | none by itself; pays for S6 | 1,000 changes: 92,523 to 32,912, padding included | none | medium: a new decoder of untrusted input |
| S3 statement | in, batch format 2, **without the per-device counter** | high: the only check that crosses devices | 34 to 38 per batch, 33 to 37 more with an own append | none | medium: false accusations are the hazard |
| C4 conditional read | in, separate capability | none | saves one envelope per idle check | removes an object read per idle check | low |
| C8 nonces on reads | **in**, contract change only | slightly negative, argued in 5.6 | about 50 stored per read, for minutes | removes the largest cost of an idle check | low |
| S10 origin in signatures | in, last, separate | low today | about 30 per request | one flag per device | low to medium: a downgrade rule |
| S1 rotation | sketch | high, but needs its own design | | | high |
| C3/S4 compaction, erasure | sketch | high for customers' rights | | | high |

Where this departs from the expectation:

- **S6, C7 and S3 do share a format.** All three change only the sealed plaintext, and each new format
  costs one "readers first" rollout. Three formats would cost three.
- **S3 has no counter.** A counter describes the *device's* history, and a database restored from a
  backup or copied to another machine repeats or reverses it honestly. The statement describes the
  *log*, so it stays true through both. It also finds everything the counter would find among devices
  that read one another (5.3).
- **S3 raises a notice, not a `LogFault`.** A `LogFault` stops every sync until `resend_all`. The
  accusing envelope stays in the log, so `resend_all`, which reads from the start, would meet it again
  for ever. Any one member could stop every device in the library permanently.
- **C4 has no occasional full read.** A lying server can answer that read with the old bytes, so it
  proves nothing. An honest server that was restored or renumbered fails the hash comparison.
- **C8 moves into scope.** For one million idle checks the nonce writes cost more than everything else
  together (4.3), and the change is a sentence in the contract and no client code.
- **S10 is last.** `move_to_library` always creates a new library id
  (`crates/client/src/moving.rs`), so no flow in this repository has one library on two servers. The
  exposure needs an operator to copy a log, or a user to point the same library at a hostile origin.

C7 does not make small edits smaller. One 12-byte value costs 87 bytes of plaintext now and 121 in
format 2, because the statement outweighs the grouping. C7 pays on rows and on bulk work.

Compression stays out. It makes length depend on content, and padding only partly hides that.

The envelope format byte stays 1, `PROTOCOL_VERSION` stays 1, and the AAD, the signature label and
`sealed_len` are unchanged.

---

## 2. Specification

### 2.1 Batch format 2

The whole batch is plaintext inside the AEAD. Nothing below is visible to the server except through
the ciphertext's length. The AAD stays
`"fongo-sync/v1/batch\0" | envelope format 1 | library 16 | device 16 | epoch 4`. The batch's format
byte is inside the ciphertext and so is authenticated by the AEAD tag and by the Ed25519 signature.

```
batch
  format            1        = 2
  flags             1        bit 0: an own append follows the statement. Bits 1-7 must be 0
  seen_seq          varint   p, the last position the author had read; 0 for none
  seen_fingerprint  32       F_p, the log's fingerprint at p (2.3)
  own_ahead         varint   only if bit 0: s - p, at least 1
  own_digest        32       only if bit 0: H(envelope bytes) of the author's envelope at s
  extra             varint length, then that many bytes; a format-2 reader ignores them
  groups            varint   number of groups
  group ...
  padding           zero bytes to the end

group
  collection        name reference
  gid               16
  wall              varint   zigzag(wall_ms - previous group's wall_ms), u64 subtraction that wraps,
                             read as i64; the first group's previous is 0
  counter           varint   at most 2^32 - 1
  node              node reference
  n                 varint   changes in this group, at least 1
  n times:
    field           name reference
    value

name reference      varint r. r = 0: a varint length and that many UTF-8 bytes follow.
                    r > 0: the r-th entry of the name table
node reference      varint r. r = 0: 16 bytes follow, which become the next entry of the node table.
                    r > 0: the r-th entry of the node table

value               tag 1, then
  0 null            nothing
  1 integer         varint of zigzag(i64)
  2 real            8 bytes, as in format 1
  3 text            varint length, UTF-8
  4 blob            varint length, bytes
  5 reference       16
```

Rules:

1. **Tables.** They start empty in each batch and number entries from 1. Collections and fields share
   one name table. An inline name of at most 64 bytes becomes the next entry. A longer one never does
   and is written inline each time.
2. **Long collection names.** A group whose collection name is longer than 64 bytes must have `n = 1`.
   Otherwise one long name would be copied into every change of its group, and a 1 MiB batch could
   ask for gigabytes.
3. **Order.** Reading the groups in order, and the changes in each, gives the changes in the order they
   were given to the encoder. A group is a *run* of consecutive changes that share collection, gid and
   clock. The encoder must not gather changes that are apart: `one_write`, `write_goes_on` and
   `ends_inside_set` in `crates/sqlite` depend on the order.
4. **Encoder.** It is deterministic. It makes each run as long as rule 2 allows, and refers to the table
   whenever the name or node is in it.
5. **Decoder.** It accepts groupings and redefinitions the encoder would not produce. It must not
   accept a reference beyond the table (*new* `DecodeError::BadReference`), `n = 0` or `n > 1` against
   rule 2 (`BadLength`), `own_ahead = 0` or `p + own_ahead` overflowing u64 (`BadLength`), a counter
   over u32 (`BadLength`), or a non-minimal varint (`BadLength`).
6. **Limit.** A batch holds at most 65,535 changes. The decoder adds up `n` as it reads and refuses
   above that (*new* `TooManyChanges`). It must not reserve memory by a claimed count: a change can be
   2 bytes here, against 47 in format 1. With rules 1 and 2, decoded memory is bounded by a constant
   times the input plus about 20 MB (65,535 changes of roughly 290 bytes).
7. **Padding.** Any number of zero bytes, including none. A non-zero byte is refused (*new*
   `NonZeroPadding`). The reader does not check *how much* padding there is, so the padding function
   can change later without a new format.
8. **Unknown flags and tags** are `UnsupportedFlags` and `UnknownValueTag`, as now. `later()` in
   `sync.rs` already turns both into a stop that keeps the envelope for a later build. Flags are read
   before anything that follows them.
9. **`extra`** is written empty (one byte, 0). It is for later statements that an old reader may safely
   ignore. Anything an old reader must not ignore takes a flag or a new format.

### 2.2 Padding function

What is padded is the content: everything from `format` to the last value, before encryption.

```
bucket(c):
  if c <= 512: return 512
  e = floor(log2(c - 1))
  step = 2^(e - 2)
  return c rounded up to a multiple of step

padded(c, L) = min(bucket(c), L)
```

`L` is the largest plaintext with `sealed_len(L) <= max_batch_bytes`; with no limit there is no `min`.
For 1 MiB, L is 1,048,432. The sizes are 512, 640, 768, 896, 1,024, 1,280, 1,536, 1,792, 2,048,
2,560 and so on: 45 sizes up to 1 MiB. Above 512 bytes the overhead is always under 25%.

| Content | Padmé (used for files) | This function | Powers of two |
|---|---|---|---|
| 121 | 128 | 512 | 128 |
| 2,149 | 2,176 | 2,560 | 4,096 |
| 30,986 | 31,744 | 32,768 | 32,768 |

Padmé shows a 2 KB note's length to within 128 bytes, and a note is sent whole at every edit, so the
server could follow its growth. It suits files, which are large and rarely rewritten. Powers of two
hide more but cost up to 100% and leave half of the space under the server's limit unused. The floor
of 512 makes a one-field edit and a whole new highlight (121 and 376 bytes of content in 2.6) the same
size. It costs about 0.43 KB per small envelope: ten million of them are 4.3 GB.

This is a judgement, not a derivation. Rule 7 is what makes it safe to change.

**What fits.** Whether changes fit is decided on the *unpadded* content against L. Padding therefore
never changes which rows can be sent.

**Fallback to format 1.** `too_large_of` and `set_too_large` in `crates/sqlite/src/collect.rs` hold
back rows by format-1 size. They stay as they are. Format 2 can exceed format 1 by the statement
(up to 85 bytes with an own append) and a few more, so a change that the kernel released may not fit.
When the front of the outbox (one change, or one set write that must stay whole) does not fit in L,
or has more than 65,535 changes, that one envelope is sealed in format 1 exactly as today. It is
unpadded, but its content is within about 100 bytes of the limit or it is exceptionally large.

### 2.3 Log fingerprint

It is the chain the client already keeps (`chain_start` and `chain_step` in
`crates/client/src/state.rs`), unchanged, moved to the protocol crate because it is now on the wire:

```
D   = "fongo-sync/v1/log-chain\0"
F_0 = H(D | 0x00 | library id 16)
F_s = H(D | 0x01 | F_(s-1) | s as 8 bytes | H(envelope bytes at s))
```

All 32 bytes are sent. A server can insert junk envelopes, which readers refuse but still hash, so it
can search for collisions of a shortened fingerprint offline.

A device that refused an envelope because it never came twice alike chained a marker in the place of
`H(envelope bytes at s)`, so its F differs from there on though the log is the same. Before F goes on
the wire, such a device must state none past that position, or 2.5 finds a disagreement that is not one.

### 2.4 What the author states

Read in the same transaction that seals the envelope (`Sealing::claim`):

- `(p, F_p)` is `(chain_seq, chain)` of `fongo_client_state`. **Not the cursor**: an older build may
  have moved the cursor without the chain. With no stored chain, `p = 0` and `F_0`.
- If `fongo_client_appended` has a row for this library with `seq > p`, the own append is the row with
  the greatest `seq`: `own_ahead = seq - p`, `own_digest = digest`. Otherwise bit 0 is clear.

The own append matters because a device that sends several envelopes before reading again has a chain
that ends before them.

The statement means: *when this was sealed, the log I had read had fingerprint F_p at p, and the server
had told me that my envelope with digest D was at s.* It does not say that the edits were made
knowing the log to p. No merge rule may use it.

A recorded `sending` envelope is resent byte for byte, as now. Its statement may be old, and an old
statement is still true.

### 2.5 What a reader stores, checks and reports

**Stored** (client layout 10, all in `state.rs`):

```sql
CREATE TABLE fongo_client_chain (
  library BLOB NOT NULL, seq INTEGER NOT NULL, chain BLOB NOT NULL,
  PRIMARY KEY (library, seq)) WITHOUT ROWID;

CREATE TABLE fongo_client_splits (
  library BLOB NOT NULL, device BLOB NOT NULL,
  first INTEGER NOT NULL,      -- position of the first envelope that disagreed
  last INTEGER NOT NULL,       -- position of the latest one
  claimed INTEGER NOT NULL,    -- greatest position any of them named, capped at i64::MAX
  kind INTEGER NOT NULL,       -- 1 position, 2 history, 3 own envelope; of the latest
  dismissed INTEGER,           -- value of `last` when the application dismissed it
  PRIMARY KEY (library, device)) WITHOUT ROWID;

ALTER TABLE fongo_client_state ADD COLUMN writes INTEGER;  -- 3.3: NULL, 1 or 2
```

`fongo_client_chain` is the *window*: the fingerprints of the last 1,024 positions, about 64 KB a
library. It is written in the transaction that writes `chain_seq` and `chain`: in `Pull::commit`, in
`acknowledge` when the append follows the cursor, and in `record_chain`. A commit writes only the
last 1,024 of the positions it covers, then deletes `seq <= chain_seq - 1024`. Gaps are allowed.
Position 0 is always known, since F_0 is computed.

A window, rather than sparse checkpoints, means every statement within reach can be checked exactly.
A server that wants one to go unchecked must delay it by more than 1,024 envelopes.

**Checked.** For each envelope at position q that opens as format 2, before its fingerprint joins the
window. `F` is the window together with the positions passed so far in this pull:

1. `p >= q`: disagreement, kind *position*. The author had read more of the log than this log had.
2. Else, if `F[p]` is known and differs from `seen_fingerprint`: kind *history*.
3. If there is an own append at s:
   a. `s >= q`: kind *position*.
   b. Else, if `F[s-1]` and `F[s]` are known and `chain_step(F[s-1], s, own_digest) != F[s]`: kind
      *own envelope*.
4. If nothing disagreed and `F[p]` was known and equal: *agreement at p*.
5. Otherwise unchecked. Nothing is recorded or reported.

The author's own device id gets no exemption. Envelopes in format 1, refused ones and ones stepped
past have no statement and are not checked.

**Recorded**, in the transaction that commits the envelope's changes and the cursor:

- A disagreement inserts or updates the author's row: `last = q`, `claimed = max(claimed, p, s)`.
- An agreement at `p >= claimed` deletes the author's row. The bound matters: without it, a server
  could close a split by delivering an old envelope that agrees about an early position.

**Reported.**

```rust
// SyncReport, new field: the splits that are recorded and not dismissed when the sync ends.
pub splits: Vec<LogSplit>,

pub struct LogSplit { pub device: DeviceId, pub first: u64, pub last: u64, pub kind: SplitKind }
pub enum SplitKind { Position, History, OwnEnvelope }   // non_exhaustive

pub async fn splits(conn, library) -> Result<Vec<LogSplit>, Error>;
pub async fn dismiss_split(conn, library, device) -> Result<(), Error>;
pub async fn fingerprint_at(conn, library, seq) -> Result<Option<Fingerprint>, Error>;
```

`splits` is state and not an event, so a failed sync does not lose one. A dismissed split is reported
again only when `last` exceeds `dismissed`.

There is **no new `LogFault` variant**. The envelope's changes are applied, the cursor moves, and
syncing goes on.

`resend_all` is allowed while an undismissed split is recorded, as well as with a stored fault. It
clears the window and the undismissed splits. `move_library` clears both tables for the library it
leaves. The upgrade from layout 9 puts `(chain_seq, chain)` in the window as its first row.

### 2.6 Sizes

Collection `annotations` (11 bytes), field `chapter_title` (13), p = 5,000, no own append. A highlight
row is 8 changes under one clock: `$deleted`, `book` (reference), `chapter_title` (12 bytes), `quote`
(120), `note` (40), `color` (6), `page`, `created_at`.

| Case | v1 plaintext | v1 envelope | v2 content | v2 padded | v2 envelope | Change |
|---|---|---|---|---|---|---|
| one 12-byte value | 87 | 229 | 121 | 512 | 655 | +426 |
| one 2,048-byte note | 2,115 | 2,258 | 2,149 | 2,560 | 2,703 | +20% |
| one new row, 8 changes | 742 | 885 | 376 | 512 | 655 | -26% |
| 1,000 changes, 125 rows | 92,379 | 92,523 | 30,986 | 32,768 | 32,912 | -64% |
| 1,000 changes, 1,000 rows, 12 bytes each | 84,004 | 84,148 | 38,078 | 40,960 | 41,104 | -51% |

The first case worked. Format 1: 3 (format, flags, count) + 12 (collection) + 16 (gid) + 14 (field)
+ 14 (tag, length, value) + 28 (clock) = 87. The ciphertext is 87 + 16 (tag) = 103 bytes, whose length takes one
byte. Envelope: 1 + 16 + 16 + 4 + 24 + 1 + 103 + 64 = 229. Format 2: 2 (format, flags) + 2 (p) + 32 + 1 (extra) + 1 (groups) + 13 (collection) + 16 +
6 (wall) + 1 (counter) + 17 (node) + 1 (n) + 15 (field) + 14 (value) = 121. Padded to 512; envelope
125 + 2 + 528 = 655.

### 2.7 Vectors

For library id `01` x 16, with envelopes at 1 and 2 whose bytes are the ASCII strings `one` and `two`:

```
F_0 5b6394b413c119d26ed7f31e891b5df2e9786ac6e0b43080bfc363d732bd94f1
F_1 e41eba8f7a6958ef6e7266a91ce1b468731560c8b2045da5c1882f55d98a8f66
F_2 b0acf2c8af00088da40770b9cc29ff3cd59bca4c5878bc16edfa4d35b0ea251b
```

Vector A: statement (0, F_0); one change `things`, gid `04` x 16, `title` = text `hello`, clock
(1700000000000, 2, node `07` x 16). Content, 100 bytes:

```
02 00 00 5b6394b413c119d26ed7f31e891b5df2e9786ac6e0b43080bfc363d732bd94f1 00 01
00 06 7468696e6773 04040404040404040404040404040404 80a0abfef962 02
00 07070707070707070707070707070707 01 00 05 7469746c65 03 05 68656c6c6f
```

Vector B: statement (2, F_2) with an own append at 4 and digest `44` x 32; three changes: the same
entity and clock with `$deleted` = 0 and then `title` = `hello`; then gid `05` x 16, `title` = integer
-1, clock (1699999999999, 0, same node). Content, 169 bytes:

```
02 01 02 b0acf2c8af00088da40770b9cc29ff3cd59bca4c5878bc16edfa4d35b0ea251b
02 4444444444444444444444444444444444444444444444444444444444444444 00 02
00 06 7468696e6773 04040404040404040404040404040404 80a0abfef962 02
00 07070707070707070707070707070707 02
   00 08 2464656c65746564 01 00
   00 05 7469746c65 03 05 68656c6c6f
01 05050505050505050505050505050505 01 00 01 01
   03 01 01
```

SHA-256 of each padded to 512 bytes: A
`130e3e94cd04d9a480c1074c68339a7b13b04cbc002887200526b8b941d0d7cf`, B
`4b0628c8e8d405c34fc1d7ed06f11a144c0d76459fc602bf3c7259f1d79d38f4`. These came from an independent
Python encoder, so agreement with the Rust one is evidence. Pin sealed envelopes of both as well.

### 2.8 C4: conditional read

New capability field `read_have: bool`, absent when false like `device_removal`.

Request: `GET .../batches?after=N&limit=M&have=X`. The query is exactly that, in that order. N is at
least 1. X is `H(envelope bytes at N)` as 64 lower-case hex digits. `have` without `limit` is
malformed. A client sends `have` only where the capability is offered, since a server without it
answers `malformed_request`.

Answer:

- If the server stores an envelope at N whose hash is X: the page of envelopes after N, with page flag
  bit 1 (`matched`) set. Bit 0 (`more`) keeps its meaning. The page may be empty.
- Otherwise: byte for byte the page that `after=N-1&limit=M` would get, with bit 1 clear.

The server compares with a hash it computed from the bytes it stored. It must not store a hash that a
client sent, nor set bit 1 on a request without `have`. The client refuses a page with bit 1 set when
it sent no `have`, as it refuses unknown page flags now.

Client: where `read_pages` now reads `after = cursor - 1` and compares the first envelope with the
anchor, it sends `after = cursor, have = anchor`. If `matched`, the anchor holds and the page is new
envelopes. If not, the page goes through the existing comparison, which finds `Behind` or `Rewritten`
as today. With cursor 0, no anchor, or no capability, the request is as today. `check_page`, which
requires a page to continue the log one by one, starts from N+1 or from N accordingly.

### 2.9 C8: nonces on reads

The rule in `crates/protocol/src/request.rs` and `api/mod.rs` becomes:

> A server must refuse a repeated nonce on every signed `POST` and on `GET .../notifications`. It may
> accept a repeat of any other signed `GET`, and then need not record the nonce.

Everything else on those `GET`s is still checked: timestamp against skew, signature, and whether the
device is *now* a member. Clients keep sending fresh nonces. There is no capability, as no client can
tell the difference. A server that keeps `last_seen` should round it (to an hour, say), or it writes
a row on every read anyway.

### 2.10 S10: the origin in the request signature

New capability `signed_origin: bool`, absent when false. New header `x-fongo-origin`. The signed
message, under a new label:

```
"fongo-sync/v2/request\0"
device id            16
origin length        8     then the origin's bytes
method length        8     then the method
target length        8     then the path with its query, as sent
H(body)              32
timestamp            8
nonce                16
```

The origin is the ASCII serialisation `crates/http/src/origin.rs` produces (`Origin::as_str()`):
lower case, no trailing slash, default port omitted, such as `https://sync.example.org`.

Client: `Transport` gains `fn origin(&self) -> Option<&str> { None }`. `HttpTransport` returns its
origin. `Rpc::exchange` signs the new message and sends the header when the transport names an origin
*and* the capability is offered; otherwise it signs as today. The default keeps every existing
`Transport` compiling.

Server:

1. With `x-fongo-origin` present, the origin must equal, byte for byte, one of the origins in the
   server's **configuration**. It must not be compared with the `Host` header, which the sender
   controls. A mismatch is `bad_signature`. Then the new message is verified.
2. Without it, the present message is verified, unless the device is marked (3), when the answer is
   `bad_signature`.
3. When a request verifies under rule 1, the server marks the device's record, once, for good.

The mark is needed because the capability comes from the server. A hostile server B can deny the
capability, collect old-style signatures and replay them to A within the skew. The mark closes that
from the device's first request to A. Before then the gap remains.

A consequence to document: a device that has used the new signature cannot go back to a build that
lacks it.

---

## 3. Compatibility and rollout

### 3.1 What existing builds do with format 2

- `decode_batch` (`batch.rs`, ~45) answers `UnsupportedVersion(2)`.
- `open` returns `EnvelopeError::Batch(..)`. `later()` (`sync.rs`, ~2198) maps a version above
  `BATCH_FORMAT` to `Unknown::BatchFormat(2)`.
- `read_pages` stops there. The cursor stays before the envelope, `report.newer` is set, and
  `found_of` in `crates/app/src/notices.rs` turns that into `needs_update`. The outbox is still sent.
- After an update, reading resumes at that envelope. Nothing is lost.

This holds only for builds that contain **`6f73966`** ("Stop at envelopes a later version may have
written instead of skipping them", 27 November 2026). **An older build skips a format-2 envelope and
silently loses its changes.**

### 3.2 Old envelopes

`open` reads the batch's first byte and dispatches: 1 to today's decoder, untouched, and 2 to the new
one. The format-1 decoder, its encoder (needed by 2.2) and their pinned vectors stay for good.
`Opened` gains `seen: Option<Seen>`, which is `None` for format 1.

`BATCH_FORMAT` stays 1 and means "the first format". *New* `NEWEST_BATCH_FORMAT` is 2, and `later()`
compares with that. `crates/client/tests/newer.rs` uses `BATCH_FORMAT + 1` to mean "a format from the
future", so it must change to `NEWEST_BATCH_FORMAT + 1`, or those tests will test something else.

### 3.3 Readers ship before writers

Two mechanisms, both exact.

**Between releases.** K1 contains the decoder, the checks and layout 10, and no path from `sync` to the
format-2 encoder. The encoder is public in the protocol crate for tests. K2 adds the path. An
application ships K1 in one release and K2 in a later one.

**Within K2, per library.** `fongo_client_state.writes` says what this device writes:

| Value | Meaning | Set when |
|---|---|---|
| NULL | undecided, seals format 1 | the library is new here, with cursor 0 |
| 1 | format 1 | a pull opens a format-1 envelope while NULL; or the layout 10 upgrade finds cursor > 0 |
| 2 | format 2 | a pull opens a format-2 envelope; or a pull reaches the head while NULL; or the application calls *new* `upgrade_batches(conn, library)` |

It never goes from 2 to 1. Pulls come before sends in a sync, so a new library is decided before its
first envelope. Only envelopes that *open* count, so the server cannot set the value. K1 maintains
the column and does not act on it.

- **New libraries** start in format 2 by themselves.
- **Existing libraries** stay in format 1 until some member's application calls `upgrade_batches`. The
  other K2 devices follow when they read its first envelope. Following is harmless: any older build
  has already stopped at that envelope.
- **A database restored to before the switch** seals format 1 until it reads a format-2 envelope.
  Every reader accepts that.

Two signals were rejected. A *server capability* would let the server hold a library at the unpadded
format, and the server gains by that. *Announcements in the device list* travel through the server,
which can drop them, and a device that has not synced for a year has announced nothing. The kernel
cannot know that every device is updated. The application or its user must say so.

### 3.4 bookmole

bookmole pins this repository at `bd41f69` (checked on 24 December 2026 against its `main`), and
`git merge-base --is-ancestor 6f73966 bd41f69` succeeds: the pin contains the change. So the first
case below applies to every build of bookmole made from that pin or a later one. The second case
matters only if a build from an earlier pin is still installed somewhere, which this repository
cannot tell.

- **Pin contains `6f73966`.** Upgrade to K1, release, later upgrade to K2. An un-updated device shows
  "needs update" and loses nothing.
- **Pin is older.** No bookmole library may contain a format-2 envelope until every device runs K1 or
  later. Release K1 first and do not call `upgrade_batches`. Do not create new libraries on K2 while
  an old build could join one. Where a device's version cannot be established, `Library::remake` and
  `follow` move the library to a new id, which old builds do not read.

C4, C8 and S10 need nothing from bookmole: capabilities are optional, and it ignores unknown ones.

---

## 4. Server impact

### 4.1 S6, C7, S3

**Nothing**, confirmed against the append rules in `docs/self-hosting.md`: a server checks the
envelope's frame, library, device, signature and size, all outside the ciphertext. It stores no new
field and no new row, and cannot tell format 2 from format 1 except by guessing from lengths.
Consistency needs are unchanged.

### 4.2 C4, C8, S10

| | Stores | Checks | Consistency |
|---|---|---|---|
| C4 | nothing new: the index already has each envelope's hash, to recognise duplicates | one comparison, from the index row | that of today's page read |
| C8 | less | no nonce lookup on most reads | those reads no longer need a strongly consistent *write*. They still need a current device list, or a removed device can read on |
| S10 | one flag per device; the list of its own origins | one string comparison | the flag is written with the device record, once |

A server that keeps envelope bytes in an object store answers an idle C4 check without touching it.

### 4.3 What an idle check costs

Prices from Cloudflare's pages on 24 December 2026: Durable Object requests $0.15 per million; rows
written $1.00 per million, deletes included; rows read $0.001 per million; R2 reads (class B) $0.36
per million; R2 storage $0.0185 per GB-month, with $0.015 kept for older subscriptions until 15 March
2027. The Durable Objects page does not say how index updates are counted. Duration is left out.
Assumed: `capabilities` is answered by the Worker, one object per library, a nonce is one row written
and later one deleted, and the envelope is in R2.

| Per million idle checks | Now | C4 | C4 and C8 |
|---|---|---|---|
| object requests | $0.15 | $0.15 | $0.15 |
| nonce rows, written and deleted | $2.00 | $2.00 | 0 |
| R2 read of the last envelope | $0.36 | 0 | 0 |
| **total** | **$2.51** | **$2.15** | **$0.15** |

An idle check also downloads the last envelope now, up to 1 MiB if the last thing sent was an import.
With C4 it downloads a page of 3 bytes. The number of requests does not change with any item.

For format 2, bytes stored matter little. One million one-field edits take 655 MB in place of 229 MB,
under one cent a month more in R2. Bulk imports shrink by half or more.

---

## 5. Threats to the design itself

### 5.1 What padding still leaks

- That an envelope was sent, when, by which device, at which epoch, and in what order.
- Its size bucket. A note growing across a boundary is visible; a long note is distinguishable from a
  highlight. An import is recognisable.
- How many envelopes one sync sends. With 1,000 changes an envelope, a large import's rough size.
- File sizes, to Padmé's precision, and which envelope claims which files.
- An envelope of the largest size, or one just under it that is not a bucket size, which suggests the
  format-1 fallback.
- To an observer of the network, roughly the same from TLS record lengths.

The claim to make in `docs/security.md` is "the length of small edits is hidden, and of larger ones is
known to within a quarter", not "sizes are hidden".

### 5.2 What the statement reveals

To the server: nothing directly. The statement is sealed. Its varints vary the content by a few bytes,
which padding absorbs except at a boundary. To members: how far the author had read when it sealed,
so roughly when it last synced. Members already see its clocks.

### 5.3 What is found and what is not

Found, once an envelope crosses from one side to the other and names a position in the window:

- a server that showed two devices different logs, whatever the difference;
- an envelope withheld from one device and passed over by renumbering;
- a server rolled back after a device read the lost part, even if the *reader* never saw that part;
- an author's acknowledged envelope that the server dropped or replaced.

Not found:

- the newest envelopes being withheld, until a later one arrives that builds on them. Nothing can tell
  this from a quiet library;
- a permanent partition, where nothing ever crosses;
- a device that only reads: it states nothing, so others never learn its view;
- a statement older than the window, or in a batch that was refused or in format 1.

`fingerprint_at` lets two people compare positions in person, which covers the first three.

Why the counter is not missed: a gap in one author's counter shows that an envelope is absent. With
the statement, the author's next envelope either names a position after the absent one, whose
fingerprint covers it, or carries it as the own append. The exception is an author that sent several
envelopes and had only the last acknowledged: an earlier one that was never acknowledged is not
covered, and the sender itself still holds and resends it.

### 5.4 Malicious members, and what to do about an alarm

A member can state anything. It can frame an honest server, or make its own envelopes accuse for
ever. It cannot make *another* member's envelope accuse, since that needs the other's signing key.
The fork detection cannot say which of the two is lying, so:

- the notice names the author and claims no more than the evidence: *"This device and 'Kitchen tablet'
  have been shown different histories. Either the server lost or withheld changes, or that device is
  faulty."*
- nothing happens automatically: no stop, no resend, no removal of the device;
- the application offers: compare fingerprints in person; resend everything from **both** devices
  (`resend_all`), which repairs lost changes in either direction; remove the device; dismiss.

The cost of a lie is one row per author and one dismissible notice. A lying member that states
position 2^63 keeps its split open until dismissed, which harms no one else.

A member can also set `writes` to 2 by sending one format-2 envelope. It could stop old builds by that
envelope alone, so the switch adds nothing.

### 5.5 Copies, restores and replay

Each case below must be a test. In all but the last two, no split may be recorded.

| Case | Why it is not an accusation |
|---|---|
| database restored from a backup | states an older p with the fingerprint that log really had |
| database copied; both copies write as one device | both state what the one log held |
| recorded envelope resent long after | old p: agrees if in the window, unchecked if not |
| the same envelope stored twice by the server | the duplicate is hashed at its own position by all readers; its statement names an earlier one |
| the log copied whole to another server | same library id, same bytes, same fingerprints |
| an older build moved the cursor | the author states `chain_seq`, not the cursor |
| resend after a fault | envelopes are sealed anew with the chain as re-read |
| **server restored from a backup** | *is* reported, rightly: acknowledged envelopes are gone |
| **envelope sealed before a rollback, appended after** | *is* reported, rightly, for the same reason |

In the last two the server need not be malicious, so the wording says "lost or withheld". Those splits
close by themselves once the author states an agreeing position at or beyond the one lost. A device
that joins later reads the same envelopes, and at the end of its first pull reports only those still
open.

A server replaying an old envelope at a new position can close nothing (the `claimed` bound), and can
open nothing, because an old true statement stays true of an unforked log.

### 5.6 Repeated reads (C8)

An attacker needs a signed request, which travels inside TLS: a proxy's log, or a compromised
front end. Within the skew it can repeat that `GET` and receive ciphertext, the device list with its
names, or the library's status, as they are *now*. That is up to twice the skew of newer metadata
than the capture already held. It cannot change anything or read any plaintext. A removed device's
request fails, because membership is checked now. The notifications upgrade stays protected because a
repeat could displace the device's own connection.

### 5.7 What needs review by a cryptographer

I am confident of the parts, which are standard. I am not entitled to certify these uses:

1. **The statement as evidence.** The argument is that Ed25519 over the ciphertext, under a key fixed by
   the AAD, plus collision resistance of the chain, binds a statement to its author. XChaCha20-Poly1305
   is *not* key-committing, so one ciphertext can be made to open under two keys. Today a reader
   derives exactly one key from library and epoch, so I believe this is not reachable. **It becomes
   reachable if key rotation ever allows two secrets for one epoch** (7.1).
2. **The rule that closes a split**, and whether a server that controls ordering can hide a fork from
   every device by it. I found no way, but have no proof.
3. **The padding claim** in 5.1, for repeated edits of one note. A sequence of buckets says more than
   one bucket.
4. **C8**, that no `GET` is or becomes state-changing.

Format 2 can ship to readers (K1) before that review. I recommend it before K2 writes by default.

---

## 6. Implementation plan

Each commit builds and passes by itself. Sizes are changed lines including tests, and are estimates.
Tests come first within each.

**Part 1: readers (release K1)**

1. **Move the log chain to the protocol crate.** ~150. `crates/protocol/src/chain.rs` (new):
   `chain_start`, `chain_step`; `state.rs` uses them. First: pin F_0 to F_2 of 2.7 in `pinned.rs`.
   Existing fingerprints must not move.
2. **Encode and decode batch format 2.** ~900. `crates/protocol/src/batch2.rs` (new): `Seen`,
   `OwnAppend`, `BatchWriter`, `decode_batch_2`, `bucket`; `wire.rs`: zigzag and the new `DecodeError`
   variants. `BatchWriter::push(&Change)` returns the content length so far, so that `Sealing` need
   not encode again for each length it tries. It holds the open group apart, since `n` precedes the
   changes, and counts the length by arithmetic.
   First, pinned: vectors A and B, one vector per value tag, the bucket at 1, 512, 513, 640, 641,
   1,024, 1,025, 2,049 and L.
   Properties: decode(encode(x)) = x in order, for any changes; the encoder is deterministic; the
   length `push` returns is the length written; no input panics; any prefix ending inside the content
   is an error, and any inside the padding decodes the same (AEAD covers truncation there); non-zero
   padding is refused; allocation stays under the bound for a hostile batch, covering rules 1, 2 and 6
   each.
3. **Open both formats.** ~350. `envelope.rs`: `open` dispatches, `Opened::seen`, `seal_batch` seals an
   encoded batch, and `seal` stays for format 1. `sync.rs`: `later()`. `newer.rs`:
   `NEWEST_BATCH_FORMAT + 1`. First: a format-2 envelope applies like the same changes in format 1; an
   unknown flag or tag in format 2 stops. Pin a sealed format-2 envelope.
4. **Client layout 10.** ~500. `state.rs`: `LAYOUT`, `prepare`, `advance`, `record_chain`,
   `move_library`, `resend_all`; the window's writes in `Pull::commit` and `acknowledge`; the `writes`
   column, maintained and unused. First, in `tables.rs`: upgrade from each older layout; a failed
   upgrade leaves the old one; the window holds 1,024 after 3,000 envelopes; gaps are tolerated. The
   test there that uses layout 10 as "later" becomes 11. `make speed` will show added row writes:
   record the new baseline and say so in the commit.
5. **Check statements and report splits.** ~700. `crates/client/src/splits.rs` (new): the check as a
   pure function of (q, statement, lookup), and the table's readers and writers; `sync.rs`:
   `read_pages`, `Pull`, `SyncReport::splits`. First: a table test of the pure function over 2.5's
   five rules; then `crates/client/tests/splits.rs` (new) with every row of 5.5 and every "found" of
   5.3, sending envelopes with the public encoder; a lying member stops nobody and one `dismiss_split`
   silences it. Property: two honest devices with random copies, restores and resends on one honest
   server never record a split.
6. **Application notice and documentation.** ~300. `crates/app/src/notices.rs` (`Told::LogSplit`, keyed
   by device, told again only when `last` passes a dismissal), `round.rs`; `docs/security.md`; the wire
   documentation in `lib.rs`.

> **Safe to stop here.** Release K1. Nothing yet writes the new format, and every later part is
> independent of the others.

**Part 2: idle cost**

7. **C8.** ~120. `request.rs`, `api/mod.rs`, `docs/self-hosting.md` (including U11). `TestServer`
   gains a switch that accepts repeated reads; run the client suite's idle tests with it on. First: a
   repeated `POST` and a repeated notifications upgrade are refused with it on, and a removed
   device's repeated `GET` is refused.
8. **C4, protocol and test servers.** ~350. `ReadBatches::have`, `parse_query`, page flag bit 1,
   `Capabilities::read_have`; both test servers. First: pinned query, page and capabilities JSON; the
   unmatched page equals the `after=N-1` page byte for byte.
9. **C4, client.** ~250. `read_pages`, `read_page`, `check_page`. First: an idle sync downloads no
   envelope; every test in `rollback.rs` passes with the capability on and off; a page with
   `matched` that was not asked for is refused.

> **Safe to stop here.**

**Part 3: writers (release K2; after the release that carries K1 has reached devices, and preferably
after the review in 5.7)**

10. **Seal format 2.** ~600. `Sealing::claim`, `fitting`, `shrink`, `envelope_len`: use `BatchWriter`,
    the statement, the 65,535 cap and the format-1 fallback. First: the largest row the kernel releases
    is always sendable, in one format or the other, at limits around the edge; set writes stay whole;
    sealed sizes are bucket sizes; a format-1 envelope recorded before the upgrade is resent
    unchanged; `files.rs::envelope_claims` reads a recorded format-2 envelope.
11. **The switch.** ~300. `writes` takes effect; `upgrade_batches`; the same on `Library` in the app
    crate. First: every transition in 3.3; two K2 devices where one switches; a K1 device reads
    throughout; a restored database.

> **Safe to stop here.**

**Part 4: S10**

12. **Protocol and test servers.** ~350. `request.rs`: the new message; the header; the capability; the
    mark. First: pinned message bytes and signature; a request for origin A fails at B; an old-style
    signature is refused after the first new one and accepted before it; an origin that matches only
    the `Host` header is refused.
13. **Client and HTTP.** ~200. `Transport::origin`, `HttpTransport`, `Rpc::exchange`. First: a transport
    without an origin signs as before; a default port and upper case serialise as in 2.10.

Total about 5,000 lines: 2,900 for part 1, 720 for part 2, 900 for part 3, 550 for part 4.

---

## 7. Sketches

### 7.1 Key rotation (S1)

**Now.** One library secret, from which HKDF derives the key of each epoch, the recovery keys and the
file naming keys. A removed device keeps the secret and can read anything it can still obtain.

**Shape.** Epoch e+1 has a fresh random secret. The rotating device wraps it to the X25519 wrap key of
every remaining device whose `MemberProof` it accepts, and publishes the wraps in one signed
*rotation record* in the log, sealed under epoch e where that hides something and naming (position,
fingerprint) like a statement. Readers that meet an epoch they lack already stop
(`Unknown::Epoch`), so an old build waits rather than losing data.

In the log rather than the device list, because the log is ordered and now checked for forks: a
server that shows two rotations to two devices is found as a split.

**Hard problems.**

- *Concurrent rotations.* Two devices rotate to e+1 at once. The first in the log must win, and the
  loser must seal its pending changes again. Until then one epoch has two secrets.
- *Key commitment.* That is the case in 5.7(1). The envelope must commit to its key, for instance with a
  hash of the epoch secret under its own label in the AAD, or with a committing AEAD. This needs a
  new **envelope** format and specialist review.
- *Who may rotate.* Any member can now remove a device. Any member rotating means a removed device can
  race its own removal with a rotation that excludes the others.
- *Withholding.* The server can hide the record from one device, which goes on sealing under e, where
  the removed device can read. Statements expose this only after the fact.
- *Recovery.* The recovery code must reach new secrets. Either it holds a private key that every rotation
  wraps to, which changes the code users have written down, or old codes stop working.
- *Files.* Names and keys derive from the secret. Old files must stay readable, so members keep every
  old secret, and rotation protects only what is written later. Say so to users.
- *Member proofs* are made under the old secret, which a removed device knows. Its proof for an invented
  device would verify. Proofs need the epoch and must be renewed at rotation.
- *Replacing a wrap key* needs a counter; `SignedWrapKey` has none and its documentation says so.

**Room left by format 2.** The epoch stays in the envelope and its AAD. Flags 1 to 7 and later format
numbers stop old readers. The statement gives a rotation something to anchor to. Nothing in format 2
assumes one secret per library.

### 7.2 Snapshot, compaction and erasure (C3/S4)

**Now.** The log only grows. A deleted note's text stays in it, sealed, for the library's life. Joining
means reading everything.

**Shape.** A member writes a *snapshot*: the merged state at position P, as sealed batches of the winning
change for each field, with a header of (P, F_P, a hash of the parts, the author, a signature). Once it
is accepted, the server may delete envelopes up to P. Positions go on from P+1 and never restart. A
joining device loads the snapshot, sets its cursor to P and its chain to F_P, and reads on.

Erasure of one value is: write a tombstone, take a snapshot, let the server delete the log below it.
Erasure of a library is a signed delete route, answered from then on with the existing
`library_deleted`; ids are never reused. A server that kept a copy cannot be detected, so for a
hosted service this is a promise, not a proof. Destroying an epoch's secret on every device is
stronger but needs 7.1, and does not bind a removed device.

**Hard problems.**

- *Trust.* A snapshot replaces signed evidence with one member's word. A faulty or hostile author can
  drop or alter others' edits. Options: a second device recomputes and co-signs before deletion; or
  the log is kept for a period during which others object. A one-device library has no second.
- *Per-field authorship* is lost, unless each change keeps its clock (it must, for merging) and its
  author's signature (it cannot, since signatures cover envelopes).
- *Devices behind P.* They hold unsent edits with old clocks, which must still merge, so tombstones have
  to outlive any device that may return. That needs a rule for giving up on a device.
- *Probes.* A device whose cursor is below P asks for a position that is gone. Today that is
  `LogFault::Behind`. The server needs a distinct answer, "compacted to P", which a client must verify
  from the signed snapshot, or it becomes an excuse for a rollback.
- *Files.* Claims and retirements are counted by log position, and `settled` positions gate deletion.
- *Several schemas.* The author may be older than some data and must carry fields it does not know.
- *Cost.* A snapshot rewrites the library. Take one when the log is several times the state's size.

**Room left by format 2.** The fingerprint chain can start at any (P, F_P), and the window tolerates a gap
below P. Statements naming a position below the window are unchecked, not wrong. Grouped encoding is
about what a snapshot part needs; it can be a format-2 batch under a new flag. The 65,535 cap means a
snapshot has many parts. Clocks and nodes are kept exactly.

---

## 8. Open questions for the owner

1. **Are builds of bookmole older than `6f73966` in anyone's hands?** Its current pin, `bd41f69`,
   contains that change (3.4), so only an installed build from an earlier pin could skip a format-2
   envelope. The same question holds for each other application before it takes K2.
2. **Who switches an existing library?** The kernel cannot know that every device is updated. The choices
   are a question to the user in bookmole, a fixed date after the K1 release, or never, leaving
   existing libraries unpadded. I suggest asking the user.
3. **Will an outside cryptographer review 5.7 before K2 writes format 2 by default?** I recommend it.
4. **What will the hosted service promise about deletion, and by when?** A promise to erase single items
   makes 7.2 the next design. A promise to erase whole libraries needs only the delete route, which
   could be built now.
5. **Is S10 worth doing before someone moves a library between servers under one id?** If the hosted
   service will never import another server's log, part 4 can wait.
