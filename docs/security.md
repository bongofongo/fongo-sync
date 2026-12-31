# Security

What fongo-sync protects a library against, what a device notices, and what it leaves open in
protocol version 1, by who the adversary is. Each point names the code or documentation it rests on,
so that it can be checked again.

This repository holds the protocol, the devices' side and a server for tests ([testkit][testkit]).
It holds no production server. Where a point depends on the server, it says what the protocol asks
of one; what a particular operator logs, backs up or keeps is not established here.

## What everything rests on

A library has one 32-byte secret, made at random on the device that creates it. The keys that seal
batches and files, the key that names files, the recovery key and the key of the membership proofs
are all derived from it ([keys.rs][keys], `LibraryKeys`). It does not rotate: a later key epoch
derives from the same secret and excludes nobody who held it ([protocol][protocol], "Limits of
version 1").

The recovery code is the library's id and secret written out. Whoever holds the code holds the
library ([recovery.rs][recovery], `LibraryKeys::recovery_code`).

Each device also has a signing key of its own, with which it signs its requests and the batches it
sends ([envelope.rs][envelope], [request.rs][request]). A sealed and signed batch is called an
envelope, and the server's ordered list of a library's envelopes is its log.

## The server operator

**Prevented**

- Reading the data. Collection names, field names, values and the times of edits are inside batches
  sealed with XChaCha20-Poly1305 under a key the server does not have ([envelope.rs][envelope],
  `seal`; [batch.rs][batch], `encode_batch`). File bytes are sealed in the same way
  ([file.rs][file], `FileSealer`).
- Forging or altering a change. A device checks each envelope's signature and decrypts it, and
  applies nothing from one that fails either ([sync.rs][sync], `Keys::open`). A server that lists a
  signing key of its own still lacks the secret needed to seal a batch.
- Learning a file's content hash, or confirming from the name a file is stored under a guess that
  the library holds a known file. That name is an HMAC of the content hash under a key derived from
  the library secret, and one file has different names in different libraries ([file.rs][file],
  `BlobId`, `FileNameKey::blob_id`).
- Undoing newer edits by sending an old envelope again. Applying a change twice changes nothing
  ([sync.rs][sync], `sync`).
- Being handed the secret by adding a device to the list. Nothing in this version seals the secret
  to a listed device ([keys.rs][keys], `WrapKey`).

**Detected**

- An envelope that is damaged or forged is skipped, once a second read of it gave the same bytes, or
  three syncs each read it three times and never the same; the first two of those fail with
  `Error::MalformedResponse`, once they have sent what the device wrote. The device records it as it
  moves past it, and the next sync that succeeds lists it in `SyncReport::refused`, however many
  failed before it, with the device it names, which a failed signature leaves unverified
  ([sync.rs][sync], `Refused`). An application built on the app crate has it as a notice, kept in
  the same transaction
  ([notices.rs][notices], `Told::Refused`). One whose signer the server does not list stops the pull
  and is reported in `SyncReport::blocked` ([sync.rs][sync]). The devices the server listed are kept
  in the database as their public keys. An old list there lets in nothing a new one would not: a
  device's id is the hash of its key, a signer the list lacks still waits until the server lists it,
  and no device ever went by the list's mark that one is removed, since the server alone keeps a
  removed device out ([sync.rs][sync], `Keys`).
- Changes in an envelope that was damaged before a device read it do not reach that device unless
  they are sent again, and the device has no way to ask for that. They are sent again when the same
  fields are edited on a device that has them, when such a device resolves a fault of the log it
  found itself ([fault.rs][fault], `resend_all`, which runs only then), or when the devices move to a
  new library ([moving.rs][client-moving], `move_to_library`).
- A page of the log whose numbers skip, repeat or step back is refused as malformed
  ([sync.rs][sync], "What the server is relied on for").
- These faults of the log stop every later sync on the device until the application resolves them
  ([fault.rs][fault], `LogFault`):
  - the log ends before the last position the device read, or holds other bytes there, where the
    server sends them (see "Accepted" for a server that compares them itself);
  - an envelope the device sent is missing from the position the server gave it, or has been
    replaced there;
  - the server answers a send with a position the device had already read or sent at, and the
    envelope there is another one;
  - two syncs of one database read different logs up to the same position.
- A file whose bytes are not those its reference names is not accepted: each chunk is authenticated,
  and the whole is checked against its hash before the store takes it ([client][client], "Files";
  [file.rs][file], `FileOpener`).

A split, where the server keeps separate logs for different devices, is found only by comparing the
devices' fingerprints at one position over some other channel. They differ on one log too, from an
envelope on that one of the devices refused because it never came twice alike: a marker stands for
its bytes there. The library supplies the fingerprint; it does not compare them, and no call acts on
a difference ([fault.rs][fault], `fingerprint`).

**Accepted (not protected in protocol version 1)**

- Withholding and delay. A server that holds back the newest envelopes looks like one with nothing
  new. It can also refuse requests, delete the library or its files, or put an envelope of an
  unknown later format in the log, which stops devices there and is reported in `SyncReport::newer`
  as needing an update ([sync.rs][sync], `Newer`).
- These changes to the log go unnoticed ([fault.rs][fault], `LogFault`, "What this cannot detect"):
  - a rollback to a point at or after the last envelope the device read or sent;
  - an envelope rewritten behind the device's position, which it does not read again;
  - a log cut short before the device's position, or rewritten there, by a server that hides it. Any
    server that kept the bytes the device read there can send them again. One that states
    `read_have` need not have kept them: the device sends it the SHA-256 of that envelope and takes
    its word that the one stored is the same ([api][api], "Conditional reads"). There is no
    occasional read of the whole envelope, since a dishonest server can answer that one with the old
    bytes. The hash tells a server nothing about the data: it is of a sealed envelope that a server
    of the library was sent;
  - damage to the stored bytes of the envelope at the device's position, where an honest server
    states `read_have` and compares with a hash it kept from when it stored them. Without
    `read_have` the device is sent the damaged bytes and finds it;
  - a split that no envelope crosses, unless fingerprints are compared;
  - for the few syncs after tables of client layout 2 are upgraded, a log rewritten at or before the
    device's position without being shortened ([client][client]).
- A loss is noticed only by a device that had read or sent what was lost ([client][client], "A log
  that is not the one read before").
- Sizes, counts and timing. Batches are not padded, so the server sees the exact size of each, how
  many there are, when each arrives, and the library id, device id and key epoch it carries
  ([envelope.rs][envelope], `Envelope`, `sealed_len`).
- The list of devices: their public keys, when each was last heard from, and which are removed
  ([api][api], `DeviceRecord`).
- For files: the stored name, the padded size and the number of chunks; which device sends or reads
  one and when; which envelopes refer to it; and that two uploads in one library are the same file.
  Padding adds less than an eighth of a file's size, and nothing to some, every file of 8 bytes or
  fewer among them, so the padded size still narrows down what a file could be ([file.rs][file],
  `padme`; [blobs.rs][blobs], `ClaimingAppend`).
- Where a library is linked to a hosted site, the site is sent the library id and the device's label
  ([hosted.rs][hosted], `Library::start_link`, `SiteApi`).
- Deletion. The protocol has no route by which a customer deletes a library or an envelope, and
  leaving a library tells no server ([route.rs][route], `Route`; [membership.rs][membership],
  `Library::leave`). A server may delete its copy of its own accord ([api][api], "Deleted
  libraries"). Files are the exception: a server may delete one that devices have retired
  ([api][api], "Deleting files").

## A network observer

**Prevented**

- Reading the data, even without TLS, since what crosses the network is sealed as it is for the
  server.
- With `HttpTransport`, sending requests in the clear over the internet. It uses TLS with the web
  PKI's root certificates and refuses plain `http://` except to `localhost` or to a loopback,
  private or link-local IP address. It follows no redirects ([http][http]; [origin.rs][origin],
  `Origin::require_secure`).
- Altering a request. The signature covers the device, method, path, body, time and a nonce
  ([request.rs][request], `sign_request`). Refusing a replayed request is the server's part: it must
  refuse a nonce it has already seen from the device.

**Detected**

- Someone who can alter the server's answers, as on plain `http://`, is detected as far as a hostile
  server is, and no further. The protocol does not sign answers.

**Accepted (not protected in protocol version 1)**

- Over TLS, the server's address and the size and timing of the traffic. The transport adds no
  padding.
- Over plain `http://` on a private network, everything the server sees, as listed above, and any
  entitlement token a request carries, which nothing ties to its sender ([api][api],
  `CreateLibrary::entitlement`).
- An application that supplies its own `Transport` is responsible for its TLS
  ([transport.rs][transport]).

## A member device of the library

Every device that holds the library secret is trusted to read everything and to write any change.
There are no roles, and no read-only members.

**Prevented**

- Sending an envelope in another device's name without that device's signing key
  ([envelope.rs][envelope], `Envelope`, `open`). This covers the envelope only: the clock and node
  inside a change are whatever its author wrote ([batch.rs][batch], `encode_batch`).

**Detected**

- Of the changes a sync receives stamped more than a second ahead of this device's clock,
  `SyncReport::ahead` reports the one furthest ahead, with the device that sent it. It is applied
  all the same ([sync.rs][sync]).
- A file uploaded with other content than its reference names is refused as `FileRefusal::Damaged`.
  This version has no way to replace it on the server ([client][client], "Files").

**Accepted (not protected in protocol version 1)**

- Any member can alter or delete anything in the library, and can make a deletion permanent by
  stamping it with the largest clock there is. It can also merge unrelated records for good, set
  some fields to values no later write can change, and grow every device's database without limit.
  The full list is in [model.rs][model], "What a member device can do".
- Any member can add devices and remove others ([api][api], `AddDevice`; [devices.rs][devices],
  `remove_device`).
- A membership proof shows that whoever registered a device held the secret then. It is no
  protection against a holder of the secret, who can make one for any key ([protocol][protocol],
  "Membership proofs").

## A removed or lost device

**Prevented**

- Once a device is removed, a server that keeps to the protocol refuses all its requests, reads
  included, and closes its notification channel ([devices.rs][devices], `remove_device`). The server
  alone enforces this, and it may not offer removal (`Capabilities::device_removal`).
- That stops someone who can neither use the application on the device nor extract its stored
  secrets.

**Detected**

- A device that comes back, or a new one it adds, appears in `list_devices`. Nothing reports it
  unasked, and it can carry a valid membership proof ([devices.rs][devices], `DeviceInfo`).

**Accepted (not protected in protocol version 1)**

- Someone who extracted the library secret keeps it. They can derive the recovery key and add a
  device again, read anything sealed under the secret that they obtain, past or future, and sign
  envelopes that the others still apply wherever the server places them ([devices.rs][devices],
  `remove_device`).
- Whatever the device already held stays on it. Nothing here erases a device remotely.

### What to do about a lost or stolen device

Removing the device is the first step. If its secrets may have been extracted, the remedy is to move
the remaining devices to a new library, which has a new secret. The calls are in
[moving.rs][moving]; they were written for moving a library, and leave the old secret behind when
used so.

1. From a device you still have, find the lost one with `Library::list_devices` and remove it with
   `Library::remove_device`.
2. Sync the remaining devices, and download any files kept only on the server that you want. Only
   what a device that moves holds reaches the new library ([client moving.rs][client-moving]). The
   calls below refuse with `MembershipError::WouldLose`, changing nothing, while the old library has
   something the device did not sync or download ([losses.rs][client-losses]).
3. On one device, call `Library::remake` with `Remake::force` set. Without it the call fails with
   `MembershipError::StillServed`, because the server still serves the old library. `force` does not
   give up what only the old library has: `Library::remake_and_discard` does. A server that
   creates a library only with a token needs one in `Remake::entitlement`. A library linked to a
   hosted site can use `Library::start_remake_link` with `force`, then `Library::poll_link`
   ([hosted.rs][hosted]).
4. Give the new library's recovery code to your other devices and call `Library::follow` on each. Do
   not send the code through the old library, which the lost device may still read.
5. Sync each device. Rows keep their identities, so the devices keep one copy of each.

Once a device has moved it refuses to sync the old library, so what the lost device writes there no
longer reaches it. A device that has not followed yet still syncs the old library, and stays exposed
until it moves.

The move does not undo any of the following:

- Whoever has the old secret keeps what they already obtained, and can read whatever they still
  obtain of the old library.
- The old library stays on its server, since no route deletes it. Ask the operator.
- Changes the lost device made that a moving device had already applied move with it, harmful ones
  included.

## Someone with the device's disk, or a backup of it

**Prevented**

- On Unix, other ordinary users of the computer reading the identity file, which only its owner can
  read (0600) ([identity.rs][identity], `write_file`).
- Taking the library secret from a copy of the state directory, where the secrets are in the
  system's keychain. The identity file then holds the server's name, the library and device ids, the
  hosted site's address and the state of the registration, and no secret ([identity.rs][identity],
  `IdentityFile::encode`). How well the keychain guards the secrets is up to the system.
- Finding the secrets in the database. The client never writes them there and never logs them
  ([client][client]).
- Reading the user's values in an application's log of what a sync reported. `Debug` of the reports,
  their conflicts, held rows and file changes, of the notices and of the client's errors shows a
  field's value by its type and length and a row's key by its length ([shown.rs][shown]).

**Detected**

- Where the secrets are in the file, with a keychain given or without,
  `IdentityFile::secrets_in_file` says so ([identity.rs][identity]), and a create, join or move that
  stores them there leaves a `Told::SecretsInFile` notice ([membership.rs][membership],
  [moving.rs][moving]).
- A copied or restored database that syncs as the same device is reported in `applied.shared` when a
  sync meets evidence of it. Not every copy leaves any ([replica.rs][replica], `SharedNode`).

**Accepted (not protected in protocol version 1)**

- The database is not encrypted by these crates, and neither are the files in `DirectoryStore`
  ([directory.rs][directory]). Whoever reads the disk reads the library as that device holds it.
- What an application logs besides. `Debug` of a value or a change shows it whole, and so does that
  of a replica's outbox and `Inspection`; a refused `declare_same` names the key it was given, and
  the text of an error of the application's own, or of its file store, is shown as it came.
- Deleted data. Deleting a row leaves the last value of each of its fields in the kernel's tables
  ([store.rs][store], `fongo_shadow`), and the envelopes that carried its values stay, encrypted, in
  the server's log, which is append-only ([fault.rs][fault], `LogFault`). `Library::purge` clears
  only fields that name files. Values on both sides of a conflict can also be kept, until they are
  reported or as notices ([state.rs][state], `CONFLICTS`; [notices.rs][notices]).
- The system keychain is implemented for macOS (the login keychain) and Linux (the Secret Service),
  behind the feature `system-keychain`, which is off by default. On every other platform, Windows,
  iOS and Android among them, `SystemKeychain` answers that there is none ([keychain.rs][keychain],
  `open_store`). An application can supply a `Keychain` or `CredentialStore` of its own.
- Where no keychain takes them, `IdentityFile` keeps the secrets in the file, unencrypted, behind
  its permissions alone. Outside Unix the file takes the directory's permissions
  ([identity.rs][identity]). Whoever copies such a file, from the disk or from a backup, holds the
  library secret.

[api]: ../crates/protocol/src/api/mod.rs
[batch]: ../crates/protocol/src/batch.rs
[blobs]: ../crates/protocol/src/api/blobs.rs
[client]: ../crates/client/src/lib.rs
[client-losses]: ../crates/client/src/losses.rs
[client-moving]: ../crates/client/src/moving.rs
[devices]: ../crates/client/src/devices.rs
[directory]: ../crates/app/src/directory.rs
[envelope]: ../crates/protocol/src/envelope.rs
[fault]: ../crates/client/src/fault.rs
[file]: ../crates/protocol/src/file.rs
[hosted]: ../crates/app/src/hosted.rs
[http]: ../crates/http/src/lib.rs
[identity]: ../crates/app/src/identity.rs
[keychain]: ../crates/app/src/keychain.rs
[keys]: ../crates/protocol/src/keys.rs
[membership]: ../crates/app/src/membership.rs
[model]: ../crates/core/src/model.rs
[moving]: ../crates/app/src/moving.rs
[notices]: ../crates/app/src/notices.rs
[origin]: ../crates/http/src/origin.rs
[protocol]: ../crates/protocol/src/lib.rs
[recovery]: ../crates/protocol/src/recovery.rs
[replica]: ../crates/sqlite/src/replica.rs
[shown]: ../crates/sqlite/src/shown.rs
[request]: ../crates/protocol/src/request.rs
[route]: ../crates/protocol/src/api/route.rs
[state]: ../crates/client/src/state.rs
[store]: ../crates/sqlite/src/store.rs
[sync]: ../crates/client/src/sync.rs
[testkit]: ../crates/testkit/src/lib.rs
[transport]: ../crates/client/src/transport.rs
