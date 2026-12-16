# Choosing a sync layer

Run each example from the workspace root. The first two use an in-memory
`TestServer`. The third keeps both databases in memory. Start with `Library` unless
you need to own a lower layer.

## Managed Library

In [sightings](sightings.md), a phone loses the reply to a write. A laptop
corrects the count while the phone is closed. The phone reopens with its
original identity and retries sync. Both devices end up showing eight cranes.

```sh
cargo run --locked -p fongo-sync-app --example sightings
```

- Supply a registry and migrations. [`Library::open`](../crates/app/src/library.rs)
  runs migrations alone until sync is enabled. Registration enables capture.
  On a synced database, open suspends capture around migrations and resumes
  with the registry. Check `Opened::problem` and any pre-migration collection
  issue in `collect_before`. When `more` is set, call `Library::settle` or
  let the next sync continue the work.
- Supply a protected `CredentialStore`. The library saves credentials before
  asking the server to create or join. If the reply is lost while sync is
  still off, repeat the operation with the same store and server. For a join,
  use the same recovery code.
- Call `sync_stored` for paced rounds or use [`Scheduler`](../crates/app/src/schedule.rs)
  to decide when to run them. Check `Library::notices` even after failure.
  Show conflicts, held rows and database copy warnings before marking them
  seen. The library keeps a limited number per kind.
- Without async code of your own, run each call through
  [`Blocking`](../crates/app/src/blocking.rs), which owns a runtime:
  `blocking.run(library.sync_stored(..))`. `Blocking::stop` from another
  thread stops every call running on it. Inside an async runtime it refuses
  instead.

## Custom client

In [jobs](../crates/testkit/examples/jobs.rs), a tablet schedules one retry
after a lost reply. The desk already has the job when the tablet reopens.
A transport wrapper counts attempts without recording request contents.

```sh
cargo run --locked -p fongo-sync-testkit --example jobs
```

- The test helpers keep credentials in memory. In an application, securely
  save each device's credentials before [registration](../crates/client/src/library.rs).
  Reload them on restart and reuse them for uncertain registration retries.
- Manage the database and capture as described [below](#direct-replica).
  [`client::sync`](../crates/client/src/sync.rs) runs one round. The client
  records the encrypted envelope before sending, handles acknowledgement
  and commits incoming changes with the log cursor.
- Check the library ID and server before the first sync. That sync, a file
  transfer or `note_files` ties the database to its library. Credentials for
  another library then fail with `LibraryMismatch` before any request. To
  change libraries on purpose, use
  [`move_to_library`](../crates/client/src/moving.rs).
- Schedule another round for `more` or `sending_elsewhere`. Back off on
  temporary failures. Surface persistent refusals, unknown signers and
  protocol version stops. Review `SyncReport::applied` for conflicts, waiting
  or unsendable rows and database copies. Earlier pages can
  commit even if the round later fails. For notices that must survive
  interruption, use the managed path or persist them in the transaction
  through the client’s `Apply` interface.

## Direct Replica

In [handoff](../crates/sqlite/examples/handoff.rs), two coordinates move
together. Replaying a move after a lost receipt accepts zero new changes.
The late receipt leaves the next move pending. All receipts are simulated.

```sh
cargo run --locked -p fongo-sync-sqlite --example handoff
```

**Opening SQLite with either lower layer.** Create the schema and install
the registry with [`Replica::install`](../crates/sqlite/src/replica.rs).
Collect pending edits before migrating. Suspend capture around migrations
and check for interrupted suspension on open. Resume with `Resume::Baseline`
for rewrites every device makes or `Resume::Send` for edits to propagate.

**Building your own exchange.** Schedule collection, delivery and retries.
Review `collect_reported` and `apply` reports and preserve warnings. Keep
plaintext changes local. For real traffic, use the client or provide
credential management, authentication, encryption, signatures and log
checks yourself. Persist pending sends before transmission and commit
incoming changes and the receive cursor together.

1. Keep sets intact. Use `Outbox::whole` to choose a complete prefix or
   `finishing` to extend the read. Reread a changed limit in the same
   snapshot for that batch's own `through` and `files`.
2. Call `acknowledge` with that exact `through` only once every change in
   the batch is durably stored at the destination. Discard outstanding
   receipts after a restore, database replacement or uninstall.
3. Keep conflict bases until you have read the shared log past the
   corresponding appends. Only then call `release_bases`. The example
   has no shared log and keeps the bases.

## Before connecting devices

- **Access.** These examples assume trusted devices. Protect the database
  and identity together, back up the recovery code securely and give each
  device its own credentials. `IdentityFile::new` stores secrets on disk.
  The application controls user access. [Removing a device](../crates/client/src/devices.rs)
  leaves it with any library secret it already holds. Require the recovery
  code or an operating system unlock before rejoining.
- **Signed requests.** With either client path, supply a clock in Unix
  seconds and an HTTPS transport such as [`HttpTransport`](../crates/http/src/lib.rs).
  A custom [`Transport`](../crates/client/src/transport.rs) must preserve
  the method, exact path and query, headers and body. Return every HTTP
  status as a response. Report `unsent` only if no request byte was written.
  Keep targets, headers, bodies and secrets out of logs and errors.
- **Recovery.** After a lost reply, retry sync with the same database and
  identity. Repeating the insert creates another row. An empty outbox can
  coexist with uncollected edits or held rows. Verify server retention,
  power loss behaviour and backup restoration in your deployment. See
  [retry and log recovery](recovery.md) and [row identity merges](identity.md).
