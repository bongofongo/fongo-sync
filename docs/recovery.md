# One write through a retry and recovery

Suppose a device changes one title, sends it, loses the answer and restarts. A second
edit may already be waiting. The first edit must survive the restart, receiving it
twice must leave the same title, and a late answer must leave the second edit pending.
Assume capture is installed and active, the title is sendable and both devices know
the field. This example follows one ordinary register with no conflicting edit.

## Who does what

- [`Library::sync`](../crates/app/src/round.rs) runs paced rounds, coordinates callers
  and retries a busy database. The application supplies credentials, transport and a
  clock, handles notices and decides when to sync again.
- [`sync` and `sync_with`](../crates/client/src/sync.rs) run a round. A custom scheduler
  follows `SyncReport::more` and arranges retries. An `Apply` hook keeps related database
  writes inside the supplied transaction. A hook that calls another service needs its
  own way to tolerate replay.
- [`Replica`](../crates/sqlite/src/replica.rs) handles local storage. If you replace the
  client, you own the encrypted, authenticated exchange, durable delivery records, cursor,
  retries and log checks below. Changing only the HTTP implementation needs just a
  `Transport`.

## Where a retry starts

1. **Commit the edit.** The [capture triggers](../crates/sqlite/src/tables.rs) mark
   the row in the application's transaction. Rolling back undoes both. A collect reads
   the row as it stands, so several edits before collection can become one change.
   The [marks tests](../crates/sqlite/tests/marks.rs) distinguish a pending local write
   from a change waiting for delivery.
2. **Collect.** [Collection](../crates/sqlite/src/collect.rs) records the change and
   queues it in the same transaction. An interrupted step can be retried. Earlier
   committed steps stand. The [interruption tests](../crates/sqlite/tests/crash.rs)
   stop at successive statements and compare a retry with an uninterrupted run.
   Check the reports for rows held back or waiting on others. An empty outbox alone
   cannot establish that all edits left the device.
3. **Record the send.** The client's `Sealing::claim` records the sealed envelope,
   its file claims and the outbox position before making the request. The count target
   can grow to finish a set. Byte and claim limits still apply. If you shorten a batch
   with `Outbox::whole`, read the chosen prefix again in the same snapshot to get its
   own `through` and `files`. Acknowledging the larger batch would lose its tail.
   See [cuts across pages](../crates/sqlite/tests/sets_whole.rs) and
   [envelope limits](../crates/client/tests/sets.rs).
4. **Recover a lost answer.** The [client](../crates/client/src/sync.rs) can recognize
   the recorded envelope in the log or retry sending it. Its `acknowledge` records the
   append and removes the delivered prefix in one transaction. Acknowledgement uses
   the original `through` on the same database history. A later collect gets later
   positions even after the outbox empties. Keep conflict bases until the corresponding
   appends have been read past. See [lost answers](../crates/client/tests/client.rs)
   and [concurrent sends](../crates/client/tests/concurrent.rs).
5. **Apply on the other device.** `Pull::commit` commits the applied rows, hook writes
   and cursor together. A failure leaves that transaction to retry. Earlier pages can
   already be committed. [Hook and cancellation tests](../crates/client/tests/apply.rs)
   check these boundaries, including a rejected commit and recovery on the connection.

## What replay proves

In the [Lean model](../lean/FongoSync/Laws.lean), `apply_twice` covers one register.
`state_set`, `groups_set` and `full_view_set` cover repeated or reordered changes with
the same set of inputs under the same rules. `tick_after_any_history` requires room
for another tick and covers observed readings before the last encodable millisecond.
These are proofs about the model. The [Rust reference view](../crates/core/src/model.rs)
and [seeded SQLite comparisons](../crates/sqlite/tests/property.rs) check how the
implementation behaves. The interruption tests assume SQLite's transaction guarantees
and exercise selected failures. They cannot establish power-loss durability on a
particular filesystem or that a server retained an append.

If the log loses an acknowledged envelope, the devices may have different inputs.
The [client stops on a detected log fault](../crates/client/src/fault.rs). After a
decision to restore from this device, `resend_all` requeues what it retained and resets
its cursor atomically. It cannot restore information only another device held. Exchange
the changes a rebuilding device sends back too. For example, it may know a field from
a member that disappeared with its owner and [copy it to a survivor](../crates/core/src/rehome.rs).
See [rollback and resolution tests](../crates/client/tests/rollback.rs).

## Reproduce the two restart and recovery cases

Run from the workspace root. The first test uses two databases and rolls back an
acknowledgement before reopening the sender. The second checks the exact field and
clock a new receiver sends back after a registry upgrade.

```sh
cargo test --locked -p fongo-sync-sqlite --test marks a_retried_acknowledgement
cargo test --locked -p fongo-sync-sqlite --test property a_resend_can_recover
```

## Restore a backup with a pending send

A restart keeps one database and its device key together. A restored copy needs
its own key. Otherwise the server can take a settled position from one copy as
permission to delete a file still needed by the other.

1. Pause background work. Restore a consistent SQLite snapshot, including the
   sync tables, and recover the associated file store separately. Protect both
   as local data. Keep a trusted record of the server and library ID with the
   backup. Resolve any unfinished move before following this procedure.
2. Use `Credentials::for_recovery_code` to make fresh credentials. Check the
   library ID against that record and route the transport to the recorded
   server. Stop on a mismatch. A successful login alone cannot establish
   that a database belongs to this library. The client refuses another
   library with `LibraryMismatch` once the database has synced, begun a file
   transfer, noted file changes or asked which files it may drop under a
   library. A snapshot taken before any of these carries no such record.
3. Store the new credentials durably before calling
   [`join_library_with`](../crates/client/src/library.rs). If the answer
   is lost, retry with those same credentials. Check the registration result
   and handle missing wrap keys or membership proofs. Require user
   authorisation to rejoin after removal. Retire the previous key once no
   database uses it. Removal cannot erase secrets or copies already held.
4. Resume `Library::sync` or client `sync` with the replacement credentials.
   Keep the installed replica and its outbox intact. `Library::join` is for
   databases with sync off. Leaving first discards the delivery history.
   Keep scheduling rounds and file transfers, and inspect held rows, shared
   node warnings and log faults. A fresh device key does not give a cloned
   database a new replica clock history.

An older backup can contain a signed send without a list of the files it
references. The client looks up the original signing key, including removed
devices, verifies the envelope and recovers its claims before settlement.
If the server omits that key, keep the backup and retry with a complete
device list. A damaged envelope also stops recovery. A send found in the
log can be acknowledged directly. An unsent edit can be sealed afresh. A
recorded send signed by the previous key is sealed again under the replacement
key unless the round reads the original in the log. Should the original turn up
there later, both carry the same changes and applying the second changes nothing.
This does not guarantee exactly one append across arbitrary failures or
recover file bytes missing from every copy.

Run the [upgrade](../crates/client/tests/tables.rs),
[signer](../crates/client/tests/client.rs) and
[file claim](../crates/client/tests/files.rs) checks with
`cargo test --locked -p fongo-sync-client --test tables --test client --test files restored_legacy_`.
