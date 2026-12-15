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
