# Did the server get the sighting?

Run the [two-device example](../crates/app/examples/sightings.rs) from the workspace root.

```sh
cargo run --locked -p fongo-sync-app --example sightings
```

The phone creates a library. The laptop joins with the recovery code. Each has
its own SQLite database and identity. The phone inserts one sighting of seven
Sandhill cranes. The in-memory `TestServer` accepts the append and drops its
reply. The phone sees a transport error and closes.

While the phone is closed, the laptop syncs and verifies that the entire table
contains exactly one sighting of seven Sandhill cranes. It corrects that row to
eight and syncs again before the phone reopens.

The phone reopens its database with its original identity. It checks that
`Library::replica().undelivered` returns `Some` before retrying `sync_stored`
and `None` afterward. The original write is now acknowledged locally. After
one more laptop sync, each device checks its entire table for exactly one
sighting of eight Sandhill cranes. The correction shows that the phone received
the laptop's edit. SQLite assigns local IDs, so the checks ignore them.

On success the example prints

```text
Phone write acknowledged. Both devices show one sighting of 8 Sandhill cranes.
```

## In an application

- **Outbox.** This example has one phone write and no concurrent edits.
  A successful sync does not always empty the outbox. For example, changes
  can wait for a later sync while the log is still being hashed.
- **Identity.** Keep each device's database and state directory together in
  protected storage. Join new devices with the recovery code. Never clone
  device credentials. Back up the code securely and keep secrets out of logs.
  `IdentityFile::new` stores secrets on disk. Consider `with_keychain` and
  protect the file even when using a keychain.
- **Retries.** A lost reply leaves the outcome uncertain. Back off on transient
  failures and [retry sync](recovery.md). Repeating the insert creates another
  sighting. Surface permanent refusals. If a create or join reply is lost while
  sync is still off, repeat that operation with the same server and store,
  and the same code for a join.
- **Notices.** Check `Library::notices` even after a failed sync. Show conflicts,
  held-back rows and device-copy warnings before marking them seen.
- **Durability.** The example reopens files in one process. Test power loss,
  backups and restore separately. The example exits with a failure
  status if it cannot remove its temporary directory. Cleanup also runs during
  panic unwinding. Abrupt termination or filesystem errors can leave secrets
  on disk.
- **Transport.** The example makes no network requests. Supply a real clock
  and a transport targeting your server, such as `HttpTransport` from
  `fongo-sync-http` over HTTPS.
