# A synced reading list

[`reading_list`](../crates/app/examples/reading_list.rs) is the smallest whole integration of
the managed library. The application has no async code of its own, and it reads and writes its
own tables through rusqlite. The kernel syncs the same SQLite file through sqlx. Two devices
sync through the in-memory `TestServer` from `fongo-sync-testkit`.

```sh
cargo run --locked -p fongo-sync-app --example reading_list
```

`cargo test -p fongo-sync-app` also runs the example as a test, so it is checked with the crate.

## What each device holds

| piece | what it is for |
|---|---|
| `rusqlite::Connection` | the application's reads and writes: plain SQL on its own table, `books`, with no kernel call |
| `Library` | opens the file as a synced library, runs the application's migrations, and syncs |
| `Blocking` | runs the library's async calls on the calling thread, on a runtime of its own |
| `IdentityFile` | the device's credentials, in the state directory |
| `Scheduler` | counts every sync, so `Health` can say whether the library is up to date or failing |

One `Device` stands for one process. Dropping it and opening it again from the same directory
is a restart.

## What happens

1. Each device opens its files. `Library::open` runs the application's migration, which creates
   `books`, and installs the kernel's tables beside it.
2. The phone creates a library, and the laptop joins it with the recovery code.
3. While both are offline, the phone adds *Middlemarch* and the laptop adds *Romola*. After
   phone, laptop, phone sync, both devices list both books.
4. While both are apart, each device writes a different `note` on *Middlemarch*. The laptop
   writes later. After the next three syncs, both devices show the laptop's note.
   The laptop's change reached the log second, so the laptop gets a `Told::Conflict` notice.
   It reports that its own change was kept. The example shows the laptop's notices and marks
   them seen.
5. The phone adds *Silas Marner*. The server accepts the send but its reply is lost. The sync
   fails, and `Health` reports `Status::Failing` with one failure and a back-off. The next sync
   succeeds and the health line reads "Up to date" again. The laptop then lists the book once.
6. The phone restarts from its files. The books, the identity and the last sync's end are all
   still there. A note written after the restart reaches the laptop.

## The rules the example relies on

- **Migrations go through `Library::open`.** The SQL is the application's, but it runs on the
  library's connection, inside its transaction. Then what the SQL writes to synced tables is not
  sent as edits. Never migrate a synced table through the application's own connection.
- **Local ids stay local.** `Collection::minted` gives each row an identity of the kernel's own.
  The same book can have different integer ids on two devices. Look rows up by content, as the
  example does by title. Do not send a local id to another device.
- **Concurrent edits.** A field merges by clock: the later write wins. At an exact tie, the
  greater value wins. The kernel dates a write when SQLite makes it, not when it is synced.
  A field declared with `field_reporting_conflicts` merges the same way. When two devices edit
  it at once, the device whose change reaches the log later gets a notice. The other device
  takes the winning value without one.
- **The application's connection needs a busy timeout.** A sync takes SQLite's write lock in
  short turns. The example sets ten seconds. Make the timeout longer than the application's
  longest migration.
- **Every sync goes through the scheduler.** That includes syncs the reader asks for:
  `Library::sync_now` runs one with the stored credentials, even during a back-off. Automatic
  syncs use `Scheduler::sync_if_due`, and any other sync `Scheduler::begin`, then `Run::end`.
  Then `Health` and the back-off count every sync. `Library::sync_now` returns `None`, and
  starts nothing, while another sync through the scheduler runs.
- **A process starts with `Health` unknown.** Until a sync begins or the schedule is asked for,
  `Health` reports `Status::Unknown`, even where the state directory holds the last sync's end.
  The example asks for the schedule when a device opens.
- **Notices outlive failures.** They are kept in the database by the sync that found them, so
  read `Library::notices` after a failed sync too.

## What the example leaves out

- **No real server or clock.** A real application passes `HttpTransport` from
  `fongo-sync-http`, and `now` reads the system clock in seconds.
- **No automatic syncs.** A real application calls `Scheduler::sync_if_due` from a timer and
  after local writes, then calls `Scheduler::notified` when the server says something changed.
- **Credentials are kept in a file.** The notices say so with `Told::SecretsInFile`, which the
  example shows. `IdentityFile::with_keychain`, or the `system-keychain` feature, keeps the
  secrets in the system's keychain.
- **Only one table, with no references or files.** See the README for references, identities,
  sets and files, and [recovery.md](recovery.md) for the failures a sync can meet.
