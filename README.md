# fongo-sync

A sync kernel for local-first applications. Each device keeps its own SQLite database and exchanges
field-level changes with the others; devices that have seen the same changes hold the same data,
but for what this README states otherwise: rows a device holds back and reports, rows that wait
on each other through NOT NULL columns, what an application's own trigger writes while the kernel
applies a change, and stale references left by older builds with foreign keys off. The kernel knows
nothing about any particular application.

For an app, start with:

- [Use it in your app](#use-it-in-your-app), once [two devices](#try-two-devices-locally) sync here.
- [Automatic sync](#automatic-sync): when a sync is due, and what the scheduler leaves to the app.
- [Files](#files), and [what the app does for them](#file-lifecycle).
- [Merge rules](#merge-rules): which edit wins, and what a deletion does.
- [Limits](#limits): what happens to a row too large to send.

[docs/security.md](docs/security.md) says what the design prevents, what a device detects and what
is left unprotected, against the server operator, a network observer, a member device, a lost device
and someone with the device's disk. To report a vulnerability, see [SECURITY.md](SECURITY.md).

## Try two devices locally

From the repository root, run

```sh
cargo run --locked -p fongo-sync-app --example two_devices
```

The [two-device example](crates/app/examples/two_devices.rs) opens two SQLite
databases, creates a library on the desktop and joins it on the phone. After
the first sync, the desktop edits a book’s title offline and the phone edits
its author. The example reopens the phone database, syncs using its saved
identity and checks that both copies contain both edits in one book.

The example then simulates a lost reply after the server accepts a phone
edit. The desktop reads that edit and revises the same field while the
phone is closed. Ten seconds later the phone reopens its database and
recreates the scheduler from the saved identity. A notification prompts
a check with `Library::sync_stored_if_due`. The phone has 20 seconds
left on its original 30-second retry delay and makes no server requests.

The example advances the test clock to the returned `next_at` deadline.
The retry picks up the desktop’s newer value without uploading the
phone’s edit twice. A subsequent check reports `Due::Idle`. In an app,
use the system clock supplied by `Scheduler::new` and arrange a wakeup
at `next_at` (Unix milliseconds). Retry sync itself. Replaying the SQL
statement could create a new edit and overwrite the desktop’s change.

Next, the desktop upgrades to version two and adds a book’s ISBN.
The phone still runs version one. It syncs the book and edits its author
without knowing about the ISBN column. When the phone upgrades offline,
`Library::settle` finishes applying local changes and the example checks
that the ISBN is visible without another download. The next sync sends
no migration edits.

On Unix, version two also demonstrates sharing a book cover. The desktop
uses `Library::import_attachment` to save the cover and its reference.
After row sync the phone can read the reference, but the bytes are still
on the desktop. The example calls `upload` and `download` with the devices'
saved identities, closes the phone database and attachment store, then
reopens both and checks every byte offline. Both devices and the test
server run locally. The example uses disposable directories.

Finally, both devices edit the same title offline. The example declares
`title` with `Collection::field_reporting_conflicts`. The desktop syncs
first. The phone discovers the conflict during its pull, then loses the
reply to its own upload. After reopening offline, the phone reads
`Told::Conflict` from `Library::unseen_notices_page`. The notice’s `remote_won` flag
tells the phone whether the desktop’s title won. The phone uses the conflict’s
sync ID to find the book offline and verify the saved title. The example marks just
that notice seen with `Library::mark_seen_if_unchanged`. Retrying sync
leaves the notice marked seen, sends no duplicate append and gives both
devices the same title.

To open a record from a field or set conflict, collect pending local changes
first. In one SQLite transaction, call `notice.conflict_gid(&mut tx).await?`,
resolve that ID with `library.replica().key_for_gid(&mut tx, collection, gid).await?`,
and read the row. A stale notice or an older field notice without an ID
can return `None`, and a deleted record may have no current row. Show the
summary in those cases. The local key saved in the notice may now belong
to another record. Discard open listings when restoring a backup.

For an unread inbox, call `library.unseen_notices_page(None, 50).await?`.
Reading a page leaves the notices unread. Acknowledging the displayed
entries removes them from the unread list and leaves the cursor valid.
Use `library.notices_page(None, 50).await?` for the full history, including
acknowledged notices. For the next page of either list pass
`page.last().map(Notice::shown)` as the first argument. Stop when a page
contains fewer than 50 notices. Unknown notice types do not use up page
slots. The library uses the ID to order notices sharing a revision.

Each page reads a separate SQLite snapshot. New and repeated notices
move to the front, so refresh from the first page to see them. After a
restore, discard the old position. To acknowledge just the entries on
screen, pass them to `mark_seen_if_unchanged`. Calling `mark_all_seen`
with the newest revision would also acknowledge older pages.

If a dialog can stay open across a database restore, keep the original
`Notice` entries from `Library::notices` and pass the ones displayed to
`Library::mark_seen_if_unchanged`. A restored database can reuse both
the ID and revision in `Notice::shown`, the pair checked by
`Library::mark_seen`. The new method also checks the timestamp and
decoded contents in the same transaction as the acknowledgement.
It skips changed or missing notices and refreshes the unread count.
Both methods process large selections in batches in one transaction.
If any batch fails, none of the selected notices are marked seen.
If even identical notices with the same ID, revision and timestamp need
separate acknowledgement, close the dialogs and reload after a restore.

Each version pairs its SQLite schema with the matching registry.
The example checks `PRAGMA user_version` in `Migrations::pending`
so an older build refuses to open an upgraded database. Another process
can also upgrade a database after the app opens it. A change to a local
table can leave the sync registry unchanged, so the example repeats the
version check in `Hooks::check_schema` under SQLite’s write lock. If the version
is too new, sync preparation, rescan, purge, attachment saves and offline collection fail with
`Problem::Hook` and leave pending edits for the newer app.

The same check runs inside the client transactions for `Apply::collect`,
`Apply::apply`, `Apply::refused` and `Apply::caught_up`. If another process upgrades while
the app waits for a download, a failed check returns
`SyncError::Client` with `Error::Application`. The rejected batch and its
cursor update roll back together, so a compatible app can download the
batch again. Earlier committed batches stay committed. The check is
optional and defaults to doing nothing. Implement it as a read-only
check that also allows collection from the old schema before migrations.

When an app update is required, return `Err(NewerSchema { found, known }.into())`
from `Hooks::check_schema`, as the example does for a newer `user_version`.
The scheduler recognizes the boxed `fongo_sync_app::NewerSchema` during
preparation, a pull or completion of a stored move. It records
`Stop::NeedsUpdate` across restarts of the same app version. Pass the
updated app version to `Scheduler::new` so that build can sync. Return other
errors directly for temporary failures so automatic sync can retry.

On a synced database the migration transaction checks the source schema
even when the kernel layout is too old to collect pending edits. A refusal
returns `OpenError::CannotPause` before the migration runs. A second check
before capture resumes can reject the migrated schema, rolling back the
migration with `OpenError::CannotResume`. Both errors carry `Problem::Hook`.

Direct SQL writes bypass sync hooks. The example routes book edits
through `Device::edit`, which takes SQLite’s write lock with
`BEGIN IMMEDIATE`, checks the schema version and executes the edit in
that transaction. A newer schema requires updating the app. If the
database was restored to an older schema, reopen it to run migrations
before editing. This works even when sync is off.

To test both edit orders and an upgrade while a sync is unresolved, run

```sh
cargo test --locked -p fongo-sync-app --example two_devices
```

The conflict tests include a phone that collects its edit first and uploads
second. They compare both devices’ titles with the phone’s notice
without assuming that upload order determines the winner.

In the upgrade test the phone loses the reply to an author edit, changes the
title offline and upgrades before retrying. The desktop has already
corrected the author. The test checks that the upgraded phone can read
the ISBN offline and that only the new title reaches the server on retry.
Both devices must end up with the corrected author and the new title.

The user can still make new edits offline before retrying sync. The
[app recovery tests](crates/app/tests/membership.rs) check this over
loopback HTTP. After a lost reply and a restart, renaming the book
keeps its sync identity. Deleting it and inserting a replacement at the
same local ID gives the replacement a new identity. A note that the
other device attached to the original book follows a rename and disappears
with a deletion. It never moves to the replacement. In both cases the
device sends only the new changes when it sees its earlier upload in
the server log.

Each device has its own temporary directory for its database, lock and
file-based identity. The example passes the recovery code in memory and
uses `TestServer` directly. It needs no server setup or network connection
to run once built. The directories are removed when the example returns.

## Use it in your app

The code here is from [a complete example](crates/app/examples/readme.rs), which two devices run
over HTTP with `cargo run --locked -p fongo-sync-app --example readme`. Take the crates by path,
or with `git` and a `rev` you choose. [Requirements](#requirements) says why sqlx is 0.9.

```toml
[dependencies]
fongo-sync-app = { path = "../fongo-sync/crates/app" }
fongo-sync-client = { path = "../fongo-sync/crates/client" }
fongo-sync-http = { path = "../fongo-sync/crates/http" }
sqlx = { version = "0.9.1", default-features = false, features = ["sqlite", "runtime-tokio"] }
tokio = { version = "1", features = ["rt", "macros", "time"] }
```

Declare the synced tables and open the database through the library. `Schema` is the app's own:
its `Migrations` create the tables and record a version, and its `Hooks::check_schema` refuses a
newer one. `dir` is a private directory for this library alone.

```rust
let database = SqliteConnectOptions::new()
    .filename(dir.join("books.db"))
    .create_if_missing(true);
let books = Collection::minted("books", "books", "id")
    .field_reporting_conflicts("title")
    .file("cover");
let mut config = Config::new(database, Registry::new(vec![books])?);
config.state_dir = Some(dir.to_owned());
let opened = Library::open(config, Schema, &Schema).await?;
```

`opened.library` works without a server, and `opened.problem` says why sync cannot go on, if it
cannot. The first device creates a library on `server`, an address such as
`https://sync.example.org`, and shows the user `made.credentials.recovery_code()`, the only way
back in if every device is lost. The next device joins with that `code`. Whoever holds it holds
the library. `now` returns Unix seconds. A server may ask for a token to create a library. It
goes where `None` is, and `Library::prepare_create` gives the library id to get it for.

```rust
let identity = IdentityFile::new(dir);
let http = HttpTransport::new(Origin::parse(server)?)?;
let made = match code {
    None => library.create(&http, server, &identity, None, now).await?,
    Some(code) => library.join(&http, server, &identity, code, now).await?,
};
let library_id = made.credentials.library_id();
let scheduler = Scheduler::new(dir, library_id, env!("CARGO_PKG_VERSION"));
scheduler.anew(library_id).await;
```

On later launches `identity.load()` gives the credentials and the server's address. Make the
scheduler without `anew` then, which forgets a retry delay it saved.

Write with ordinary SQL: triggers record each change in the write's own transaction. The library
does not see the statement, so the app checks the schema itself. `BEGIN IMMEDIATE` takes the write
lock before the check, so that another process cannot migrate the database between the two.

```rust
let mut db = library.connect().await?;
let mut tx = db.begin_with("BEGIN IMMEDIATE").await?;
if library.hooks().pending(&mut tx).await? {
    return Err("reopen the library to migrate it".into());
}
let written = write(&mut tx).await?;
tx.commit().await?;
```

To sync when the user asks, an app without a scheduler calls `Library::sync_stored` alone. With
one, `begin` marks a sync as running and notes which writes came before it. The sync reads the
identity, sends and receives, and passes on a switch to another library that an interrupted move
left. `end_with_collection` records the result, which sets the next automatic sync or retry.

```rust
let mut db = library.connect().await?;
let begun = scheduler.begin(&mut db, library.replica()).await;
let mut run = begun.ok_or("a sync is running")?;
let result = library
    .sync_stored_with_switch(http, identity, now, &mut (), |id| run.switched_to(id))
    .await;
run.end_with_collection(&result, &mut db, library.replica())
    .await;
```

A sync moves rows, not the files they name. `Library::import_attachment` saves a file and the
row that names it. `store` is a `DirectoryStore` on Unix or the app's own `FileStore`
([Files](#files)). After a sync, move the bytes both ways:

```rust
let device = identity.load().await?.ok_or("not in a library")?;
let credentials = &device.credentials;
library
    .upload(http, credentials, store, now, usize::MAX)
    .await?;
let received = library
    .download(http, credentials, store, now, usize::MAX)
    .await?;
```

### Automatic sync

The scheduler decides when a sync is due and starts no task of its own, so the app asks it every
few seconds. Here `move_files` is the code above and answers `received.parked > 0`.

```rust
type Pause = (Status, FileState);

/// What pauses automatic sync, to show the user, or `None` while it goes on. `off` is what the
/// last ask answered, and `shown` what the user was shown last.
fn pause(off: bool, health: &Health, shown: Option<Pause>) -> Option<Pause> {
    // A sync the user asked for runs over a pause, and says how it stands once it ends.
    if health.status == Status::Syncing && shown.is_some() {
        return shown;
    }
    let paused = off || !health.automatic || matches!(health.status, Status::Stopped(_));
    paused.then_some((health.status, health.file))
}
```

```rust
let mut files_at = 0;
let mut shown = None;
loop {
    let checked = library
        .sync_stored_if_due(scheduler, http, identity, now, &mut ())
        .await;
    let off = matches!(checked, Ok(IfDue::Off));
    match checked {
        Ok(IfDue::Ran(_)) => files_at = 0,
        Ok(_) => {}
        Err(error) => eprintln!("sync failed: {error}"),
    }
    let health = scheduler.health().borrow().clone();
    let state = pause(off, &health, shown);
    if state != shown {
        match state {
            Some((status, file)) => eprintln!("automatic sync is paused: {status:?}, {file:?}"),
            None => eprintln!("automatic sync is on again"),
        }
        shown = state;
    }
    if !off && now() >= files_at {
        let moved = move_files(library, joined, store).await;
        if let Err(error) = &moved {
            eprintln!("files failed: {error}");
        }
        files_at = now() + if matches!(moved, Ok(true)) { 15 } else { 600 };
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
}
```

The loop goes on after `IfDue::Off` and after a stop, since either can end: the user turns
automatic sync on again, a renewal is paid, a schedule file that could not be read is replaced. It
shows the user what paused automatic sync, as edits stay on this device until it is put right.
`FileState::Unreadable` there means that the setting may be lost: the app offers a sync, or asks
for the setting and saves it with `Scheduler::set_automatic`. Neither replaces a file that an I/O
error or its permissions keep from being read: the pause lasts until it can be read again. End the
loop when the app closes the library or leaves it.

By default a sync is due at the first ask, then 30 seconds after the last local write
(`SchedulePolicy::settle`) but at most 5 minutes after the first one while writes go on
(`max_wait`), and otherwise 15 minutes after the last sync (`interval`). After a failure the wait
is 30 seconds, doubled with each further one up to 30 minutes, and waited out after a restart too.
A sync that failed after it had an envelope accepted, or applied some of what it read, as over a
link that drops each one, starts that count again; while an envelope waits that was sent in vain,
only one that had an envelope accepted does. `Scheduler::with_policy` takes other times.

So an edit made on another device can take up to 15 minutes from when that device sent it to
show on one that is not writing. The app crate has no push channel. An app that learns of a
change by its own means calls `Scheduler::notified`, and the next ask syncs unless automatic sync
is off, stopped or waiting to retry.

The scheduler syncs rows and never moves files. The app calls `upload` and `download` itself, and
`download` again 15 seconds after a run that reports files `parked`, as
[what the app does for files](#file-lifecycle) says.

## Requirements

Every crate but `fongo-sync-core` and `fongo-sync-protocol` needs Rust 1.94, sqlx 0.9.1 and
`libsqlite3-sys` 0.39.1, which bundles SQLite 3.54.1. Earlier revisions used sqlx 0.8.6 and SQLite
3.46.0, in which a database file opened with a crafted `-wal` file beside it can return stale bytes
of the process's memory (RUSTSEC-2026-0459, CVE-2026-119375). An application moves with them:

- Only one `libsqlite3-sys` can be linked into a program, and the kernel works on the application's
  own sqlx connections, so the application's sqlx must be 0.9 too. One that uses `libsqlite3-sys`
  itself asks for `=0.39.1`.
- An application that patched `libsqlite3-sys` with a vendored build for the advisory removes the
  patch: a patch of 0.30.1 no longer applies, and one of 0.39.1 would replace the release tested
  here.
- sqlx 0.9 takes SQL built at run time only inside `sqlx::AssertSqlSafe`, which says it holds no
  data from outside. Bind such data; a literal needs nothing.
- A database written under SQLite 3.46.0 needs no conversion.
- The database may use any `PRAGMA journal_mode` but `OFF`, in which SQLite cannot undo a write that
  fails: every kernel call that writes then fails with an error naming the mode before it writes
  anything, and what waits is synced once the application sets another. Prefer `WAL` or `DELETE`:
  with `MEMORY` a crash during a commit, the application's or the kernel's, can damage the file.
- An application that links a system's SQLite instead of the bundled one takes the fix from there:
  it is in SQLite 3.54.0 and later.
- In sqlx 0.9.1, a `begin` inside a transaction that fails, or is dropped before it answers, rolls
  back the outer transaction, and the outer `commit` still returns `Ok`. The kernel does not begin
  that way inside an application's transaction. Do not put a timeout around a nested `begin`, in
  a hook of a sync either, and give up on the outer transaction when one fails.

## Workspace crates

| crate | holds |
|---|---|
| `fongo-sync-core` | identities, hybrid logical clocks, change records and merge rules; `model`, the reference model of what replicas converge to; the evaluator and row planner that make every merge decision. No I/O. |
| `fongo-sync-sqlite` | the storage adapter: change capture by trigger, the core's facts kept in SQLite, and every row written as the core plans it. |
| `fongo-sync-protocol` | the wire protocol: batch encoding, keys, encrypted and signed batches, request signatures, recovery codes, the format of stored files and server messages. Builds for `wasm32-unknown-unknown`. |
| `fongo-sync-client` | a device's side: creating and joining a library, and one sync round against a server, over a transport the application implements with its own HTTP client or takes from `fongo-sync-http`. |
| `fongo-sync-app` | what an application around a synced library would otherwise write for itself. So far `Library::open`, which runs the application's migrations with change capture suspended around them, resumes capture an earlier open left suspended and installs the registry, then takes what is left in paced steps, and `Library::sync`, which syncs it round after round, one sync of it at a time across processes, trying again while the database is busy; `Library::create`, `join` and `leave`, which store the device's credentials, through the application's `CredentialStore`, before the server is asked, so that a lost answer is repeated without registering anything twice, a leave refusing while it would lose anything; `Library::prepare_create`, which says what library id a create will use, for a server whose entitlements are each for one library; `Library::list_devices` and `Library::remove_device`, which list the library's devices and remove another, as the identity stored, and `Library::remove_this_device`; `IdentityFile`, such a store in one file of the state directory, written whole and readable only by its owner, with the secrets in the system's keychain where it takes them (the `system-keychain` feature; without it, no D-Bus or Security framework crate is built) and in the file where it does not; `Library::notices`, what syncs told (conflicts, rows held back, copies of a database syncing as one device) and what the application tells, kept in the library's database in the transaction that found each, so that a round that fails later loses none, until there are too many of a kind, with what was shown marked seen; `Library::purge`, which clears the fields naming files of deleted rows in paced steps and notes the files they named as candidates to retire; `Library::import_attachment`, which saves a file's bytes durably before the application's transaction writes the reference to it, with `Library::upload` and `download`, which move files' bytes on database connections of their own beside sync, and `DirectoryStore`, a store for those files in a private local directory (it and `import_attachment` are for Unix only); `Library::start_link` and `poll_link`, which link a library to a subscription the user confirms on a `HostedSite`, whose endpoints a `SiteApi` names, and create a new library with a token the site gives, and `Library::renew_by_link`, which renews it with a fresh one; `Pacer`, the write-lock budget a library's sync shares with the application's own bulk writers, so that together they leave SQLite's write lock free as often as a sync alone does; and `Scheduler`, when a library syncs on its own (at open, once local writes settle, on an interval, after a notification, backing off after failures, stopped by a refusal that stands), with the stream of its sync's health. |
| `fongo-sync-http` | `HttpTransport`, the client's transport over HTTP (reqwest and rustls) for an application without an HTTP client of its own: only a server's root, `https://` but on this computer or a private network, no redirects, no request sent again once any of it was written, every answer bounded, and nothing of a request's target, headers or body in an error or a log line. |
| `fongo-sync-testkit` | for an application's tests: a server in memory that follows the protocol and can be told to fail as a real one does, served directly as a transport or on a loopback port; several replicas of the application's own schema synced through it, with a check that they converge; and seeded schedules of writes, syncs, delivery faults and devices going away mid-sync, played against those replicas or the application's own, with a check that they settle. For someone building a server: `conformance::check`, a suite that holds any server a transport reaches to the written contract. |

An application declares its synced tables in a `Registry`, calls `Replica::install` when it opens
its database, `Replica::collect` to turn local writes into changes, and `Replica::apply` to merge
changes from elsewhere. Its schema is left as it is; the kernel keeps its state in tables prefixed
`fongo_`. `Replica::collect_step` collects in steps, each a transaction of its own that says
whether more is left, so that many local writes are collected without holding SQLite's write lock
for long; `Replica::install_step` installs and takes the first step. The steps end as some
placing of ordinary collects among the same writes would; in every case the tests try, also as
one collect of everything, but where an alias is stamped or a reference names another member of
the group it joins. A step takes about the rows asked for, more where rows depend on later ones:
a new row written again after the rows naming it is collected with all of them. An import that
inserts parents with their children and then writes every parent again is therefore one step,
however many rows it has. Its steps stay small if it writes each parent for the last time before it
goes on to the next one's children, or if what it inserted is collected before the parents are
written again. The rows found
in a collection's tables when it is first installed in steps are recorded by that install and
adopted by the steps after it, in batches, as a whole install at that moment would adopt them;
what the application writes meanwhile is collected after them as its edits. The kernel's tables
are of layout 9: a build of layout 3 or 4 refuses to install over them and one of layout 5 to 8
refuses every call on them, and this one upgrades layouts 3 to 8 in place at its next
install or suspend. That upgrade also indexes every change waiting to be sent, once, inside the
install's write transaction, which takes about two seconds for a million of them on a slow laptop.
The index costs writes from then on: in a simulation of 200,000 changes waiting, collecting them
wrote 14 % more pages, acknowledging them all took 1.8 s where it took 0.4 s, and the file was about
30 % larger while they waited; without it, an apply that deletes a row written here read the whole
outbox, 3.9 s each time. Every call reads the layout first: this build refuses tables of a later
layout in every call, and layouts 3 to 8 in every call but `install`, `install_step`,
`resume`, `suspend`, `uninstall` and `Replica::suspended`; with no kernel tables, a call that
needs them fails with `Error::NotInstalled`, and with some of them missing every call but
`uninstall` fails with `Error::Corrupt`. `Replica::installed_state` says which of these the
tables are, refusing none, and whether capture is suspended and why (a suspend recorded, or
collections whose triggers are gone), for an application that decides before it installs,
upgrades or resumes; `installed` answers only whether they are there at this build's layout.

Within one collect, rows are dated in the order the application wrote them. The capture
triggers number every write to a synced row, in the write's own transaction, and a collect,
whole or in steps, dates the rows it takes in the order of their last writes, whatever the wall
clock read: two writes in one millisecond, or on either side of the clock being set back, keep
their order. So when rows written on one device before one collect turn out to be one record,
because an identity or a natural key makes them one, the later write wins where they disagree.
A row is dated by its last write, with every value it holds: a row written, then another, then
the first again, comes after the other. The promise does not reach further. Writes on different
devices are ordered by their clocks, as every change is. Rows found in a table when its
collection is first installed are adopted as the oldest writes there are, in no order of
writing. Clocks are meant to read between 1 millisecond after the epoch and one short of the
last of the 2^48 a clock holds: a making dated at exactly 0 reads as such an adopted row
(`Made::Adopted`), and a write dated in the last millisecond cannot be followed, so a deletion
made after it elsewhere loses to it. Writes made while capture is suspended are dated after
every write captured before the suspend, in no known order among themselves; a row captured before the suspend keeps its
place, even if it was written again while suspended. That rule is permanent: later versions keep
it. A row that cannot be collected yet, such as
one naming a row that has no entity yet, waits, and is dated when it is collected at last, so it
can come after rows written later.

An application that times its syncs by its writes takes a `Mark` with `Replica::mark`, as a sync
starts: the database's node and the number of the last write counted, which it may store and
compare across restarts. `Replica::unsent_since(conn, &mark)` then gives when the triggers stamped
the first and the last of the writes counted after the mark that no collect has taken.
`Replica::unsent_since_with_mark` also returns the current write mark from
that same SQLite snapshot. To track writes across a clock correction, pass
the sync's starting mark and the previous check's mark to
`Replica::unsent_since_observed`. It returns the current mark and, when
edits are pending, their earliest and latest timestamps and the latest
timestamp among edits counted after the previous check (`latest_new`).
All three dates come from one snapshot. `Replica::examined_mark` gives the last write
through which collection has examined every edit. A row a collect held back, such as one that cannot be sent as written or one waiting on another, is left
out until the application writes it again, whatever the mark, so a row that waits does not keep a
sync due. A mark past the count, as after the database was put back from an older copy, counts
every write since the install, but only until the count reaches the mark again: then the first
answer is a false `None`, and the writes made since the copy are left out after it. A count lost
otherwise goes on past every row still marked and every write a collect looked at.
`Replica::undelivered(conn)` gives the clocks of the first and
the last change in the outbox not yet acknowledged, as after a send that failed. Count those
toward a sync being due only after a sync failed, under its back-off: a sync that succeeds can
leave changes in the outbox while the log is still being hashed, and counting them then would make
every tick due. With the `testing` feature, `Replica::date_writes` stamps the writes counted after
a mark with a time a test chooses, since the triggers stamp the wall clock in SQL.

A registry only grows: a field is never left out of one. A field the application no longer uses,
whose column it drops or renames, is retired with `Registry::retire`: neither captured nor shown,
and what other devices still write to it kept as for any field the registry does not declare.
Declaring a retired field again later takes what its column then holds as the oldest
write, so what the application wrote there while it was retired loses to any write of the field
made elsewhere. The database records every field a registry it was installed under declared
for each collection, and every operation that reads the registry (an install, resume, rescan, suspend,
collect, apply, resend, purge or declaration) refuses one that lacks such a field, with
`Error::NewerRegistry` naming it, before changing anything, unless the registry retires it. On a
database whose capture is suspended, an install answers `Error::Suspended` first and a suspend
changes nothing and succeeds, as for any registry; a resume refuses it. That is a program of an older version
of the application opening a database a newer one used: had it run, it would neither capture nor
show that field, and edits made to it meanwhile would be lost. The newer program opens the
database as it was left. So it is with a registry that lacks a whole collection whose rows name
rows of a collection it has, by a field declared as a reference or through a foreign key with an
`ON DELETE` or `ON UPDATE` action: what that program did to the rows named would reach the others
unseen, and take their unsent edits with it. It is refused with the same error, naming the
reference, whether it opens the database or was running when the newer program installed, as long
as the collection's table is there. A trigger of the application's that writes one collection's rows
as another's change is not looked for.

An application that no longer has such a collection leaves it out of its registry and drops its
table in a migration. Only `Replica::suspend` lets that registry by, so that the migration can run;
the `resume` after it is refused while the table is there, and `Library::open` then keeps nothing of
the migration and answers `OpenError::CannotResume`. The table is known by the name an install or a
suspend recorded, so the migration may keep a copy under another name, but not make another table of
the same name at once. What was collected of the dropped collection is still sent. An edit to it
that no sync or collect had taken goes with its table, unsent: this version cannot collect it, so an
application whose other devices still need it lets its earlier version sync first. Edits to the
collections left that waited are sent after the migration, with what it made of them: none are
collected before it, for which `Opened::collect_before` gives `Problem::NewerApplication`.

A registry that leaves out any other collection is not refused: the
changes it receives for that collection are kept for a registry that has it, and a later install
of such a registry finds the collection's capture lost, refuses with `Error::Suspended`, and
`Replica::resume` sends what was written meanwhile. An older program that goes on running once a
newer one has installed leaves the edits made to such a collection for the newer one to collect,
and its rows held back for that one to write and report; it does not count them among its own
(`Replica::uncollected_rows`, `Applied::held`), but reports nothing settled while they wait
(`Replica::nothing_pending`). Collected later, such an edit can be dated after
others written later, as a row that waits is. A database whose kernel tables an older
layout laid recorded only the fields of the registry it was last installed under, and is held
to those.

The database also records, from the first install by a build that does, whether each
collection's key is minted or natural and of which fields, whether each field is plain or a
reference, to which collection, and whether it owns its row, and the collection's identities.
The same operations refuse, with `Error::Registry` and before changing anything, a registry
whose collection is keyed otherwise (a minted key's column may be renamed), or whose field of
a recorded name is of another kind: the rows the database holds are known by the old key, and
values already sent were read as what the field then was, so such a change takes a new field
or a new collection. An install under a registry that declares an identity the last one did not
reconciles every row of that collection in its one transaction, so rows that already share the
identity become one; an install in steps does so within its steps. A database that recorded no
shape does not say which identities it knew, so the install that first records one reconciles
every collection that declares any, once. The reads `outbox`, `gid_of`, `gids_of`, `inspect`
and `suspended` check neither the fields nor the shape recorded: they answer under any registry.
The database also records how each field merges, by clock or by greatest value, at each install
by a build that does, and the same operations refuse, with `Error::Registry`, a registry under
which a field so recorded merges the other way: a replica that already dropped the value that
lost differs from one that replays the changes, so such a change takes a new field. A field an
earlier build's install declared first has nothing recorded until this build installs it, and is
taken as it is declared then. `acknowledge` and `release_bases` change nothing a strategy
decides and are not refused.

For a field its registry does not yet declare, a replica keeps the latest write and the
greatest value, each with its own clock. A resend includes both when they differ. When an
install declares the field, its merge rule picks the winner. Earlier builds kept only the
latest write to an undeclared field of a collection they knew. If they discarded the greatest
value, a replica that still has it must send it again.

Each collection in the registry is a table with a key: minted (a local integer id the kernel maps
to a global one) or natural (key fields every replica derives the same id from). Its fields are
plain values or references to minted collections, merged by clock or by greatest value; a
reference may own its row, which then goes with its target. A reference without ownership may
name the row itself, even when two rows become one through an identity. Each replica inserts
such a row with its own local id in the reference.

With foreign keys off, a write can name a row that is gone by the time the write is collected.
For a nullable reference the collect clears the local id so that a new row at that id
does not inherit the reference. Changing the reference from a live target to a missing one
sends NULL. Leaving it unchanged while editing another field sends no write to the reference,
so a reassignment on another replica still takes effect.
Older builds could leave the id in the row and its stored image. If the id has already been
reused, the kernel cannot tell whether the application meant to name the new row.

A `reference` whose target is deleted reads as NULL on every device, unless another device made a
row of the same identity that is not deleted: the two are one, so the reference then names that row,
on the device that deleted the target too. The deletion alone says so, and the
NULL that `ON DELETE SET NULL`, or a trigger that does the same, leaves in the rows that named the
target is not sent. So a row that another device moved to a new target around the same time keeps
the move, whichever was made first. Clearing a reference while its target is still there is an edit
and is sent, also just before you delete the target. If you also wrote the row in any other way
since the last collect, the NULL is sent with that and competes with a move by clock. So is one
left by a `REPLACE` that removed the target for a conflict with recursive triggers off, as SQLite
then runs no delete trigger, and one left by a deletion during which a trigger of yours skipped
another. So is one left by a deletion during which an `AFTER DELETE` trigger of yours, made after
the kernel's and so run before it, puts a row back at the target's id, or calls `RAISE(FAIL, ...)`,
which leaves the target gone and the kernel's trigger never run.
A `BEFORE DELETE` trigger of yours that clears the references itself runs while the target
is there: its NULLs count as the deletion's only where it runs after the kernel's trigger, that is
where you made it before the install that laid the kernel's, since SQLite runs the newest trigger
first; otherwise they are sent. A bounded
step takes every row a deletion cleared together with the deletion.

If another row in a registered table still points to a row sync needs to
delete, the deletion waits with `HeldReason::StillReferenced`. This keeps
SQLite from cascading a delete through a row whose update failed. A row
that points only to itself can still be deleted. A row points to another by a
declared reference, or by a foreign key on plain fields whose `ON DELETE` action
would remove the row or change one of its fields. Only the latter can name a row
synced by its natural key. It also points to one that such foreign keys lead to through
tables outside the registry: the delete waits until your app takes the row out of there.
Until then every apply starts over with each write tried first, and makes and undoes the
delete's cascade, all under the write lock: N such deletes that reach M rows cost about N × M
work an apply. A trigger in such a chain, in place of a foreign key, is not seen.

For example, one device adds a child with a required, non-owning reference
while another deletes the parent offline. The child cannot accept NULL
and reports `SQLITE_CONSTRAINT_NOTNULL`. The device that still has the
parent also reports its deletion as `StillReferenced`. On that device,
assign the child to a live parent and sync both devices. The child keeps
its sync ID and the old parent can then be removed.

A synced column that follows another row's value, by a foreign key with `ON UPDATE CASCADE`,
`SET NULL` or `SET DEFAULT`, holds after an apply what was sent for it, not what SQLite carried
into it as that value was written. So where one device renames a shelf's code and another puts a
label on the old one, the rename waits on the other device with `HeldReason::StillReferenced`, as
does one whose labels' own changes have not come yet, and the label waits where the code is gone.
Nothing that waits so is sent as an edit: where the code changes together with the shelf's name,
an edit of the name meanwhile sends the code received, not the one the row still shows. The same
holds for a row that waits for any other reason. The rename goes in once the labels name another
code, or none, or a shelf has the old one again. It is the same where a table that is not synced
stands between the two. A rename waits too where it would take a row known by the code, of a table
with a column that is not synced, to where another record is to show other values: that column's
value would be the other's. While a rename waits, each apply, and each step of collecting, tries it
again and reads every row that follows it under the write lock, with no bound on how many: where
the changes of very many followers come over many applies, that work grows as their square.

Keep foreign keys on for tables that rely on `ON DELETE CASCADE`. With cascades off,
deleting an owner and moving its child to a new primary key can leave the new record with
no owner to send. If its owner column refuses NULL, both replicas report the child in
`Applied::held`. Assign it a different, existing owner on the replica that still has the row
and sync again. Reusing the deleted owner's local id alone does not repair the reference.

Rows that name each other go in with one of the references NULL at first. Where a `CHECK` or a
trigger refuses that NULL in one of them, the others are tried so instead; rows none of which
can go in first wait, with the refusal's code as the reason where SQLite gave one.

Rows that swap values a unique index holds apart, or pass them round, are written the same way:
one of them holds NULL in an indexed column while the others are written. The index need not be
declared to the registry. If it is over synced columns and is not an identity's, a column that
refuses NULL is given a value of the kernel's own instead (`fongo:` and a number in a text column,
a whole number from 2^52 up in a numeric one). No apply leaves either in a row of the swap: if a
`CHECK` or a trigger refuses it, or a row's final values, that swap is undone and its rows wait as
they were. A swap or reorder that cannot finish on a device, because one of its rows is refused
there, is undone from the first row that let go of its value to the last that did: every row
written between them is left as it was and reported held, at each sync until the refusal clears.
So one row blocked on this device holds back the whole reorder it is part of and the rows that
wait for one of those, and nothing else. But the application's triggers run for these writes too,
and what one copies elsewhere stays there once the swap is made. A trigger that keeps a history of
such a column should pass over the kernel's values, in `NEW` and, on the write after, in `OLD`: `WHEN NEW.code NOT LIKE 'fongo:%'`
for one that copies `NEW.code`. It may see a NULL that no device wrote as well.

A partial index is treated as if it covered every row. Rows that swap
values in an index on an expression or on a column that is not synced wait, with
`SQLITE_CONSTRAINT_UNIQUE`. So do rows that swap values of a column which a foreign
key of any table names with `ON UPDATE CASCADE`, `SET NULL` or `SET DEFAULT`: SQLite would change
the rows that name them for each value held on the way. Where the column so named is a computed
one, this goes for every synced column of its table. Where such a column is an identity's, or a
reference that would have to be NULL for a while, the rows wait with `HeldReason::ConstraintCycle`.
Values are compared exactly, so under an index with
a collation such as `NOCASE` rows also wait where one takes a value that another's equals only by
the collation.

Even with foreign keys on, a move can wait if every possible first step would
break a constraint. Suppose a book must have a shelf and each shelf must have a
unique, non-NULL name, its identity. One device moves the book to a new shelf, deletes the
old shelf and gives the new shelf the old name before syncing. The receiver
cannot create the new shelf while the old one holds the name, move the book
before the new shelf exists, or delete the old shelf without losing the book.
It keeps the book on its original shelf and reports the book and both shelves
in `Applied::held` with `reason: Some(HeldReason::ConstraintCycle)`. On the
device that made the move, give the new shelf an unused name and sync both
devices. Once the move has reached them, the name can be changed back.

The same reason covers rows waiting on a cycle and swaps of required values
of an identity. For a swap, sync the intermediate value to every affected device
before restoring the desired value. A single sync after all the edits can
leave the other devices waiting again. After a sync, use
`synced.last().and_then(|report| notice.held_in(report))` with a notice
from the same library. This matches a `Told::Held` notice by collection and
sync ID and returns the entry in `report.applied.held` with the latest key
and reason. A saved notice can outlast the problem or name an old local key.

If the upload fails after sync commits the incoming changes, the notices
from that apply are already saved. After reopening the library, sync again
to get a fresh report. Marking a notice seen only acknowledges it in the
inbox. The next sync still retries the blocked rows.

An install or resume checks the tables against the registry and refuses, with
`Error::Registry` and changing nothing, what they cannot carry: a table that is not one of
the main database, that a temporary table or view of
the same name hides, or that two collections name; a
minted key that is not the table's `INTEGER PRIMARY KEY`; a natural key that neither the rowid
nor a unique index over some of its columns holds unique (a partial index does not count), or
that has a column declared `BLOB`; a key or identity column whose collation is not `BINARY`; an
identity column declared with no type, as a blob, or as `ANY` in a `STRICT` table, which keeps
`1` and `1.0` as two values where a unique index holds them one (in an `INTEGER` or `NUMERIC` column,
SQLite 3.54.1 keeps -9223372036854775808 and its real as distinct types, so two replicas
holding one each report the other's row as held. SQLite 3.55.0 stores both as integers
and the rows merge); a local dependent naming a
table or column that does not exist; a local default whose SQL does not prepare; a database
whose text encoding (`PRAGMA encoding`) is not UTF-8; and a
connection that binds to a statement (`SQLITE_LIMIT_VARIABLE_NUMBER`) fewer variables than the
kernel's widest statement binds, 11, or than writing a row of a collection binds: one per field,
plus one per local default given as a value and one for a minted key, or, for a natural key, the
more of those defaults and its columns. A connection that lowers the limit after the install
holds the rows it cannot write, each reported in `Applied::held` with
`HeldReason::VariableLimit`, until an apply on a connection that binds enough writes them.

A connection that stores less in a value than SQLite does by default, 1,000,000,000 bytes, or than
the SQLite linked was compiled to where that is less, could not keep whole all that other devices
write. Every call that writes, uninstalling included, refuses one whose `SQLITE_LIMIT_LENGTH` was
lowered, whenever it was, with `Error::LengthLimit` and before it changes anything; those that only
read do not. Leave the limit alone, or raise it, on every connection given to the kernel. The
kernel does not see the application's other connections to the same database, and they must not
lower it either: on one, a statement that reads or measures a value longer than the limit, or
updates its row, fails with `SQLITE_TOOBIG`, while a `SELECT` of the row's other columns works, and
a `DELETE` or `REPLACE` of the row succeeds, and is sent.

A database that an earlier build wrote on such a connection may keep such values aside, their rows
held with `SQLITE_TOOBIG`, and so may one on a device whose SQLite was compiled to store less than
another device's. The first apply that can store them takes them in, with the edits that waited for
them. Until then a row that waits so loses the long value, on every device and with no report, where
it is

- given another key, and `rescan` runs before the value is taken in;
- given another key, and another row is made at the old one;
- written, where its key is minted, with `INSERT OR REPLACE` with another value in every field that
  was not NULL. One with a natural key stays the same record, and the value waits on.

The triggers an install lays capture a key changed through any name of the rowid
(`rowid`, `oid`, `_rowid_`); those an earlier build lays do not, so after such a build installs
over the database a key changed that way goes unsent until this build installs again.

At each install the replica checks the capture triggers against the current
registry and indexes. It reuses an exact match when the main database has
no application triggers. Otherwise it lays capture again, after the app's
triggers. Reopening an unchanged database can therefore avoid a schema
change and keep prepared statements valid.

For routine edits use an upsert (`INSERT … ON CONFLICT DO UPDATE`) or an `UPDATE`.
With `PRAGMA recursive_triggers` off, a `REPLACE` at a row's own key is an
edit of the record there. SQLite skips the delete trigger, so sync keeps
the record's ID and sends only changed fields. This rule is permanent.

With recursive triggers on, a same-key `REPLACE` has the effect of a
`DELETE` and an `INSERT` collected together. For a minted key, sync deletes
the old record and creates one with a new sync ID even when the local
integer ID stays the same. A natural key derives the same sync ID again.
Sync restores that record and sends its replacement values, including
explicit NULLs to clear old values on ordinary last-write-wins fields.

With recursive triggers off, SQLite skips the delete trigger when another row
takes a unique value. At install, the replica adds capture for unique indexes
on columns, including partial indexes, and for rowids that can displace a
different key. This includes explicit writes to `rowid`, `oid` or `_rowid_`
on a table synced by a natural key. A declared column with one of those
names hides that spelling of the rowid. Before an insert or update, capture
looks up the keys that could be displaced. For partial indexes it uses the index's
`WHERE` clause to find the existing row. Collection checks which rows actually
disappeared. Install again after changing indexes or opening a database
installed by an older build, before making these writes.

If a write explicitly supplies `NULL` for a `NOT NULL` column with a default,
SQLite can substitute the default and recompute generated columns after
capture runs. At install, capture follows column references in the table
definition to find possible inputs to each generated key. For example, if
a unique search key uses only the code, substituting a default title keeps
the lookup indexed even if another generated column displays the title.

When a substitution could change the key, capture checks every row matching
the remaining ordinary columns in the unique index. This can mean a full
scan. Names in constraints can widen the lookup, and ambiguous definitions
such as identifiers with doubled quotes make capture consider all inputs.
For large imports, omit the column on insert or supply the intended value
directly to keep the lookup indexed.

Capture also handles unique index terms such as `lower(email)` and
`trim(upper(code))`. Each term can nest the one-argument SQLite functions
`lower`, `upper`, `trim`, `ltrim`, `rtrim` and `length` around an ordinary
or generated column, including a declared `INTEGER PRIMARY KEY`. For example,
`lower(clean_code)` can use a virtual or stored `clean_code` generated from
`trim(code)`. Register the writable input column in the app. Use unquoted
function names and a simple column reference. A term can specify a collation
and sort order.

When SQLite assigns an id, the tested builds expose `-1` in the before-insert
trigger. Capture then checks the remaining index terms for a function of the
id or a generated column that could depend on it, directly or indirectly.
This can scan the whole table for each insert, including an explicit `-1`.
Supply known positive ids to keep these lookups indexed. SQLite leaves the
unallocated id undefined, so enable recursive triggers on other builds for
these indexes.

For other expressions, enable recursive triggers on the writing connection
to capture every removal.
Otherwise a deletion can go unsent. If the same key is reused before
collection with recursive triggers off, capture can see only the final
row at that key.

Before a replacement or bulk import, check the installed database on the
connection that will do the writing. For example, an app can read the
report after opening its library.

```rust
let mut conn = library.connect().await?;
let capture = library.replica().replace_capture(&mut conn).await?;
if !capture.stale_collections.is_empty() {
    eprintln!(
        "Reinstall capture before writing to {:?}",
        capture.stale_collections
    );
}
if !capture.recursive_triggers && !capture.unsupported_indexes.is_empty() {
    eprintln!(
        "REPLACE can miss deletions through {:?}",
        capture.unsupported_indexes
    );
}
```

`Replica::replace_capture` reads the schema and connection settings without
changing them or collecting pending edits. Run it after index changes.
If capture is stale, install again before writing. Unsupported indexes
remain listed even with recursive triggers on. With them off, use
`edit_with_replacements` for replacements that can conflict on those indexes.
The report cannot tell whether a past write already missed a deletion.

When applying incoming changes to a table declared with `ON CONFLICT REPLACE`,
the replica uses `INSERT OR ABORT` and `UPDATE OR ABORT`. A unique conflict
leaves the existing row and its dependents intact. The incoming write waits in
`Applied::held`. Free the value and apply again, even with no new changes.
This override covers the whole statement, including other constraint policies
on the table and writes in its triggers. It leaves the app's own SQL unchanged.

For a bulk import that can replace rows, an app that has already synced
can run the edit and check capture in one write transaction. Another
connection cannot change the indexes between those operations.

```rust
let report = library
    .edit_with_replacements(library_id, now, Some(&scheduler), async |db| {
        sqlx::query("UPDATE OR REPLACE books SET year = ? WHERE id = ?")
            .bind(year)
            .bind(book_id)
            .execute(db)
            .await?;
        Ok(())
    })
    .await?;
```

Use the supplied connection and let the library commit. An import can create
a unique index for its data edits and drop it before returning. Leave
table migrations to `Library::open`.
The callback runs under SQLite’s write lock after the schema check. The
library then collects all pending edits, including unrelated ones. If
any registered table has stale capture definitions or an unsupported
unique index, it scans all registered tables first. It also scans if the
main schema version changed during the edit or the pre-collection hook.
This catches deletions through indexes already dropped by the time capture
is checked. Temporary staging tables alone do not trigger a scan.
These checks apply even with recursive triggers on at the end of the
callback, since they could have been off during a write.

Use this method only when the resulting rows, including any cascading
deletes, reflect the intended changes. To force a scan for earlier missed
writes, use `Library::edit_and_rescan` with the same arguments. A failed
scan rolls back the import too. If interrupted during commit, check the
stored rows before repeating the import.

If a write already bypassed capture, use `Replica::rescan` with the installed registry
before the next sync. For example, if a `REPLACE` on a unique index over `abs(year)`
removed a row without running its delete trigger, a rescan collects the deletion
and the surviving row's edits.
It compares all registered tables with their stored images, reinstalls capture triggers
and collects pending edits in one write transaction. Handle the returned `Collected`
report as for `collect_reported`, including file changes. The scan holds the write lock
throughout, so reserve it for recovery. Use it only when the current local rows reflect
intended changes. Every missing row counts as a deletion, and a key reused without
a recorded deletion counts as an edit. A scan cannot recover intermediate writes or
edits already overwritten by sync. If capture is suspended, use `Replica::resume`.

For an app library that has already synced, call
`library.rescan(library_id, now, Some(&scheduler)).await` with a clock returning
Unix seconds. It takes the sync lock, runs the app hooks, and saves file changes
and notices in the same transaction as the recovered edits. It calls `note_files`
itself. Only a commit that produces outgoing changes signals the scheduler.
Pass `None` for manual delivery. The rescan works offline and returns
`SyncError::Off` if the database has no sync state for that library.

One `UPDATE OR REPLACE` can remove several rows when different unique
indexes conflict. Check the local rows and any cascading deletes before
rescanning. If they match the intended result, rescan before starting
automatic sync. If delivery loses its reply, retry sync with the saved
identity. The [three-device recovery test](crates/app/tests/round.rs)
also repeats the scan after reopening with the upload still pending.
With unchanged rows it produces no new edits, and retrying sync leaves
the server log unchanged.

A natural key holds no blob. A blob written to a natural key column fails the statement that
writes it, with SQLite's `JSON cannot hold BLOB values`, as the key the capture triggers record is
JSON, which holds no blob; an install or resume that finds one already there refuses with
`Error::Registry`, changing nothing. An install looks in a collection's key columns when it first
takes in the collection's rows, and when the capture triggers on its table are not the ones it
lays, as after a build that let blobs through; a resume looks in those of every collection it
compares with its images. Neither looks otherwise.

When SQLite converts an incoming natural key, the local mapping uses the values the table
stores. For example, a text `'42'` received in an integer column is recorded locally as `[42]`.
Editing or deleting that row still addresses the original record. Use the same column affinities
on every device. Independently created text and integer keys are distinct in the model, and if
two keys such as `'042'` and `'42'` need the same unique integer, one row waits. Earlier builds
could record the incoming key before conversion. A later remote write of the key can correct
that mapping. Replaying an identical change leaves it alone, and records already created
separately are not merged by this correction.

A natural key is recorded as the JSON array of its values, in the text SQLite 3.54.1's
`json_array` writes: a real as `printf("%!0.17g")`, seventeen significant digits, or the fewest of
fifteen or sixteen that read back as the same real where the seventeenth falls on a rounding edge.
The kernel writes that text itself, by integer arithmetic alone, so it is the same on every
platform, and reads a key's values back itself, so a key finds its row exactly. The capture
triggers write a key with the SQLite linked, since they run in the application's own writes, and a
release that writes a real otherwise, as SQLite 3.46 does with fifteen digits, writes one text for
every real within half a unit of the fifteenth digit, and one rounding without a wider float may
write it a unit off: its marks would name another row, or none. So every device that syncs a
natural key holding reals must link a SQLite that writes reals in JSON as SQLite 3.54.1 does.
SQLite 3.54.1 passed the extended comparison below. SQLite 3.55.0 was checked
byte for byte over about 650,000 reals. SQLite 3.53.1 and earlier releases write
fifteen digits. Each linked release is checked at runtime. The kernel
reads, once in a process, how the SQLite linked writes a few hundred reals that tell the ways
apart, and under one that writes them otherwise an install refuses a registry keying a
collection by a column of `REAL` affinity (declared `REAL`, `FLOAT` or `DOUBLE`, say), and every
call refuses where it meets a real in a natural key, all with `Error::RealKeys` and before
changing anything. This workspace bundles SQLite 3.54.1, under which its tests of real keys run
whole; they check the refusal too, on connections made to write fifteen digits. An application
that links a system's SQLite instead may meet it. No key is read back through SQLite's JSON for
its reals.

To test another release, unpack its amalgamation (`sqlite3.c` and `sqlite3.h`) in a directory
and run `make test-sqlite SQLITE_SRC=<dir>` for the adapter and client suites. Under a release
that writes fifteen digits, the tests of real keys check only the refusal. The source of
`libsqlite3-sys` 0.30.1, which earlier builds used, holds one, SQLite 3.46.0, in its `sqlite3`
directory.
Run `make test-sqlite-app SQLITE_SRC=<dir>` for the app suite, including
transaction guards during migrations and attachment saves. The HTTP
recovery tests need loopback access.

With a release that writes fifteen digits, `make test-sqlite-pair SQLITE_SRC=<dir>`
also passes the same database files back and forth between that release and the
bundled one. On the second round trip, each device edits two rows whose keys
the older SQLite rounds to the same text. The test checks that both devices
recover the edits and a deletion on returning to the newer SQLite without
reinstalling the sync tables. The target asks each release how it writes reals, so
it also works where the bundled one is the older, and refuses two that write alike. All three
targets check the linked SQLite's source ID against the
requested header, even on a host with a system SQLite that prints the same keys.

For a longer comparison of real keys, run
`make test-sqlite-reals SQLITE_SRC=<dir>` with SQLite 3.54.1 or a release
that prints reals the same way. This target checks the linked source ID,
then explicitly runs the test skipped by `make test-sqlite`. It compares
the kernel's JSON with SQLite's for boundary values, finite values from
400 million random draws and every finite single-precision value.

To split the work, add `FONGO_REAL_TEXT_SHARD=1/64` and run each part
through `64/64` with the same SQLite build. Each part repeats the boundary
checks. Together the parts cover the original random streams and all
single-precision bit patterns exactly once. `FONGO_REAL_TEXT_CASES` sets
the total number of random draws across all parts. Keep it fixed across
the run. A single part checks only a subset.

The 64-part run on x86-64 Linux used the comparator from commit
`5f698c3` and SQLite 3.54.1
(source ID beginning `2026-10-16 14:45:20 555e07ef33f69a09`). All parts
matched byte for byte over the boundary cases, the finite results from
400 million random draws and all 4,278,190,080 finite single-precision
bit patterns converted to double precision. The random draws sample the
much larger double-precision range.

A database an earlier build wrote under SQLite 3.46.0 opens under 3.54.1 with nothing done to it
first: `crates/client/tests/old_build.rs` opens one that revision `bd41f69` wrote. What follows is
about reals in its natural keys alone.

A database kept under a release writing fifteen digits, by an earlier build or by the capture
triggers while this one refused, holds records and marks under that text, and two rows it writes
alike under one record; and that build may have taken the mark of one row for the mark of
another, so that a new row or a removal went unsent. After this build upgrades the kernel's tables
of an earlier layout, the first install, resume, collect or apply under a SQLite writing reals as
3.54.1 does whose registry holds a collection moves each of its records to the row it stands for:
the row whose key values its gid derives from (a reference among them read as the gid of the row
it names, as a collect reads it), else the row holding the values of the record's image (that
build may have collected another row into it), unless that build marked a removal at the record's
text, which may be the removal of the row the gid stands for; a record standing for neither has
lost its row. A text stands for the rows within a unit of its fifteenth digit. It sends, as made
then, the removal of each record keyed by a real whose row is gone and whose key no mark names;
and a row keyed by a real that no record, mark or found row then stands for is collected as a new
row, dated as an install dates the rows it adopts, so what was written to it elsewhere wins over
it. Such rows are collected together, in one step even through `install_step`: an upgrade over
many of them holds SQLite's write lock for about 0.25 ms a row. That call, and every collect and
apply for the marks made since the last, marks each row that a mark of fifteen digits or fewer may
stand for, and sends a removal or move such a mark records for each record it may stand for whose
row is gone: another program linking such a SQLite may write the tables between two collects. No
row is removed but one the application removed, and no edit goes to another row. That call reads
every record and found row keyed by a real, and every row, of a collection whose key may hold a
real: one with a key column not of text affinity in a table that is not strict, or declared `REAL`
or `ANY` in a strict one; no other call reads any of it. An earlier build refuses a database this
build has installed, so none keeps it under fifteen digits after. What such a build did before
stands: an edit it made to a row and sent as another row's, which the upgrade then sets back, is
lost, and the row it was made on is collected as an install dates the rows it adopts. A row such a
build took in from another device under the record of a row it writes alike, and that the
application removed here before the upgrade, stays on the other devices, as this device holds no
record of it as a row of its own.

A change carries text as UTF-8. A row cannot be sent as written if it holds text that is not
UTF-8, in a field or in its natural key. Such a row is not sent altered: every collect holds it
back whole and reports it (`Collected::unsendable`, `Applied::unsendable`, and
`SyncReport::applied.unsendable` from the client, each with the bytes of the key recorded, as two
keys that are not UTF-8 may read alike), as it holds a row too large to send, and sends and
receives everything else. A row whose key reads as a held row's key reads, with a replacement
character for each byte that is not UTF-8, is not held with it: it is sent, and takes changes from
elsewhere, as any row. The row stays marked and is sent by the first collect after the application
has rewritten the value; one the application removes is forgotten. Rows an install or a resume
finds, and rows over which a registry newly declares a field, are held the same way. A row whose
key moved to one that cannot be sent is removed at the old key, as any row whose key changes is,
and held at the new one. A held row is read again by every collect, step and apply until it is
mended, as a row too large to send is, and a step takes at least as many rows as it holds back
ahead of them, so it may collect more than it was asked for. A database an earlier build collected
may already have sent text altered: this build sends such a row again only when it is next
written, and a resend sends what was recorded, altered.

A row of a natural collection whose key changes is removed at the old key and made at the new one.
One that is back at the key it was last collected at by the next collect, by whatever way and
edited or not, is the record it was, and only its edits are sent. One that reaches a key another
row was collected at is sent as a new record there, as a row inserted there is, so it outlasts a
removal of that key made elsewhere meanwhile; so is a row that comes back to its own key after
resting at a key another row was collected at. What tells a row that came back from another row is
a number the row's mark carries from the key it left, kept as a negative `gone` in `fongo_dirty`.
A resume forgets what the marks carry, since rows may have moved unseen while capture was off: a
row that comes back to its key after one is sent as a new record. A collection can also declare:

- identities, such as an ISBN column. When two replicas create the same thing independently,
  the two entities become one on every replica: the kernel records that their ids are aliases,
  keeps one row, points every reference at it, and merges the live members' fields as each field
  merges, by clock or by greatest value.
  An edit of such a record goes to every live member, so that it stays shown while any of them
  lives: it costs one change per live member for each field it sets, and a group shrinks only as
  its members die. A replica that sees members die with their owners, such as books on a shelf
  deleted, sends each write the row showed that only they held, with its clock, to every member
  left live. If a newer edit reaches a book with or after the deletion of its
  shelf, the surviving copies of the book also receive that edit with its
  original clock. If an older sender splits a grouped edit across batches,
  the next part can fill missing fields on each surviving copy at that clock,
  even when the copy shown to the application is already complete.
  When several copies lose their owners, the replica forwards the most
  complete single copy consistent with the values shown at that clock. It
  does not combine disjoint fragments from different copies.
  Values already present must agree, including explicit NULLs. A newer
  grouped edit takes precedence. An explicit deletion of the book itself
  prevents it from contributing edits this way.
  An identity's own fields merge by clock: a registry with one that merges by greatest value is
  refused when it is made, since a value a row gave up would come back as its record's greatest
  and join the row to whichever row took the value next.
- fields that change together, which merge as one write.
- fields that report conflicts (`Collection::field_reporting_conflicts`), so an application can
  combine concurrent edits to text. Two devices that each make the same record while apart, by
  its natural key or an identity, have edited its fields concurrently: the conflict then has no
  base, and none is reported where both gave the field the same value. So have a row found at a
  first install, or in a field declared since, and the library's record it turns out to be: the
  device it was found on is told of its text that lost. Two records found to be one later, as when
  a book's ISBN is typed, show one value of each field: the devices that wrote the other, or the
  one shown, are told of both. So is a device whose row, held back as too large, takes the place
  of a value that came meanwhile, once the row is sent. What a collect or an install finds so, the
  next apply reports. An application that calls the kernel itself, without `fongo-sync-client`,
  must call `Replica::release_bases` once it has read the log past what it sent: until then every
  later remote edit to a value written or found here is reported as a conflict, though it was made
  knowing it, and the kernel keeps a row in `fongo_bases` for each such value. Through `fongo-sync-client`, of two concurrent edits only the
  device whose envelope lands later in the log is told; the other takes the winning value without a
  report, even where its own edit lost. The notice `fongo-sync-app` stores (`Told::Conflict`) names
  the row and the field and says which side won, and holds neither value. One sync reports the
  values, once, in `SyncReport::applied.conflicts`. The remote value reported is
  the latest made elsewhere, whatever it is: a remote edit that sets the field back to the base
  is reported with the base as its remote value, and so is a write that leaves the field as it
  was, such as an upgrade recording a redrawn set again. A three-way merge then gives the local
  value back, so an application must not treat a remote value equal to the base as an error.
  A conflict whose field is `$deleted` is of another kind: a deletion took work done elsewhere at
  once; see [Merge rules](#merge-rules). It arrives also where no field is declared with
  `field_reporting_conflicts`, so an application branches on `field == "$deleted"` first, before it
  takes `field` for the name of a column.
- columns it fills when inserting a row, and tables outside the registry whose rows follow a
  merged row.
- fields that name files (`Collection::file`), holding a `FileRef` from `fongo-sync-protocol` or
  NULL. They merge as plain fields merged by clock. Anything else in such a field, written by
  the application, adopted from rows already there or from elsewhere, is data: collected, sent
  and shown as any value is, naming no file, and reported by the operation that collects it so
  that the application can repair it. See [Files](#files).

A set of fields that change together should hold only fields a person edits as one decision. A
write to any field of a set records the whole set at one clock, so a field the application writes
itself, such as one derived from others or rewritten after a sync, records the person's fields
with it, and that write beats an edit to them made concurrently on another device. Keep such
fields out of a set with fields a person edits: sync them as plain fields, or keep them out of
the registry and derive them on each device.

A write to a set travels whole. `fongo-sync-client` seals no envelope that ends one midway,
carrying it a few changes past `Pace::seal` where it must; collecting holds back, and reports in
`too_large`, a row whose set write seals to an envelope longer than the server accepts though each
of its fields fits alone, naming the set's field with the longest value; and a receiving sync
holds envelopes together a while longer where one ends inside a set write that the next goes on
with, as a device of an earlier version cuts them, up to twice `Pace::apply`. The hold covers
that device's envelopes where they follow one another in the log; where another device's envelope
lands between two parts of the write, the parts are applied apart. Where a field of a
set reports conflicts, a local write to the set and a remote one are reported once, in
`Applied::set_conflicts` (`SetConflict`), with the base, local and remote value of every field of
the set, those that report no conflicts included, and which write won the set.

An application upgrading to this version must read `Applied::set_conflicts`: a field of such a
set is no longer reported in `Applied::conflicts` when its set is reported. It is reported there,
on its own as before, only where an apply holds part of the remote write (cut by a device of an
earlier version and applied apart, or written by a device whose registry draws the set
narrower), where the local edit was collected by an earlier version, which remembered nothing for
the set's fields that report no conflicts, or, through the client, after a sync that failed past
its pull: the next sync reports what that one kept of a set conflict field by field, without the
fields that report no conflicts.

When separate applies encounter both a partial write and a whole set for
the same local edit, the order matters. A later whole set supersedes the
earlier field report. A later partial write leaves the whole set in
`Applied::set_conflicts` and reports the newer field value in
`Applied::conflicts`. Check both lists when combining edits.

The app library saves one `Told::SetConflict` notice per entity and set in the transaction
that applied the write. It names the fields in registry order and says which side won.
Use `Applied::set_conflicts` for the values needed to merge the edits. If a failed send
causes the client to replay individual fields, a matching set notice stays as it was,
including its read status. A new conflict over a partial write still gets its own
`Told::Conflict` notice. Field notices track the entity and field, so two rows
can have separate unread conflicts even when they lack local keys or reuse the
same key. Replaying a matching notice from an earlier version preserves its
read status. A fresh conflict can appear alongside an older notice whose entity
was never recorded.

Earlier readers can display a grouped notice as a conflict
on the first field. If a newer build stores a notice this build cannot display, the
unread count skips it and `Library::mark_all_seen` leaves it for the newer build.
Unread pages and `mark_all_seen` use the unread revision index to skip
acknowledged history. Starting at the requested revision, `mark_all_seen`
works from newest to oldest, breaking ties by descending ID. It holds
at most 512 ID and revision pairs at a time. A page containing only
unrecognized notices still advances the scan. All pages commit in one
transaction.

When the cached unread count matches the revision at the start of the
transaction, `mark_all_seen` and `mark_seen` subtract the visible notices
they marked. For a selection, `mark_seen` decodes only the notices that
changed. Repeated selections count once, even across batches. Both methods
check the revision again after commit. A change by another writer forces
a fresh count, which decodes each unread candidate. After restoring a
backup, call `Library::unseen` before using the badge or acknowledging
notices because a backup can reuse a revision. `mark_seen_if_unchanged`
always refreshes the count from the database.

For large inboxes, `Library::tell` can update the badge by counting
visible unread notices of the affected kind before and after the write.
This accounts for replacements and evictions without decoding unrelated
conflicts. The library uses this shortcut when the cached revision matches
and the unread count exceeds twice the per-kind limit. It checks the
revision again after commit.

Unread conflicts are always kept, even beyond the per-kind limit. When
saving a conflict, the library counts unread conflicts only up to that
limit and uses a separate index of read conflicts to keep the newest ones
that still fit. Notices sharing a revision are ordered by ID.

Adding a field to an existing set, merging two sets, or grouping fields written apart changes
what the set means. On upgrade each device records such a set again where its writes so far hold
only part of it, at the clock just past the set's latest write the device holds, with the values
the merged changes hold. That record does not beat an edit made elsewhere and not yet received,
except for an edit made in the same millisecond as that latest write, the part of that write
still on its way, and a write older than that latest write to a field of the new set that it
did not carry. A device with an unsent edit to a field of the set that reports conflicts is told
of the record as a conflict whose remote value is the base. Two losses remain:

- an edit of one of those three kinds is lost for good, also after the set is later narrowed
  again;
- a value an upgrade moves into a newly added field is lost when a device not yet upgraded
  writes the set after the upgrade and the user of an upgraded device then edits the set before
  that device upgrades, since the new field reads NULL after the old device's write and the edit
  records that NULL.

An upgrade that narrows a set, so that a field leaves it or the set is removed, sends nothing; a
field that leaves a set shows its own latest write that the merge still holds. To show it, the
install writes every row of that collection again in one transaction, holding the write lock:
seconds for a hundred thousand rows, several times what adopting a new plain field takes. An
install in steps does this in its first step, as it adopts any change of the registry.
`Collection::together` sets out what an upgrade sends.

When two replicas each make a row that is valid alone and together break a rule of the
application's own, such as a partial unique index, the kernel holds one of them back and the
application settles it. One device's own identity merge can produce such a clash too, as the
merge takes each field from the member that wrote it last and a unique index over several fields
can receive a combination no row held. `Replica::made` says which replica made an entity and
`Replica::written_here` whether this replica made the latest write among a list of its fields,
such as those a unique index reads. Each is read from
the merged changes alone, so that one replica decides and the others wait for its write. The
replica that decides acts on its own row of the entity that gives way, found by key: that row
may be held back at an older state than the merge shows, away from the clash. Nothing
guarantees the maker or the latest writer ever acts: it may be gone, may no longer register the
collection, or may have uninstalled and installed again under a new id, so an application that
waits for it needs its own way on.

When a user says two records of a minted collection are one, the application calls
`Replica::declare_same(conn, collection, keep, fold)` with the two rows' keys. In one transaction
it collects what was written since the last collect and records a single change, an alias joining
the two records, which every replica treats as it treats two records found to be one by an
identity. It writes no field and deletes nothing, so it differs from moving `fold`'s children to
`keep` and deleting `fold`, which loses whatever another replica adds to `fold` before it hears of
the delete. What it promises:

- On every replica the two are one record with one row: here `keep`'s, elsewhere the row that
  stands there for the smaller of the two ids. Everything owned by or naming either record,
  including what other replicas add later without having heard of the declaration, belongs to the
  one record and names that row. Rows of tables outside the registry declared as local
  dependents, and rows not yet collected, that named the row removed are moved to the row kept.
  `Declared` and `Applied::touched` list the row removed and the row kept under one id, and every
  row rewritten because it named the row removed.
- Each field shows the latest write to it on either record: the greater of two values for a field
  merged by greatest value, and the latest write to a set of fields that change together, whole.
  To show what its user chose, the application writes those values afterwards, as edits. A field
  merged by greatest value cannot be lowered so, which makes it unfit for a column under a
  unique constraint: a row that moves aside for another by writing a lesser value gets its
  greatest back, and waits. The two devices can report different rows in
  `Applied::held`, each with `SQLITE_CONSTRAINT_UNIQUE`. To release the value,
  give the original holder a greater, unused value and sync both devices.
  Writing `NULL` cannot lower a synced maximum.
- Two children that the application's own unique index allows once per parent, one under each
  record, cannot both follow the row kept. The one under the row a replica removes waits there,
  with that row, reported in `held` on every replica, until the application settles it as it
  settles any held row. Which of the two waits follows the row each replica keeps, so two replicas
  can hold back different ones. Children in a natural collection keyed by their parent, such as
  tags, become one instead.
- It cannot be undone. Declarations that share a record join everything they name: one replica's
  A and B with another's B and C make one record of three.
- The record outlives a delete of either side made on a replica that had not heard of the
  declaration, in either order of arrival, and then shows the values of the side not deleted; what
  that delete removed with it, such as rows it owned, stays removed. Only a delete made after
  hearing of the declaration removes the record.

It refuses, with an `Error::Refused` naming the reason and writing nothing, a natural collection,
a row that is missing, held back, or stands for no record shown, and two rows that each show a
value in every field of an identity, none of them null, and differ in at least one. Two rows
already one record, or one key given twice, succeed and record nothing; so do two rows that the
collect it makes first finds to be one by an identity, and then the row kept is the one that
collect keeps, which may be `fold`'s.

<a id="merge-rules"></a>The merge rules are a function of the set of changes seen, with no condition
on clocks, and so
are `model::view` and a replica whose registry had a collection when that collection's changes
arrived. A field merged by clock takes the change with the later clock and, of two at exactly one
clock, the greater value; a field merged by greatest value takes the greater value and, of two
equal ones, the later clock. That a tie at one clock goes to the greater value is permanent:
later versions keep it. Values have one total order: NULL, then numbers, then text, blobs and
references, each by bytes. Numbers compare exactly as numbers, an integer just below a real of
equal value, and two values are equal only when identical, so the integer 1 and the real 1.0 stay
different values.

Deleting a row beats any edit of it made elsewhere, even a later one. An edit writes only the
fields it changed, never the mark that says the row is deleted, so the row goes from the device
that edited it too, and so do the rows added under it meanwhile, as the deletion of a row takes the
rows it owns. `Applied::conflicts` says so, in every collection: each row that lost such work is
reported as a conflict over the field `$deleted`, whose `remote_won` is true on the device whose
work the deletion took, and false on the device that deleted the row, when the work reaches it.
`Replica::merged` still reads what the row held, by the conflict's `gid`. The device whose deletion
stands is told whenever such work reaches it. The other is told where it can be sure the deletion
was made without knowing the work: the work was not yet sent, or is dated after the deletion. A
deletion dated after work already sent may have been made knowing it, and there only
`Applied::touched` lists the row, with `deleted` set. A row that stays and only lost a reference to
a deleted row is not reported. Neither is an edit that a later one from elsewhere had replaced in an
earlier apply, in a field that reports no conflicts, where the row held nothing else of that
device's. Neither is what the kernel recorded for nobody: the values rows held when an install or an
upgrade found them, and sets an upgrade drew anew. Of rows found, one no other device had made is
reported where the deletion of its owner took it. Some edits that cannot be told apart from these
are not reported either: a write to a field dated by a stamp that leaves the stamp as it was; on the
device that deleted, a write to a field its registry does not declare, and the first write to a
field without a value by a device whose clock is behind that of the row's latest write. Making the
row again is not an edit. In a natural collection an insert at the same key, dated after the
deletion, brings the record back. In a minted one it makes a new record. Where an identity or
`declare_same` made several entities one record, the record stays while any of them lives, so a
deletion made before its device had heard of one of them leaves that one shown.

A field declared with `Collection::field_stamped` is dated by a stamp the application writes beside
it: another field of its collection, merged by greatest value, holding milliseconds since the Unix
epoch. Each write to the field, and each value of it an install adopts, takes the stamp its row
holds as its clock's wall time, with the counter and node of the reading it would otherwise have
taken; it then merges by clock as any field does, so the latest stamp wins, then the greater
counter, node and value. A stamp more than a day past the wall time at which the row was last
written on the device that collects it, or at which a device adopts the row at an install, counts as
a day past that time, both where it dates the write and in the stamp field, which is sent with that
value and written back to the row with it: a stamp written wrong, as one in microseconds, holds the
field for a day at most. As the bound is the time of the write, a row collected at once, later, or
in steps keeps the same stamp. The bound is the device's wall time, not its clock's reading, which a
change dated ahead moves on, so a kept stamp that another replica takes for a reading never carries
the bound further. It bounds the stamps an application writes against the time on the device that
writes them, not how far a device's clock may run ahead: a device whose clock is ahead bounds them
against its own time, and its writes are dated as its clock reads. A stamp that is NULL, not an
integer or negative dates the write as an adopted row is, before every stamped write, and is
collected as NULL, so it holds no greater value in the stamp field either. On such a field a later
write on one device no longer comes after an earlier one: a write stamped before the value its
replica holds loses at once, and the kernel writes the winner back into the row, though the write is
sent; two writes one device stamps alike, as when the application changes the field and leaves its
stamp, can share a clock, and the greater value wins. So a row deleted and made again at its key
with a stamp before the one its value held, or with none, shows that value again as soon as it is
collected: the deletion ended the row, not the value, and a value the application means to replace
it with takes a later stamp.

A stamp is not a reading of any replica's clock: collecting or applying one moves no clock, and
neither is taken as a sign that two databases write as one node. A replica whose registry declares
the field without stamping it, of an earlier build or not, takes a stamp as a reading: its clock
moves up to the latest stamp it receives, as to any change a clock dated ahead, and so does a
replica whose registry lacked the collection once it upgrades to such a registry, as it replays the
changes it kept. Such a replica collects the stamp field as written, without the bound of a day. A
replica whose registry lacks the collection moves its clock for none of them, though it, like one
that declares the field without stamping it, can report two writes stamped alike as one node.
`SyncReport::ahead` reports a write stamped ahead as it reports a change a clock dated ahead. How a
field is dated is neither recorded nor sent: a registry may stamp a field it declared before, or
stop, and nothing else changes. A replica keeps the writes to a field its registry does not declare,
of a collection it does, by clock: once a later registry declares a stamp field there, the replica
holds the latest of the stamps it received before, not the greatest, until a greater one is written.
A stamp field declared with its collection has no such gap.

A replica keeps the changes to a collection its registry lacks for a later registry that has it,
one value for each field and clock: the greater of two, but never one the later registry would
ignore in place of one it keeps. That is exact for every field merged by clock or by greatest
value. It is not exact in two cases: two aliases from one gid at one clock, and a key field of a
natural collection written twice at one clock, where the later registry keeps both. Once its
registry has the collection, such a replica can show other rows than the rest, until the change
it dropped is delivered to it again.

Honest clocks never repeat. Two databases that write as one node do repeat them: a copied
database file, or a backup restored over a database that went on without it. Each still converges
with every other, but the kernel cannot tell their writes apart: both answer `Replica::made` and
`Replica::written_here` for the other's entities, conflicts between their edits are not reported,
and two writes at one clock to fields that change together can show a mix, each field taking the
greater value. `Replica::apply` reports what it finds of this as `Applied::shared`, a list of
`SharedNode`, which `fongo-sync-client` passes on in its sync report: a change carrying this
database's own node that this database did not make, or two values written to one field at one
clock by any node. The report is sound but not complete, it is not stored, and nothing is held
back or refused for it.

Builds before this rule kept whichever of two changes to one field at one clock arrived first,
and compared an integer beyond 2^53 with a real near it by converting the integer to a real. On
such changes an older build can show other values than this one, and nothing stops the two from
syncing. A database that settled such a tie under the older rule keeps that answer after it
upgrades, until it is given again the change it then discarded, as reading the log from its start
again would.

`Replica::suspend` and `resume` let an application migrate its schema without each write being
collected; on resuming, rows changed meanwhile are sent as edits or kept as this replica's own, as
the application asks. Suspending in the middle of a first install in steps adopts the rest of what
it found first, in one transaction. The suspension is recorded in the database until `resume`.
Capture also counts as suspended when a collection that was installed lacks any of its triggers
on its table, as when a build that recorded no suspension dropped them, or the application
rebuilt the table or renamed it away; `resume` then compares only those collections' tables.
With `Resume::Baseline`, a row whose edit the triggers captured before capture stopped is still
sent as an edit, unless the triggers may have marked writes to a table renamed away, which a
resume, or a suspend as it drops them, finds by where they are. Then the table is compared alone:
no row it holds is removed or made again, a row removed and made again at its minted id before
capture stopped is the old entity changed, and with `Resume::Baseline` an edit captured and not
collected is kept rather than sent; collecting before a migration avoids these two. While
capture is suspended, `install`, `collect`, `apply` and their bounded forms fail with
`Error::Suspended`, so an application that ends while suspended calls `resume` when it opens
again, and `Replica::suspended` says whether it must. When capture is intact, `resume` is
`install`. `uninstall` removes everything the kernel added, and the client's tables with it.
Names beginning `fongo_` are reserved to the kernel and its client, for tables, indexes and
triggers; only the kernel's own objects are ever dropped (see the crate documentation of
`fongo-sync-sqlite`), and a registry naming a table so is refused, as is one naming two
collections alike but for letter case, since SQLite compares trigger names without it, and an
install or resume where a trigger of the application's has the name of a capture trigger it would
make.

The application's own triggers on synced tables run for the kernel's writes as for its own.
If a `BEFORE` trigger skips an insert, update or delete with `RAISE(IGNORE)`, or a constraint
skips a write with `ON CONFLICT IGNORE`, the row waits in `Applied::held` with
`HeldReason::NoRowsChanged`. If SQLite returns an error that leaves the row waiting,
`HeldReason::Sqlite { code }` gives the extended result code, for example
`SQLITE_CONSTRAINT_UNIQUE` for a unique index or `SQLITE_CONSTRAINT_TRIGGER` for
a trigger abort. The report omits the error message, which can contain application
data. A later apply retries the write and updates the reason, even with no new changes.
A row can also wait without a known reason, for example when another row it needs
has yet to arrive.

To refuse a row and let sync retry it, use `RAISE(ABORT, ...)` in a `BEFORE`
trigger before making any writes. A trigger that calls `RAISE(FAIL, ...)` can
leave part of the failed statement in the database. If a trigger fails a write
after SQLite counted changes, the replica rolls back its operation and returns
the SQLite error. This includes changes made by the trigger itself, even when
SQLite may already have undone them. The error's message names the table and the
row's sync ID, which `Replica::key_for_gid` finds the row by. For rows that a merge
moves from the row it gives up to the one it keeps, it names their table and the row
given up. The caller can retry a failed operation after correcting the trigger. Where the write
was one of those by which rows swap unique values, only those rows wait. A write
that a table's own constraint refuses is always undone, and its row waits for a later apply. That includes a delete that
`ON DELETE RESTRICT`, or `ON DELETE SET NULL` on a `NOT NULL` column, refuses
after another table's cascade ran, and one that would leave a deferred foreign
key violated for COMMIT to fail on, unless the caller's transaction had already
violated one. An operation that meets such a refusal is undone and run a second
time, with a savepoint around each application write.

An FTS5 index kept over a synced table by the triggers SQLite's documentation gives
follows what sync writes, merges and deletes. Its triggers fail for a row the index lacks:
an external-content index made over a table that already has rows, or whose table a
migration rebuilt or wrote to without the triggers, can answer a delete with
`SQLITE_CORRUPT_VTAB`, and each sync then ends with that error until the index is made whole.
End every migration that creates such an index or changes its table with
`INSERT INTO titles(titles) VALUES('rebuild')`, `titles` being the index. The same statement
repairs one already stale, and the next sync goes on from where the last stopped.

`RAISE(ROLLBACK, ...)` or a constraint with `ON CONFLICT ROLLBACK` can end
the entire transaction, including any work the caller did before invoking
the replica. In that case the replica stops and returns the SQLite error.
Discard the interrupted transaction and retry from its start.

What a trigger writes to a synced table as part of the application's write is captured and sent
with that write, once. What it writes in a row while the kernel applies a change or removes a
row found to be one with another is not captured and is never sent: it stays on that replica,
which then shows something the others do not, until the kernel next writes the row. A later edit
of the row sends the fields the user changed and none the trigger did, and what was received for
those shows again. An edit of one field of a set that changes together sends the whole set, with
what was received for the fields the trigger set. An edit of a field dated by a stamp the trigger
set is dated by that stamp, or by the time of the edit if later. A row the user gives another natural key is
another record, sent as the row then stands. A synced column with an `ON UPDATE` action is given
what was received for it in the same apply, whether the action or a trigger wrote it, or the
write that set that off waits as `HeldReason::StillReferenced`. A row a trigger deletes so comes
back when its record, or that of a row naming it, next changes. Where a trigger would overwrite,
delete or replace a local edit that is held back, not yet collected, or a value kept as this
replica's own, by `Resume::Baseline` or, as below, as a trigger put it there, the kernel's write
waits for that edit, or until the value is given up, reported in `Applied::held` as `SQLITE_CONSTRAINT_TRIGGER`. So does one whose trigger writes a synced row at a key that is a
blob or not UTF-8, or makes one of a record other replicas may write with text that is not,
until the trigger no longer does. A write whose own row a trigger would take away at once, or
put back once deleted, is not made either, and is reported as `NoRowsChanged`. A row a trigger
makes so, of a record known by a natural key or by an identity the row has, is recorded and sent
as the oldest write, older than any row found at a first install: it shows where no replica has
written the record, and never replaces what one has. So a stamp in it dates nothing and is sent
as 0, and what it holds of a field merged by greatest value is not sent, nor kept in the row,
unless the field is in the row's key or its column is `NOT NULL`: the row needs it, so it is sent,
and wins where it is the greatest. An
edit of a field such a stamp dates that leaves the stamp alone is dated by the time of the edit,
which the stamp is then given. While such a row waits, being too long to send or naming a row that
waits, the kernel keeps what the trigger put in it: what the user changes in it meanwhile, also
while capture is suspended or lost, is sent as the user's edit, and only the rest as the oldest
write. Any other row a trigger makes, as one without its identity, stays unsent until the user
edits it, a resume compares it, a row that is sent names it, which would otherwise wait for it, or
the user replaces at its id a row it names.
Then too only what the user changed is sent as an edit, and the rest as the oldest write: where the
edit gives the row an identity another replica's record has, it replaces nothing else there. A row
with an integer id that the user gives another, and writes again before a collect, is sent whole.
Until a row has an identity, what it holds of a field merged by greatest value is sent as well, and
where it was sent so before the row got one, it wins where it is the greatest. Given one first, it is
not sent, as it would win over a record of that identity not received yet, and stays in the row
as this replica's own, among the `pinned` of `Replica::inspect`, until the user writes another
value or the record brings one. Unlike a value `Resume::Baseline` kept, it is the trigger's to
raise, in the row where it is, while one `Resume::Baseline` kept is no trigger's to change at all.
A write whose trigger would lower or clear it, delete the row, give
it another id, or change its identity and the value at once, waits, reported as
`SQLITE_CONSTRAINT_TRIGGER`, as nothing else holds the value; so does one that would raise it where
its column has an `ON UPDATE` action, as `HeldReason::StillReferenced`. Where the row is found to
be one record with another and is the one removed, the value goes to the row that stays, unless
that one is to show as great a one. Where it cannot, or the row removed holds a value
`Resume::Baseline` kept and the row that stays is to show another, a greater one too, the removal
waits, reported so too, until the user writes another value in the row to be removed: writing the
one it shows changes nothing. Both rows show until then. Where the user deletes one of two rows
that are one record, while the other waits to be removed for this or any other reason, the other
stays as the record, on every replica, with what was written to it and not what only the row
deleted had. What `Resume::Baseline` kept in it still shows there, whatever the record got up to the
first apply after the deletion, a write made elsewhere since the deletion that arrives in that apply
included, which every other replica then shows; it gives way to the next write of the field after
that. Where such a row is
too long for the kernel to keep what the trigger put in it, the write that set the trigger off
waits, reported as `SQLITE_CONSTRAINT_TRIGGER`. Finding what a trigger wrote takes the apply up to
three runs, each write of the last made twice, or three times where it writes more than its own row
while something here is held back or kept as this replica's own, but only where a write set off a
trigger or action that may write a synced column. A trigger on a synced table may therefore
write to synced tables only what the kernel writes there itself when it applies the same change.
The case that arises is a trigger that, when a row is deleted, sets to NULL the references to it
that the registry declares with `reference`: the kernel clears such a reference before it
removes the row, on delivery of the deletion alone and in any order with the other replica's own
clearing, and it moves references to a row it removes as one with another before removing it, so
the trigger then finds nothing left to write. For the same reason anything else such a trigger
does for the rows it matches, such as stamping a column that is not synced, happens only on the
replica where the application made the deletion. A trigger that deletes rows of a synced table
or sets a synced field in answer to a change is not supported.

Each call that writes, made with no transaction open, takes SQLite's write lock with its first
statement and so waits for another connection's write in the busy handler; made inside the
application's own transaction, it relies on that transaction having been begun with
`BEGIN IMMEDIATE`.

What replicas must converge to is stated twice, once to run and once to prove; see
[Verification](#verification).

Devices exchange changes through a server that stores encrypted batches and cannot read them: of
each it sees a library id, a device id, a key epoch, its exact size and an arrival time, and, once
files travel, the stored names of the files the batch claims, though not what the files are.
`fongo-sync-protocol` defines everything that crosses the wire, so a client and any server agree
by depending on it.

The protocol also defines how files travel beside the changes. A change names a file by its
content hash and size, as an ordinary blob value; the server stores the file under an HMAC of
that hash keyed from the library secret, as padded chunks each sealed under a key derived from the
secret and the hash, with each chunk's nonce derived from the chunk itself, so the same file
seals to the same bytes on every device of a library and different bytes never share a nonce. It
defines the routes to upload and read such files, to ask which a server holds, to claim them in
the same step as appending the changes that refer to them, and to retire them, with rules under
which a server deletes a file only once no change in the library can refer to it; the protocol's
documentation states the conditions and limits of that guarantee. It also defines removing a
device: the server then refuses that device and stops waiting for it, which does not exclude
anyone who holds the library secret. The storage adapter answers what a device needs of its own
state to follow these rules (see [Files](#files)); the client uploads files and downloads them,
those of automatic fields and any the application asks for.

Later versions of the protocol add to it without breaking the clients from this revision on. A
client ignores any field of a JSON answer it does not know, and reads a list written as `null`,
as some encoders write an empty one, as empty. A server names the versions it serves
in its capabilities: `protocol_version` is the newest, and `protocol_versions`, when present, lists
every one, as in `{"protocol_version": 2, "protocol_versions": [1, 2], ...}`; absent, `null` or
empty, it is `[protocol_version]`. A client goes on where its own version is served. Otherwise it
fails with `Error::NewerProtocol` where `protocol_version` and every listed version are above its
own, and in any other case with `Error::MalformedResponse`, as for
`{"protocol_version": 2, "protocol_versions": [0, 2]}` or
`{"protocol_version": 1, "protocol_versions": [2]}`. A request names no version, and is one of
version 1. Every error answer is a body `{"code": "...", "message": "..."}`, and a code added
after this revision comes with a `fallback` that the clients made before it know. The two codes
this revision adds carry one too, though every client that reads `fallback` knows them:
`{"code": "library_lapsed", "message": "...", "fallback": "not_entitled"}` (402: the library's
subscription lapsed past the read-only stage, and the server serves nothing of it until it is
renewed) and `{"code": "library_deleted", "message": "...", "fallback": "library_not_found"}`
(410: the server deleted its copy, answered on every route of the library; it never creates the
id again, refusing a create with `library_exists`). A client reads each field of the body on its
own, so that a `message` or `fallback` it cannot read loses no `code`, and acts on `code` where it
knows it, otherwise on `fallback` where it knows that; a body whose code and fallback it knows
neither of, or that it cannot read, is a refusal it does not know, never a malformed answer.

`fongo-sync-client` drives a `Replica` against such a server: `sync` reads what devices appended
after its cursor, refuses envelopes it cannot trust once a second read of each gave the same bytes,
so that an answer damaged on its way loses nothing, or once three syncs each read one three times
and never the same, the first two of which stop before it and fail, waits at one from a signer the
device list does not hold yet, stops at one a later version of the protocol may have written and
reports it, so that the application can ask for an update and nothing is skipped, applies the rest,
then seals and appends the outbox. It knows the library's recovery key, whose envelopes it refuses, from the
library's secret, never from the device list's flag, which only the server vouches for. It keeps the
devices' public keys in its tables and asks for the list again only for a signer it does not know,
also after a restart. `step_past` lets an application give up one such envelope that no build
will read, on the user's say. A sync refuses, before reading or writing anything, a database whose
capture is suspended or whose kernel tables are missing or of another layout. Each sync also
checks that the server still holds the log it read and wrote: it reads the envelope at its cursor
again and compares it with a digest it kept, or sends the digest to a server that states it compares
it itself (`read_have`), looks for each envelope it appended at the place the server named, and
takes an append answered at a position it has read for reuse once the envelope read back there is
another. Reading the envelope at the cursor costs its bytes in every sync, up to the server's
largest envelope, and one page read more where the new envelopes fill whole pages; a pull stopped at
a later version's envelope reads two envelopes where it read one, which is a page more only where
the server's pages hold one. A server that states `read_have` spares all of that: a sync with
nothing new then reads a page of three bytes. A suspect answer to an append costs one read. A log
rolled back, restored from a backup, rewritten at the cursor or missing an acknowledged envelope
fails one of these; the sync stores a `LogFault` naming the cause and stops, and every sync after
it, on any connection, fails with it before reaching the server, applying, sealing and settling
nothing, until the application resolves it. A server must never change bytes it has served at a
position, not even to repair damaged storage, as it cannot know that no device has read past them:
a device stopped at damaged bytes reads what is put there later as any envelope, and one that read
past them reports other bytes at its cursor as a rewrite. `resend_all` puts everything the device
holds in its outbox again, which entities are one included, and reads the log from its start, so
that once it has synced the server's log again holds every change the device had, and a new
device, of its version or an older one later upgraded to it, shows its rows, but for rows the
device holds back for a clash and values it kept as its own on resuming; applying a change twice
changes nothing. Near the library's storage limit the server refuses part of it, and each sync
fails with that refusal, losing nothing, until it has room. The device can instead be rebuilt from
the server, once its syncs and transfers are stopped, or left stopped. A sync still running then
fails and writes nothing into the rebuilt database. After a rebuild, sync again once requests in
flight have ended: an append that lands later may name a file, sent without its claim, that another
device has retired. A sync of this device that reads the log as far as that append claims the file.
Without that claim before the server's wait, which began at the retirement, is over, the server
deletes the file.

<a id="limits"></a>A row whose pending write holds a change that alone
seals to an envelope larger than the server's largest, such as a very long text value, is held
back whole by every collect: none of that row's write is put in the outbox, so other devices see
none of it, rows naming a new row held so wait with it, keeping what the application wrote to
them as the held row keeps its own, and everything else is sent. The sync
succeeds and names the row and field in `SyncReport::applied.too_large`. The size includes
the collection and field names, a reference as its sixteen-byte global id, and the envelope
itself. Even a creation or removal (`$deleted`) can exceed a small limit. Once the write fits,
whether the application shortens a value or the server raises its limit, the next collect takes
the row whole. The sync records the server's limit in
the database as it begins (`Replica::record_max_envelope`), so every later collect there, by any
replica, the application's own install, resume, suspend and declarations included, holds rows
back by it; a replica can also be given a limit of its own (`Replica::with_max_envelope`), and
the smaller counts. Meanwhile an edit from elsewhere to another field of the row is shown in it,
and the row keeps the application's write. Declaring such a row the same as another is refused
(`Refusal::TooLarge`) until the value is shortened, and a merge by identity from elsewhere that
would give the row up waits, reported in `Applied::held`, until it is. A delete of the row's
record from elsewhere waits too, reported in `Applied::held`, with the row and the write it holds
back left as they are. Once the write fits, the delete removes the row.

An upgrade that declares a field over an existing column or groups fields into a set respects
the same limit. If a value or a whole set is too large, the row waits, including the other
values the upgrade found and any local edit still to collect. The row's image keeps the clocks
of the pending values across opens. A later edit replaces the pending value of the field or
set it changes. Untouched values keep their original clocks, so shortening one field cannot
make another field found at upgrade outrank a newer edit from elsewhere. With
`Resume::Baseline`, a pending upgrade alone does not count as a captured edit. A value kept
local while the upgrade waits stays local when the original value is sent. Earlier builds
could already have put an oversized change in the outbox. Upgrading leaves it there.

A row of a natural collection moved to another key is
two rows to the kernel: the removal at the old key is sent, and only the row at the new key is
held. While any row is held the device has a write it has not sent, so it never settles: no file
retired anywhere in the library is deleted, and `may_drop` answers no on that device, until the
write fits.

Before any sync has recorded a limit, a collect knows only the replica's own, none by default:
a first install over rows already in the tables, or any collect made before the first sync,
collects a long value into the outbox. Such a change, one an earlier build adopted during a
registry upgrade, one collected before the server lowered its limit, and one put in the outbox
again by `resend_all` after the server lowered it, or by a move to a library on a server that
takes shorter envelopes (a value
of this device's or one it received, sent while the limit was higher), stops the device from
sending: every sync fails with `ChangeTooLarge`, naming the
collection, field, entity and local row, and goes on applying what it receives. It cannot be
taken back to wait in its row, because collecting made it this replica's own: merged into what
the replica holds and shows, and named by rows collected after it, so the replica would hold a
change nobody else is sent, which a resend would send again. It gives way once a later write of
its field replaces it, made here or on a device that can send, so the application asks the user
to shorten the value. In a minted collection it also gives way once its row is deleted, so a long
value of a row deleted long ago stops nothing; in a natural one, once the deleted row is made
again with a value that fits. The value of a `Max` field gives way to a greater one that fits, a
shorter one that sorts after it, say, and in a minted collection to its row's deletion; a smaller
value or NULL written in its place is put back to the long one, and nothing says so. Two do not
give way: a natural key that is itself too long, and a value of a row gone with its owner where the
device that deleted the owner had never received the row. (One that had received it deletes the row
too, and the value gives way to that.) Only uninstalling the kernel from the database and
installing again, which takes the rows as found rather than as edits, clears those; a long key
still in its row is shortened first. To avoid it at a first
install, an application reads the limit the server states before it first installs
(`fongo_sync_client::max_envelope`, which needs no sign-in) and gives it to the replica it first
installs with (`Replica::with_max_envelope`). That install records the limit in the database
where none is recorded yet, so the application's later opens, with replicas given no limit,
hold the row back too until the first sync records the server's.
The client also keeps a fingerprint of the log it has read, a hash chained over every envelope in
order, which two devices can compare at one position to find a server showing them different logs
(it differs too, on one log, once one of them has refused an envelope that never came twice alike);
nothing in this stage compares them by itself or acts on a difference, and a rollback to a point at
or after everything a device read and wrote, a rewrite behind its cursor, or a server withholding
the newest envelopes, is not detected. Credentials stay with the application; the client stores only
its cursor, the digest of the envelope there and the fingerprint, the envelope it is sending, where
its recent envelopes landed and where its pull stopped, a fault it found, the conflicts no sync has
returned yet, and, for files, what is to upload and download, files appended without their claims,
contents to retire, and the contents its state refers to with when it last asked the server about
each, in tables of its own, which record their own layout.
A device makes its credentials and stores them before creating or joining a library, so that a
create or join whose response is lost can be repeated with the same result; each registers the
device's wrap key and a membership proof, which shows the library's other devices that whoever
registered it held the library secret.
A server may require an entitlement to create a library: the application makes and stores the
credentials with a flag of its own saying the creation is pending, obtains a token for their
library id, and passes it to `create_library_with_entitlement`, which never stores or reports it;
a repeat after a lost response succeeds whatever the token, and the flag is cleared once it does,
as a create made with stored credentials outside a pending creation could quietly make a deleted
library again. `fongo-sync-app` keeps all that: `Library::prepare_create` stores the credentials
and answers the library id to get a token for, the same one when asked again after a restart or a
lost response, and `Library::create` with that token makes the library.
`Error::standing` says what a refusal means for the device: removed, not a member,
no such library, lapsed, deleted, not entitled, full, over its file allowance or at the device limit, each with
what to tell the user and do. A library that is not entitled is read-only: its syncs still
receive, and the device's own edits wait in its outbox until a renewed entitlement lets the next
sync send them. Where the server offers files, `library_status` reads whether the library is
entitled and `present_entitlement` hands the server a renewed token; there `Library::sync` asks for
the status rather than send a refused envelope again while this `Library` is open, and
`sync_stored_if_due` after a restart too, so a check on a lapsed library costs a few small requests.
A device moves to another library, as when the server deleted this one, with `move_to_library`,
after creating or joining that library and before switching to its credentials, ideally in the
transaction that records the switch: it keeps its replica, entity ids, node and clock, puts
everything it holds in its outbox again, drops its record of the old library and refuses every
later sync and transfer of it, so that rows the devices shared arrive once from each and the merge
keeps one copy, and the outbox goes to the new library alone. The new library's first sync reads
its log from the start, its next transfers walk the state's references into its queues, and the
device never retires a file there, its state holding changes from outside that log. What the device
does not hold cannot move, so `check_move` looks first, and `move_to_library` takes its answer.

Leaving a library, moving from it and removing this device from it are refused, with nothing
changed here or on the server, while something would be lost: `Error::WouldLose`, or
`MembershipError::WouldLose` from `Library::leave`, `remake`, `follow`, `remove_this_device`,
`start_remake_link` and `poll_link`. It counts the rows with `changes` not sent or not yet written
here (a move takes those along, and counts only a row waiting for a value longer than the connection
stores), the `files` this device does not hold, or, as it
leaves, that the server does not have complete, and the envelopes `unread` in the log, at least
that many, as one page of it is looked at. Where the
server cannot say, as offline or once it removed the device, `unread` is `None`, or the call fails
with why (`MembershipError::NotChecked`); of a library the server deleted, only what is here can be
lost. `Library::leave`, which forgets the notices, counts in `notices` those not marked seen that
tell of a conflict or a refused envelope, or that the application told. What a newer version of the
application sent and this one cannot write counts among `changes`
as a device leaves only then, where `library_status` says that the library is not entitled, so that
its server may delete it, or where the server cannot say, as one that offers no files never can,
healthy or not: otherwise the server has it too.
Files count whatever the other devices hold, since nothing says that those are still in use. Sync,
upload and fetch, then call again. For a user who was told what would be lost and chose it, each has
a twin that does not look, its name ending in `_and_discard`. Between the look and the end of the
call, a row written here is still found, and a notice told once a leave has uninstalled is kept past
it. So is a file the application drops from its store by itself, until the store is asked once more
in the transaction that leaves or moves, while `remove_this_device` looks only once; a move refused
there has registered the new library, and called again goes to it. An envelope another device appends
to the old library is not found, nor a file dropped after the last look, so drop none until the call
returns. The client crate has the look alone as
`check_leave`, and as `check_leave_offline` for a device whose credentials are gone, which counts
the changes and what can be told of the files without the server.

`list_devices` lists the library's devices, and `remove_device` removes another, such as a lost
phone: the server refuses every request of the removed device, closes its
notification channel, which `channel_closed` says not to open again, and stops waiting for it
before deleting files, which a lost device left in the library would hold back for good. A device
that leaves goes with `remove_this_device`, which looks for what would be lost. The files it uploaded that nothing it sent names it
remembers in its own database but does not retire, since that record cannot rule out that the log of
a server restored from a backup comes to name one of them: they stay on the server, taking room,
until the server has a grace period after which it deletes files no device ever claimed. In
`fongo-sync-app` they are `Library::list_devices`, `Library::remove_device` and
`Library::remove_this_device`, which ask as the identity stored. The
removed device keeps what it had not sent, and sends it if it rejoins with its stored
credentials; the application tells the user that until then it will not arrive. To rejoin, the
application asks for the recovery code, checks that `Credentials::for_recovery_code` reads it as one
of the stored credentials' library, calls `join_library_with` with the stored credentials, never
with those just made, and then `Scheduler::resume` for `Stop::DeviceRemoved`. The server restores
the device's own key, which needs a free place among the library's devices, and the next sync sends
the edits made meanwhile. That call touches no database, so the notices and the queues of files are
kept; a file those edits name may have been deleted from the server while the device was removed. On
a device that was not removed it changes nothing. `Library::leave` followed by `Library::join` is no
substitute: it makes a new device, whose rows duplicate the library's and whose unsent deletions are
lost. Removal is all
the protection there is, and the server provides it: the removed device still holds the library
secret, so it can add itself back, read what it obtains, and sign envelopes the others still
apply wherever the server places them. It protects the library only from someone who can neither
use the application on that device nor extract its stored secrets, so the application offers a
rejoin only behind the recovery code or the device's own lock, never by itself, and warns before
removing the last device, after which only the recovery code adds one. The protocol carries no
device names; an application keeps them in its own synced data.
Each device key is used by one database. A database restored from a backup, or copied to another
machine, must join the library again as a new device before it syncs, with new credentials from
the recovery code (`join_library`) or from another device (`Credentials::for_new_device` and
`add_device`), and the key it was restored under is removed once no database uses it. Under that
key the server takes it and the database it was taken from for one device, and the settled
position one of them reports can stand for changes only the other holds, so a file only the other
refers to can be deleted. The protocol carries no way to tell them apart. Stop its syncs and
transfers before restoring a backup into the live file: a sync still running then deletes no edit
made since from the outbox and moves the cursor past nothing the restored database has not read. A
sync that receives a
change this database's node wrote and this database did not reports it in `applied.shared`, as a
`SharedNode` that is `here`: the sign of such a copy, though not every copy shows it.
Each sync reports how far this device's clock is from the server's, `SyncReport::clock_offset`,
read from the `Date` header of the server's answer, and the change it received stamped furthest
ahead of this device's clock, `SyncReport::ahead`, with the device that sent it; `clock_offset`
reads the first without a sync, as where the clock is too far off for the server to take any
signed request. Nothing is held back or refused for either: a device whose clock runs ahead
stamps its edits ahead, and they win over later edits made elsewhere until real time catches up,
so the application warns the user. A change stamped one millisecond short of the last the clock
holds, with its counter full, carries every device that receives it into that last millisecond:
there a device's edits no longer move past what it has received, so an edit can lose to one it
followed, and a device whose clock has issued all 2^32 readings there stamps each further edit
with the last, so that the greater value wins between its own edits. Writing and syncing go on,
and the replicas converge. `SyncReport::ahead` reports the change and then the edits of the devices it carried along, each
the furthest ahead by a millisecond, so it may name a device whose clock is right.
`sync_with` takes an `Apply` that applies each batch in the client's transaction, so what an
application derives from the rows an apply touched is committed with them and the cursor, and that
is called once a pull has read the whole log, before the outbox is sent.
`sync` keeps the conflicts each apply finds, in that apply's transaction, until a sync returns
`Ok` and reports them, so a sync whose send fails loses none; `sync_with` keeps them so only when
`Apply::keeps_conflicts` says to, and otherwise leaves them to the application, which has each
apply's in `Apply::apply`.

If reading saved conflicts fails, the client leaves the backlog in place.
A saved winner flag outside 0 or 1, a nonpositive batch ID or a batch ID
greater than the row's ID indicates corrupt data. A sync can discover this
after sending local edits. Once the database is repaired, retry sync to
recover the reports. The client tracks acknowledged uploads separately.

A sync shares the database with other writers: local writes are collected in bounded steps
before each apply, each apply takes a bounded number of changes in whole envelopes, each envelope
sent holds a bounded number, and once a sync has held SQLite's write lock for a while it leaves it
free long enough for a writer waiting in SQLite's busy handler to take it. `Apply::collect` runs
each step of collecting in the client's transaction, as `Apply::apply` runs each apply, and is told
what the step wrote; `Apply::between`, called in each gap between transactions, lets an
application send its own writers through, and `Apply::pace` sets the bounds.
An upload or a download leaves the lock free in the same way, at the default pace, between files.
Syncs may also run at once on several connections to one database: each seals and records what
it sends in one transaction, so no two seal the same changes, and none erases what another
recorded as being sent or where another's pull stopped. One that comes to send while another's
envelope is in flight sends nothing and says so in its report, and should be run again soon. Where
one gives up an envelope that never came twice alike and another reads it whole, the one that stores
its cursor first stands, and the other fails with `Error::ResolvedMeanwhile`: run it again. One
that starts while another's envelope is in flight cannot tell it from one a crash left, and
appends the same bytes again.

Not yet here: a server to run. `fongo-sync-http` carries the client's requests over HTTP, and
`fongo-sync-testkit` serves the protocol, in memory or on a loopback port, for tests only.
[docs/self-hosting.md](docs/self-hosting.md) says what a server has to do and store, for someone
who wants to build one, and where the contract is still unclear; `fongo_sync_testkit::conformance`
checks a server against it, as far as its answers can show.

When several windows or a background service use the same database, give each opener the
same `Config::state_dir`. Clones of a `Library` already share a turn. Independent opens use
the sync lock in that directory. `Library::sync_stored` takes the lock before reading the
device identity and holds it through any unfinished move and the last sync round. If another
opener holds the lock, the call returns `SyncError::Busy` without reading the identity or
contacting the server. The scheduler counts this as no attempt: it neither backs off nor saves
anything, and the next automatic sync is due a few seconds later.

The scheduler and identity store reserve temporary names of the form
`.schedule.json.<pid>.<counter>` and `.identity.<pid>.<counter>` in the state
directory. Both numbers use decimal digits without leading zeros. Writers
skip occupied names. Cleanup of interrupted writes leaves other names alone.
On Unix, `IdentityFile` opens the state directory before removing either
identity and syncs the directory before cleaning up keychain items. If the
directory sync fails, retry removal even if the file has already disappeared.
If removal reports an error while sync is installed, `Library::leave` keeps
the sync tables and tries to restore the loaded identity when a fresh read
confirms it is missing. With a locked keychain, `IdentityFile` can restore
a missing reference file without reading the secrets. Restoration can itself
fail if the storage problem persists.

Without a keychain, `IdentityFile` keeps the device's secrets in its file,
behind the file's permissions alone. A create, join or move that stores them
there leaves an unread `Told::SecretsInFile` notice, also where the app gave
no keychain and nothing failed. An app that chose the file marks the notice
seen, and it stays seen until the device leaves the library. In an app that
gave a keychain, the notice means that the keychain refused the secrets, was
not there or did not answer in time. Tell the user, and call
`IdentityFile::move_to_keychain` at each start. The notice stays once the
secrets have moved. `IdentityFile::secrets_in_file` says where they are now.

If a build without a keychain saves the same identity in the file, the
previous keychain item stays tracked. After removal or replacement, a
build with access to that keychain can use `IdentityFile::keychain_items_left`
and `IdentityFile::remove_keychain_items_left` to finish cleanup. If the
cleanup list cannot record a known item, the store returns an I/O error
before replacing or removing its identity file. The same applies when a
filesystem error prevents reading that file. Fix the I/O problem and retry.
Explicit removal still works for files that can be read but cannot be decoded.

Before `Library::prepare_create`, `Library::create` or `Library::join` stores
an attempt or contacts the server, it calls `Hooks::check_schema` in a read transaction. A refusal
returns `MembershipError::Schema` and preserves any previous attempt. For
a hosted create, the app also checks before starting a link and before
requesting an entitlement. If the schema changes while approval is pending,
a compatible app can resume from the saved grant with `Library::poll_link`.

Installation repeats the check under the write lock. If the server has
already registered the device and this check fails, the app returns
`MembershipError::Install` with `Problem::Hook`. Retry the same operation
from a compatible build to reuse the saved identity.

With sync installed, `Library::leave` checks both the kernel and client
table layouts before touching the credential store. A newer client layout
returns `MembershipError::Client` with `NewerClientTables`. The app checks
again in the transaction that removes the tables. If another process
upgraded either layout during credential removal by `Library::leave_and_discard`,
the tables stay intact and the app tries to restore the identity.

If a locked keychain prevents `Library::leave_and_discard` from loading the identity,
the app checks that SQLite can take the lock needed to remove the sync tables
before deleting the identity file. If the database is already busy and the
wait times out, the file stays in place. The app releases this lock before
calling the credential store. If the read confirming removal fails
or SQLite cannot remove the sync tables,
`IdentityFile` tries to restore the file that points to the keychain item.
It defers keychain cleanup until the database commit succeeds. Custom
stores can implement `CredentialStore::remove_unloaded` for similar recovery.
By default they remove the identity without restoring it. This is for
`Library::leave_and_discard`: where the identity cannot be loaded `Library::leave`
cannot ask what would be lost, and changes nothing. `Library::leave` removes the
sync tables first, in the transaction that finds nothing left to send, and the
identity after them. If the process stops partway through either, call it again;
where the identity is gone and the tables are not, `Library::leave` finishes
only if it finds nothing here that would be lost: no edit that waits to be sent,
no row or file that this device may be the last to hold, and no notice unseen of a conflict, of a
refused envelope or of the application's own.

The app checks the registry, client table layout and `Hooks::check_schema`
in one read transaction before registering a destination for a remake or
follow, and before finishing an interrupted move. The read transaction
ends before the server request. A schema hook failure returns
`MembershipError::Move` with `Error::Application`.
If a newer app added a field this version lacks or upgraded
the client tables beyond this version, update the app before retrying.
A newer client layout returns `MembershipError::Move` with `NewerClientTables`.
A hosted remake checks again after approval, before requesting an entitlement,
and looks again for what would be lost before it registers the library.
The move transaction repeats these checks under the write lock in case the database changed during
registration. A destination already registered stays saved alongside the current
identity so an updated app can finish the move without creating another library.

Moves also require active change capture. If a check reports
`MembershipError::Kernel(Error::Suspended)`, finish any schema migration first.
For interrupted capture or a missing trigger, call `Library::settle` to resume
capture and collect edits, then retry the move. A hosted remake that already
stored its approval can continue with `Library::poll_link` in the same process.

If the old library refuses sync and the credential store cannot check for a
pending move, `Library::sync_stored` reports `SyncError::Identity`. Automatic
sync retries after backoff. If the store confirms there is no matching registered
destination, the original refusal applies. It applies too where the move stopped
before the database moved and the server does not say that it deleted the old
library: the device may have synced since the move looked for what it would lose,
so `Library::remake` or `Library::follow`, called again, looks again. `Library::link_status` reports a store
error when it cannot check the destination, since a hosted approval may be waiting
there. A custom `CredentialStore` should return `Ok(None)` for an absent destination
and an error for a temporary read failure.

A stored sync can finish a move and then fail on its first request to the new
library. Use `Library::sync_stored_with_switch` to learn the destination even
when there is no successful `Synced` report. The callback runs under the sync
lock after the store confirms the switch and before syncing the destination.
On restart, read the active identity from the store. A later sync of an already
switched library does not repeat the callback.

Use `library.found_for(identity.credentials.library_id()).await?` to show
the active library's sync status. The database keeps one successful round.
Until the destination succeeds, `library.found().await?` can still describe
the source. The filtered lookup returns `None` for a different library,
a report saved without an ID by an older build, or no report.

For automatic sync with a stored identity, `library.sync_stored_if_due`
handles the switch and schedules another check when a round limit leaves
work pending. The job remembers the scheduler's library when it starts.
If another window moves the library while the job opens the database,
checks pending edits, waits for its turn or loads the saved identity, the job returns
`SyncError::Identity` with `MembershipError::LibraryChanged`. This includes
a switch detected in the shared schedule while the stored identity still
names the old library. When the lookup finishes, the job checks the
schedule in memory and on disk before contacting the server. If the
library changed, the job reports `LibraryChanged` even when the old lookup
failed or found no identity. A stop or
retry on the new library belongs to its own jobs. The same error applies
if the device leaves and rejoins the same library between the pending
write check and the start of sync. The scheduler detects the new
local replica even when there are no pending edits. In either case the
queued job makes no server requests and leaves the schedule unchanged.
Reload the active identity and select its scheduler and server before
checking again.

If the user turns off automatic sync while `sync_stored_if_due` waits
for the library turn, the queued job returns `IfDue::Off` without contacting
the server or counting an attempt. The same applies if a leave finishes
uninstalling sync while the job waits. If an automatic check finds that
sync was uninstalled while reading pending writes or taking its starting
write count, it skips the callback and reports `Status::Off`. A schedule
preview that finds the tables gone returns `None`. A missing identity while sync is
still installed remains an error. If a stop or retry delay now prevents
the queued job from starting, it returns `IfDue::NotDue` with the reason
and the next allowed check time, if any. If the clock moved back while the
job waited, a retry or renewal check recorded in the future counts from
the time the job notices the correction. The scheduler saves that time so
reopening at the reported deadline does not start another wait. A sync
already underway can finish.

If you supply your own callback to the scheduler, pass the
switch to the running scheduler so the destination keeps its own retry
delay or stop, including if the sync is cancelled.

```rust
let result = scheduler
    .sync_if_due_with_run(&mut conn, library.replica(), async |_, run| {
        library
            .sync_stored_with_switch(&server, &store, now, &mut apply, |id| run.switched_to(id))
            .await
    })
    .await;
```

For a manual sync, use the same callback with the run from `Scheduler::begin`
and pass the result to `Run::end_with_collection` or `Run::end`. In both
cases the run handles the schedule change. Calling `Scheduler::anew` again can erase the destination’s refusal.
A successful switch leaves an opening sync due because the new library may
use another server. A schedule already started by another process takes precedence.
After `Run::switched_to`, calling `Scheduler::stop` or `Scheduler::forget` saves
the decision for the destination immediately, even while its first sync runs.
Resuming a stop from the previous library has no effect on the destination.

While a library waits for renewal, automatic sync checks again every
`SchedulePolicy::interval`. If that check loses its connection, the scheduler
keeps the renewal status and waits another interval before checking again,
even if the clock moves back during the check or the app restarts.
If another process already scheduled a retry after the clock changed,
an older check that times out before that retry leaves its deadline in place.
The same applies to a manual sync that loses its connection before the deadline.
A successful sync clears the stop.
If two processes check the same lapse and one clears it, a delayed renewal
refusal, timeout or cancellation of the other check leaves the successful
schedule intact. A new attempt that fails still triggers backoff. A separate
refusal such as device removal still stops automatic sync. If overlapping
checks report both a subscription lapse and device removal, the device stays
removed regardless of which process saves its result first. A lapse cleared
by another process cannot mask a device removal reported by a running sync.
An update warning applies only to the refused app version. If two versions
share the same schedule, a successful sync on the other version leaves the
warning in place. When syncs overlap, the other version keeps its write
mark, completion time and retry deadline regardless of which result is
saved first. A settings change alone does not count as an overlapping
sync. A successful manual sync on
the refused version can clear its warning. A stop that
survives an update, such as device removal, takes precedence over that
warning when syncs overlap, a manual retry fails, or the running scheduler
reads a damaged schedule. A successful manual sync can still clear a stop
recorded before it began. When a newer stop takes precedence, the scheduler
preserves its saved write count and timing. Pass sync results to `Run::end` or `Run::end_with_collection`
for this behavior. An explicit `Scheduler::stop` reports a new
refusal outside a sync and replaces the previous reason.

On Unix the scheduler syncs the state directory after replacing the schedule
file. If that step fails, the new file can already be visible while health
reports `FileState::NotWritten`. The setting still applies in memory. Calling
`Scheduler::set_automatic` again with the same value retries the save, as
does the next automatic sync check. Explicitly saving the setting also
repairs a partial schedule. If the schedule file has disappeared, calling
`set_automatic(false)` again recreates it so automatic sync remains off
after a restart.

When a window and a background service share a schedule, both should use the same
state directory. A window can call `Scheduler::schedule` to preview the next sync using
the settings and write count saved by the service. This leaves pending notifications
and the schedule file untouched. `Scheduler::sync_if_due` applies the saved changes
to the running scheduler and its health stream. If the scheduler cannot read the
automatic sync setting, it pauses automatic runs and reports `FileState::Unreadable`.
The next save, as after a sync the user asks for, replaces the damaged file and ends the
pause. It records the setting the scheduler last knew or can still read in the file, and
otherwise on, as with no file: a pause is never saved as the user's choice.
If an I/O error prevents reading the file, the scheduler also refuses to
replace it. A preference save or forget returns the read error kind.
When access returns, the scheduler checks the file before retrying a
pending write. If the bytes match the last known schedule, the pending
change still applies. If another process recorded a sync for the same
library while the scheduler could not read or replace the file, the
scheduler keeps the new result and retries a request to turn automatic
sync off. Turning sync back on locally or forgetting the schedule
clears this pending preference. A newly learned refusal also survives
a concurrent sync if the saved schedule has no active stop or the new
refusal takes precedence. Reading a damaged schedule in the meantime
does not discard the unsaved refusal. Once the file is repaired, the
scheduler can save the refusal alongside the other process’s result.
A reset or explicit resume on disk supersedes the pending refusal.
Before the first sync, turning automatic sync on in another process
leaves an unsaved stop in place, even if the device could not create
its first schedule file.

If the user turned automatic sync off before the
first successful read, the scheduler keeps that choice when it loads an
intact schedule for the same library. The next automatic check saves
the preference alongside any recovered stop or retry deadline. A
pending request to enable sync cannot override a saved opt-out in
this case. The scheduler also keeps a stop learned before that first
read if the file has no active stop or the new refusal takes precedence.
An update warning learned before that read preserves the saved retry
deadline for other versions.
For example, a device removal overrides a subscription lapse or update
warning while preserving the saved write count.
If the first readable schedule is damaged, the scheduler keeps the manual
sync result in memory until it can compare it with an intact schedule.
If the damaged file names the library and has a valid generation, the
scheduler uses that generation to distinguish a repaired reset marker
from a later reset. A later reset supersedes the pending result even
when the other process’s clock is behind.
An unreadable setting pauses automatic sync during repair. That pause
does not override the setting in the repaired file.

If a manual sync failed before the first successful read, the retry
delay runs from that failure. Earlier saved failures count toward
backoff unless a local success or reset broke the streak. A standing
stop, a forgotten schedule or a sync result with a later end time on
disk takes precedence over the pending failure.
A successful manual sync replaces an older saved result with its own
write count and completion time. A standing stop or a forgotten schedule
still takes precedence. If the saved result has the same end time as the
success, the scheduler keeps the saved result.
A newly discovered schedule from a newer build or
a different library remains protected.
Restoring the previous file lets the scheduler pick up pending notifications again.
If a newer schedule names the same library but has a damaged write counter,
the running scheduler still respects a readable stop or retry delay. A negative
write count or a database node ID other than 32 hexadecimal digits makes the
schedule partial. When present, the generations of the last success, stop,
reset and forget must each be between one and the file’s generation, inclusive.
An invalid generation also makes the schedule partial. A partial file
cannot re-enable automatic sync or clear a stop in that running scheduler.
If a window sees another process switch libraries, it leaves the joined library’s
schedule alone even if an unrelated field is unreadable. Calling `Scheduler::anew`
with the joined library’s ID picks up its saved settings and any recorded stop.
A malformed library ID pauses automatic sync until the schedule is repaired or
replaced. Older schedules that omit the ID still work.

After `Scheduler::resume`, `Scheduler::forget` or a fresh start with
`Scheduler::anew`, earlier runs can finish without changing the new schedule. A reset
generation stays in the schedule file across later writes so that a delayed failure
in one process cannot undo a successful sync in the other.
Resuming after a refusal preserves a pending opt-out. The optional
`forget_generation` field identifies a forget even after a later resume
and sync, so the scheduler can discard the earlier preference. A forget
must be newer than the schedule seen when the user opted out. Restoring
an older backup cannot cancel that pending request. Older writers can
omit this field. If the forget itself is no longer visible
and its generation is missing, a pending opt-out stays in effect.

When two processes overlap, the schedule also records the generation of
the last successful sync in the optional `success_generation` field.
A transient failure or cancellation from a run begun before that success
leaves the saved schedule intact, including any subsequent retry. If a
new attempt has already failed after that success, a late success from
the earlier run also preserves the retry deadline. Without an intervening
success, a successful run still clears an overlapping failure. Device
removal still stops automatic sync.
Older writers can omit this field, so this protection depends on the writer
recording the success and later writers preserving it.

A running scheduler keeps the first edit’s deadline when another process changes
the automatic sync setting. If a sync finishes elsewhere while the scheduler checks
for local edits, it checks again from the updated write count. A write dated ahead
of the clock starts its settling period when first observed, even if the clock
catches up during that period. The scheduler uses the write count to time
new edits separately, even if an older edit still has a later timestamp
or the edit with the latest timestamp gets overwritten. The first edit still sets the
maximum wait. Time waiting for the schedule lock counts
toward settling. The scheduler uses the current time after the wait to
check deadlines and preserves retry delays recorded during the wait.

If `Scheduler::sync_if_due` sees a saved write count ahead of the database
on the same node, it discards that mark, even when there are no pending
edits. This keeps edits after a database restore due when their count
reaches the old mark again. When the write count drops below the count
of edits already waiting, or the database node changes, the scheduler
recalculates deadlines from the current edits. A `Scheduler::schedule`
preview leaves the file unchanged.

After a successful automatic sync the scheduler checks whether collection
examined all edits through the starting count. If so, it saves that count
as the optional `started.examined` field in the layout-one schedule and
uses SQLite’s own collection progress to exclude old edits. This lets a
restored database reuse the same count for new edits before the next check.
Cancelling `Library::sync_stored_if_due` while it waits for the library turn
counts as no attempt. The next check can still run immediately. Cancelling
an automatic sync while its callback is running counts as a failure.
Once the callback succeeds, cancelling the collection check still
records success and keeps the starting mark without collection confirmation.
For a manual sync, call `run.end_with_collection(&result, conn, replica).await`
with the connection and replica used to begin the run. Once polled, this
records the outcome even if cancelled during the check. Calling
`run.confirm_collection` separately leaves the outcome unknown until
`run.end` is polled. With older schedules, an unsuccessful check or
a sync that skipped collection, the saved count
alone cannot distinguish reused numbers. Call `Scheduler::notified` after
restoring a backup to request a sync.

An app can call `Library::settle` while offline and check `Library::notices` for rows held
back because a value exceeds the last known server limit or contains invalid text. Each
collection step saves these warnings in the same transaction as its outbox changes.
If a later network request fails, the warnings remain. Marking one seen keeps it seen
until the warning changes.

To bound the work while other connections write, `Library::settle` counts pending
rows before collecting. It defers the count while it resumes capture or upgrades
an older layout. Other count failures reach the caller before that step runs app
hooks. For example, if the count detects a field added by a newer app version,
the caller gets `Problem::NewerApplication` even if its hooks need the old schema.

When opening a synced database or preparing a sync, the app checks the stored
registry under the write lock before calling `Hooks::before`. If a newer app added
a field this version lacks, automatic sync stops with `Stop::NeedsUpdate`, even
when capture is suspended. This keeps a hook that uses the old schema from
obscuring the upgrade. Open, settle and sync preparation also call
`fongo_sync_client::check_client_layout` in the same transaction before hooks
or collection, even for edits without files. A newer client layout leaves local
edits pending and stops automatic sync with `Stop::NeedsUpdate`. Without pending
migrations, open reports `Problem::Files` in `Opened::problem` and the library
remains available. With a migration waiting, open returns `OpenError::CannotPause`
before suspending capture or running the migration. Absent client tables and
older supported layouts proceed to the usual sync. SQLite integrations can
use `Replica::installed` for the registry check. The standalone `installed` function only checks the kernel layout.

Collection takes edits out of the scheduler’s local write count. If the app collects
edits offline and wants to send them as soon as it reconnects, call
`library.settle_and_notify(&scheduler).await` and check `scheduler.sync_if_due` with
the same scheduler when online. Each step that commits new outbox changes signals
that scheduler, even if a later step fails. This makes no network requests and
respects the automatic sync setting, stops and retry delays. The signal is in memory.
A fresh scheduler already checks for work on open. Plain `Library::settle` leaves
delivery to the next scheduled or manual sync.

When `Library::sync` prepares a round, it records the file changes from
`Round::prepared` with `note_files` in the same transaction as the edits.
Automatic downloads, newly named files and retirement candidates stay recorded
even if the first network request fails. If a queue write fails, the preparation
rolls back and the next sync can retry it. The client report covers the subsequent
exchange.

`Library::open` checks whether sync is installed after the application
checks for pending migrations. If another connection enabled sync during
that check, open can install the current registry even when the schema
is already up to date. Before installing or collecting on an ordinary
synced open, it repeats `Migrations::pending` under SQLite’s write lock.
A schema error here returns `OpenError::Migrations`. If a migration has
become necessary, open returns `OpenError::Busy` so a retry can take the
migration locks first. If sync was removed before the opening step acquired
the write lock, `Opened::synced` is false.

Before a migration, each step that resumes capture or collects edits
rechecks `Migrations::pending` under SQLite’s write lock. This also works
without a state directory. If another opener has already migrated, the
remaining preparation steps stop. A schema error leaves earlier committed
steps intact and stops the open before the current step runs its hooks.

Each preparation step commits its collected edits and hook writes together.
The final collection, suspension of capture, schema changes and resumption
of capture share one later transaction. If the migration fails, that
transaction rolls back and the earlier edits stay queued. If the app stops
during commit, reopen with `Library::open` to check what remains. Record
the schema version inside `Migrations::run` and read it in
`Migrations::pending`. Replaying the original edits can duplicate them.

With a state directory and a pending migration, `Library::open` takes `sync.lock` and then
`transfers.lock` in `Config::state_dir` before collecting edits. It holds
both through the migration transaction. After acquiring both locks it
rechecks the schema before collecting edits, so an older build can reject
an upgrade that completed since its first check. If an active sync, membership
change or attachment transfer holds either lock, open checks once more
whether a migration is pending. If another opener already finished it,
the open proceeds normally with `Opened::migrated` false. If work remains,
open returns `OpenError::Busy` even while SQLite is free. Retry the open
after the operation finishes.
`OpenError::Lock` means a lock file could not be opened or locked. An open
with no pending migration takes neither lock. If a sync lost a reply,
retry sync after the migration to reconcile the saved request with the
server before sending later edits.

After sync is uninstalled, `Library::settle` can return without taking
SQLite’s write lock. If a step finds that another connection uninstalled
sync between steps, the result counts the steps and rows already committed
and sets `Settled::more` to false.

If a writer blocks sync preparation, the app checks whether the kernel
tables are gone. A blocked rescan or purge checks whether the requested
library is still active. These checks return `SyncError::Off` when a read
confirms the disconnect. If SQLite blocks reads too, the app preserves the
busy error without waiting through another `Rounds::busy_timeout` for the
check. Sync still follows its configured retry policy.

`Library::open`, migration steps and `Library::settle` also record file changes
when the database has sync state for exactly one library. Each step checks the
library ID under the write lock, so a completed move redirects subsequent work.
Before looking up that ID, the app checks the client layout. If a newer layout
moved the membership table, the step rolls back with `Problem::Files` and
leaves the file edit pending. Rescans and purge steps also check the layout
before reading membership and report `SyncError::Client` with
`NewerClientTables` for a later layout.
A queue failure rolls back that step and reports `Problem::Files`. A migration
cannot proceed past a pending file edit that still fails to queue.
Before the first sync or with several library IDs in the database, these steps
leave the queues alone. In those cases an app that knows the destination can
call `note_files` from `Hooks::after`.

After the client finishes a round, the app library saves its remaining notices and
the status returned by `Library::found` together. If SQLite is busy, the library retries
that local transaction using `Rounds` without repeating the network requests. On
`SyncError::Report`, changes already sent or received remain committed, but the saved
status may be stale and the round's final notices may be missing. The next sync can
resume from the committed changes.

A scheduler can report `Status::Idle` after a successful sync while SQLite
still has rows waiting. Read `library.found_for(library_id).await?` after
a background sync or on reopen. Its `Found::waiting` counts entities still
held at the end of the last successful round, including those whose notices
were read.
`Some(0)` means that round left none waiting. Older builds saved no count
(`None`). Use the sync report for individual reasons. A failed round can
commit changes without updating this snapshot.

Check `Found::more` separately. Even with zero waiting rows, `Some(true)`
means the client needed another round to read or check the log. The app
runs it automatically by default. If interrupted, sync again to continue
from the saved cursor. `Found::sending_elsewhere == Some(true)` means
another sync had claimed the upload. Retry soon in case that sender
stopped. Both flags describe the saved round and are `None` for older
reports. Neither flag guarantees the device is up to date.

On a busy library, new log entries can arrive faster than a device reads
them. A background job can use `library.with_round_limit(1)` to release
the sync lock after one successful round. This returns a clone with the
same locks and pacer. The original handle still runs until the pull ends.
The limit applies per library during a move. It does not cap elapsed time,
busy retries or the work within a round.

```rust
let background = library.with_round_limit(1);
let outcome = background
    .sync_stored_if_due(&scheduler, &server, &store, now, &mut apply)
    .await?;
```

When `Synced::needs_another_round()` returns true, this helper schedules
another sync for the next check. It does not start a background task.
Allow time for another sender to finish if `sending_elsewhere` was set.
The notification is in memory. After a restart, the scheduler's opening
sync resumes from the saved cursor. Stops, backoff and the automatic sync
setting still apply. With a custom scheduler callback, call
`scheduler.notified()` yourself when another round is needed.

To try two app instances on one machine, run
`cargo test --locked -p fongo-sync-app --test membership two_apps_recover`.
The [tests](crates/app/tests/membership.rs) use a loopback HTTP server and separate
SQLite databases and identity files. One drops the reply to a successful append
and checks that retrying leaves the server log unchanged.

Another uses `server.cut_http_body(Endpoint::Read, 2, 17)` to return only the
first 17 bytes of the second page. The receiving app keeps the first page and
its own offline edit. Its cursor stays at the first page. After reopening,
both apps converge with one log entry per edit.

The third calls `Library::sync_stored_if_due` in fresh child processes.
With automatic sync enabled and no stop in effect, the opening sync after
an abrupt exit runs without a notification unless a saved retry delay applies.
The first app sends
a note while the second is offline. Both then add notes offline using the
same local ID for different notes on one shared book. The first app exits
before sending, restarts and exits after the server accepts its write but
before the client records the reply. On restart the first app reads back its
own upload and exits just before SQLite commits the acknowledgement.
The server repeats that entry.

The second app exits during the first page, during the second page and
after the pull commits. Each time, the test checks that remote notes, the
app’s receipts and the sync cursor commit together and the local edit stays
queued. The second app then sends its edit and exits just before SQLite
commits the acknowledgement from the server’s reply. After each interrupted
acknowledgement, the saved cursor, queued changes and exact bytes of the
pending upload must match their values before sending. Both apps recover
without sending those uploads again. Each must have one book with all three notes,
one receipt per remote note and an empty outbox. Retrying must leave the server
log unchanged.

Next, the first app exits after the server accepts a title change. The
second app syncs, then the first edits the same title again offline. On
restart, the first app reads back its original upload and exits just before
sending the revision. Only the revision should remain queued, with its
original clock. The server accepts the revision and drops the reply. A
fresh process with a notification one millisecond before the retry deadline
must leave the pending upload unchanged and make no requests. Another
process at the deadline recovers without a notification or a second upload.
The test checks that both apps end up with the revised
title, each edit reaches the server once and neither app reports a conflict.

The same two apps then edit the book’s title offline twice, reversing
the edit order in the second round. An exit during SQLite’s conflict
notice write must leave the original title, notice history and sync cursor
intact. An exit just after the pull commits must preserve the winning
title, the new notice and the advanced cursor together. In both cases
the local upload stays queued. The second app exits again after the
server accepts its edit and before the client records the reply. The test
checks that the same notice survives and both titles converge. A delayed
acknowledgement of the first conflict leaves the second one unread. Marking
the second notice seen survives another restart. Both the note and title
scenarios run in SQLite’s DELETE and WAL journal modes on one host.

For attachment transfers over loopback HTTP, run
`cargo test --locked -p fongo-sync-app --test purge two_apps_resume`.
The test drops a reply after storing the first upload chunk and another when
returning the second download chunk. Each app reopens its SQLite database
with a new HTTP client. On retry, `TestServer::cut_http_body` closes the connection
halfway through the last chunk while advertising its full length. The receiver
keeps the first chunk, retries immediately and checks the final contents using
an in-memory file store.
Physical devices and a deployed server are separate tests.

```
make check
```

`make check` runs the CI checks locally. It checks formatting, runs Clippy,
checks dependency licences and sources, runs the tests, builds the protocol
for WebAssembly and checks the Lean proofs and their agreement with the
Rust examples. It also runs `make doc`, which treats API documentation
warnings as errors. It needs
[cargo-nextest](https://nexte.st), which runs every test in a process of its own with all test
binaries at once, [cargo-deny](https://embarkstudios.github.io/cargo-deny/), and
[Lean](#verification) through `elan`. `make advisories` checks `Cargo.lock` against the
advisory database; it is not part of `make check`, since that database changes without this
repository changing. `make msrv` checks each crate with the oldest Rust its manifest declares,
1.94 or, for `fongo-sync-core` and `fongo-sync-protocol`, which build without sqlx, 1.88, and
needs those toolchains installed. Before a release, `make release-check` runs `make check`, both
of these and the speed suite.

## Files

A replica answers, from the changes it holds, what the protocol's rules for deleting files ask of
a device. The protocol's definition: a set of changes refers to a file when, for some field
marked as naming files and some collection and gid, the field's winner among the set's changes
to it is a reference to the file, whatever the row's liveness or group. A server names a file by
its content hash alone, so every answer is about a content hash: a content is referred to while
any value held names it, at any size.

- `Outbox::files` gives the files the changes of one outgoing batch set, the ids to claim with
  it: every reference in any field but those the database recorded as naming no file, so a
  field or collection the replica's registry does not declare is claimed too. It is a function
  of the changes and what the database recorded, so a batch sealed or sent again claims the
  same. It is the set to claim, not a list of files to upload: a device can claim a file it
  never held, named in a field or collection its registry does not declare or by a value that
  only looks like a reference, and each id claimed counts toward the server's limit on ids per
  request.
- `Replica::refers` says whether the replica's state may refer to each of a list of contents,
  and `Replica::files` lists every reference held in pages, each marked as named by a field this
  registry declares or only by data it cannot interpret; one content held at two sizes is
  listed twice, side by side. Both count any value held that is a file reference, in any
  collection and field. For a field this registry does not declare in a collection it knows,
  both the latest write and the greatest value count until the field is declared. Changes to
  a collection it lacks are held whole. So a replica whose
  registry predates a field marked as naming files never reports a content that field refers
  to as unreferred, as long as every field ever marked as naming files is marked so, merged by
  clock and outside any key in every version that writes it. Every operation that reads the
  registry, an install, resume, suspend, collect, apply, resend, purge or declaration, refuses
  one that marks a field a registry the database was installed under declared otherwise, or
  the reverse, since a plain field's references were sent with no claim on their files. An
  application installs its registry each time it opens the database, so that what the database
  records is what it uses.
  Rows held back and fields kept as this replica's own on resuming count too. A listing is not a snapshot: writes between its
  pages can keep it from naming a file referred to throughout, so it serves to show files and
  find candidates, never to decide that one may be retired; that is `refers`, asked while
  nothing is pending.
- Each file field is fetched either automatically, as soon as a reference to a file arrives
  (`Collection::file`), or only when the application asks (`Collection::file_fetched` with
  `Fetch::OnDemand`). `Replica::fetch_of` answers, for each content, `None` where `refers` says
  nothing refers to it, automatic where some automatic field, or a row held back in one, names
  it, and on demand otherwise, including data the registry cannot interpret. The mode is this
  device's behaviour, not merging: it is not recorded with the fields that name files, a later
  registry may change it, and it changes nothing that is claimed, referred to or retired.
  `Registry::fetch_modes` lists the modes, so a device can tell that they changed.
- `Replica::files_to_claim` names the files rows held back and fields kept as this replica's
  own show, which a device claims before it reports that it has settled; `Replica::settling`
  reads them with whether anything is pending from one state, and nothing that writes may run
  between that read and the report.
- `Applied::files`, and `Collected::files` of a step or of `collect_reported`,
  `install_reported`, `rescan` and `resume_reported`, say which files the operation made the state refer
  to, which of the files an automatic field names it made one name that none did before (to
  fetch: `automatic`), and which contents nothing refers to any more: candidates to retire,
  under the rule below, never a decision. Each also lists the values it collected into a file field that
  are not references.
- `Replica::nothing_pending` says whether the state is exactly what the replica has merged, with
  nothing of its own pending. A device retires only while it holds, and only with a `through`
  such that it has merged every envelope at or before it and nothing past it: never while an
  envelope of its own lies past one it has not merged, and never with a `through` at or above
  an envelope it skipped, refused or stepped past. The replica does not know where envelopes
  landed; the device that sends them does. If the device clock moves back
  past the last check of a retirement candidate, the next sync can check it
  again under the same rules. The daily interval resumes from that check.
  The first sync with file support builds an index on the last check time.
  Later syncs skip candidates still waiting for their next daily check.
- Deleting a row does not clear its file fields, which would change what is sent and merged: a
  deleted row refers to its file until the field is written. `Replica::purge_step` clears, in
  bounded steps, the file fields of minted entities deleted before a time the application
  chooses, as local writes sent like any other, and only where the clearing can never show.
  Natural collections are left alone, since a row made again at the same key is the same
  entity again; their deleted rows keep their files.

Values that may be file references are indexed in the kernel's tables, so each of these is a
few indexed lookups per file and a read of the rows held back, never a scan of the library.

The client moves files' bytes through two durable queues, filled by the envelopes it seals, by
the files each operation makes an automatic field name (`FileChanges::automatic`), by the files
a claim finds missing, by `fetch`, by `queue_missing_downloads`, by a walk of the state's references after an upgrade or a
change of fetch modes, and by the look each `upload` takes first at the contents the state
refers to. If a walk stops partway through, the next transfer with those fetch modes starts it
again, even if a transfer using the previous modes finished in the meantime.
Each `upload` and `download` records its fetch modes in its first database write,
before asking the server about file support. A failed request leaves any required
walk pending. Once a transfer records different modes, an older walk stops adding files.
A download already claimed can finish under the old modes, but that run takes no
further files while the new modes are in effect.

The client sends at most 1,000 file IDs per standalone query, claim or
retirement request, respecting smaller server limits. Each sync considers
up to four such lists of retirement candidates. Claims attached to an
outgoing batch still use the server’s limit for that batch.
The client ignores IDs outside the list it asked about when deciding which
local copies may go and which files a claim should queue for upload.
A device that knows of no file in the library reports the position it settled at, which the
server waits for before it deletes a retired file, only each time the log has grown by 100
envelopes, or with the first sync about a week after it first left a report out. One that was put
back to an earlier build for a while may not know of a file that build
read of, if the build kept no record of the file and none of its syncs since got through sending:
the server then keeps a retired file until that report, and deletes none early.

The look makes sure the server holds every such content the store holds, whoever
named it, so that a file another device named and could not upload, because it named it without
its bytes or was removed first, is not lost while this device holds it: the client asks the
server about each content the state refers to the run after an operation names it anew and then
once a day, in lists of at most `max_query_ids`, and queues for upload those the server lacks
that the store holds, leaving a file queued already to its own wait and refusal, and forgetting
one queued so once the store no longer holds it or the state no longer refers to it. A content
that neither the server nor the store holds, as after the server lost a file every device had let
go of, is reported once a look a day or more after the first still finds it so: the upload counts
it once in `parked`, and `file_status` says it waits to be uploaded and is not on the server, until
a look finds it on the server or in the store, when it goes up, or the state no longer refers to
it. Only a device that still holds the file can bring it back. Those lists
are the only questions an upload asks about which contents the server holds. A reply that the server holds
a file clears only the upload the client saw when it asked. An upload queued or renewed
meanwhile waits for the next run. One only the look queued whose content is due
to be asked about again waits for the run whose look asks about it, the lists taking contents in
the order they came due, one named anew as it is named and one asked about a day after, so that
no stream of contents named anew holds back one asked about before: a walk of the state's
references, after an upgrade or a change of fetch modes, leaves uploads to the look, so however
many contents it finds, nothing is sent ahead of the look, which reaches them all in turn. A
content kept with a time past the clock, named or asked about while the clock ran ahead, is due
at once, after those due already, rather than once the clock reaches that time. Any other upload
is tried without asking, as the look drops the upload of each content it finds the server
holds, its store lookup and size checked before anything is sent. What it asks follows the
state, which every device shares, and never what the store holds or what is queued, so the
server learns nothing of what a device holds or lets go of from it, nor of a file it holds and
cannot send. On an idle library the look costs a query a day for each list of the contents the
state refers to, and a store lookup only for one the server lacks. The server learns that a
device holds a file only when the device starts to send it, which it does for a file the server
lacked when the look last asked about it, and, without asking, for one the server may hold
complete already: one the look asked about less than a day before, which another device may have
completed since; one this device queued as it sealed it or as a claim found it missing, whose
claim already told the server that this device named it; or one queued under an earlier layout.
`may_drop` asks the server about the contents named, and so shows it which contents this device
holds and may let go of; retiring asks about contents nothing refers to, among them those this
device uploaded.

On Unix, `fongo-sync-app` includes `DirectoryStore`. Create a private directory for
each library on a local filesystem that supports atomic rename, file and
directory locking, and directory sync. Keep its location fixed and reserve its contents for the store. Files
are plaintext. Use a separate directory from the database and identity files.

```rust
use fongo_sync_app::DirectoryStore;
use fongo_sync_client::FileStore;

// First setup on a known volume. Save id in device-local settings.
let store = DirectoryStore::new(&attachment_dir).await?;
let id = store.ensure_id().await?;
let (file, book_id) = library
    .import_attachment(
        &store,
        std::io::Cursor::new(cover_bytes),
        async |conn, cover| {
            let row = sqlx::query("INSERT INTO books (title, cover) VALUES (?, ?)")
                .bind("Romola")
                .bind(cover.encode())
                .execute(conn)
                .await?;
            Ok(row.last_insert_rowid())
        },
    )
    .await?;
let reader = store.open(&file).await?;
```

`Library::import_attachment` works offline before the first sync. It holds
shared transfer access through the SQL commit, so eviction, leave and moves
cannot intervene. A conflicting lock returns `SyncError::Busy` before reading
the source. The method starts a write transaction after the file is durable.
It runs `Hooks::check_schema` under the write lock before the callback.
If your hook allows older schemas for migration, check that any required
migration has finished before writing. Use the supplied connection and
keep the callback short. The library owns the transaction for attachment
imports, `edit_with_replacements` and `edit_and_rescan`. Use `conn.begin()` for a nested
SQLx savepoint. Direct `BEGIN`, `COMMIT` or `ROLLBACK` statements fail the
operation even if the callback ignores the error. A callback error rolls
back its SQL changes. If interrupted during commit, check
the row before retrying. A failed save can leave a complete file in the
store. Other rows may use the same bytes, so follow the removal rules below.

The lower-level `DirectoryStore::import` returns a file reference without
writing a row. Coordinate eviction yourself when using it directly.
Both methods stream an owned blocking reader, including an open `std::fs::File`,
on a Tokio blocking thread. A cancelled import may finish in the background.
If you cancel `Library::import_attachment` while it reads, the worker keeps
the shared transfer lock until it finishes. The save callback never runs
in that case. Use a reader that can finish independently of the cancelled
task. Retry a busy eviction, leave, move or migration after the worker exits.
A crash can leave unfinished files named `.import-<pid>.<counter>`. Once all
writers use a version with directory locking, call `store.cleanup_imports().await?`
at startup or during maintenance. It returns `Some(count)` for the number of
temporary files removed, or `None` if an import, ID setup or another cleanup
holds the lock. Retry later in that case. Imports can run together and wait
for an ongoing cleanup to finish. Cleanup skips symlinks, directories,
partial downloads and published files. It is unavailable on ESP-IDF,
Horizon and Redox.

Use the same directory after reopening the library.
The store retains published attachments until the application removes them.

An open store and its clones share a directory handle. If the original directory
disappears or another directory takes its place at the resolved path, store
operations report `StoreError::not_now`. Restore the original directory and retry.
An operation already underway can finish in the original directory. It cannot
publish into the replacement. Existing readers can keep reading their open files.
The store expects regular files for published attachments, partial downloads and
the ID marker. Opening a directory or named pipe in place of one of these files
returns a storage error. Restore the original file before retrying recovery.

If a restored attachment is shorter or longer than its reference,
`DirectoryStore::open` returns `Ok(None)`. A queued download or an explicit
`Library::fetch` can then replace it. The old bytes remain on disk until
the replacement is verified and published.

To detect damage that leaves the length unchanged, use
`let checked = store.clone().with_verification();` and pass `&checked` to
`Library::fetch` for each referenced file you want to check after a restore.
This reads each full local file on open and verifies its content hash.
A mismatch looks like a missing attachment. Read errors still propagate.
The checked store also verifies the bytes before accepting a download.
Use the same checked store for retries. The original store and newly
opened stores keep the cheaper length check by default.

After restoring an attachment directory, the database can still say all
downloads finished. To find missing or damaged automatic attachments
offline, walk the library in pages with the checked store.

```rust
let checked = store.clone().with_verification();
let mut cursor = None;
loop {
    let (added, next) = library
        .queue_missing_downloads(library_id, &checked, now, cursor.as_ref(), 64)
        .await?;
    println!("Queued {added} more downloads");
    cursor = next;
    if cursor.is_none() {
        break;
    }
}
```

A page can add nothing and still have a next cursor. The scan skips
on-demand files and preserves existing downloads, including retry times
and partial progress. If storage fails, retry that page from the same
cursor. Each page observes the current references, so restart from the
beginning after concurrent edits or an app restart. Once online, run
`Library::download` with `&checked` so a same-length damaged file still
counts as missing. Use `Library::fetch` for individual on-demand files.

Publication and removal lock the individual partial file and check that
its name still points to the same file. If another recovery has already
published the download, a repeated acceptance leaves the completed file
intact even if a wrapper recreated an empty partial. When wrapping
`DirectoryStore`, forward `FileStore::reopen_partial` to avoid creating
that extra file. The client still verifies the content before publication.

To recognize the store across restarts, save the `DirectoryId` from
`ensure_id()` outside the attachment directory, separately for each local
library. On later launches use the saved value directly.

```rust
let store = DirectoryStore::reopen(&attachment_dir, saved_id).await?;
```

A missing directory, absent marker or different ID returns
`StoreError::not_now` without creating files. Restore the volume and retry.
A malformed marker returns an error. Avoid falling back to `new` or
`ensure_id` on a failed reopen, since these allow setting up a different store.
Existing stores can opt in by calling `ensure_id` once on the correct directory.
Initialization uses a hard link to publish `.fongo-directory-id` atomically.
Back up this file with the attachments. A copied directory has the same ID,
so this check cannot distinguish a restored backup from its source.

After the first sync, use the open `Library` to transfer attachments with
this store or your own `FileStore`. Pass a clock returning Unix seconds.
Each call opens its own connection and can run alongside row sync.

```rust
let sent = library
    .upload(&transport, &credentials, &store, &now, 8)
    .await?;
let received = library
    .download(&transport, &credentials, &store, &now, 8)
    .await?;
// When the reader selects an attachment, request it ahead of the queue.
let status = library
    .fetch(&transport, &credentials, &store, &now, file)
    .await?;
```

The last argument to `upload` and `download` limits files per call.
Check the returned `TransferReport` for pending work and refusals. An
unfinished `fetch` stays requested for a later `download`. Use `store.open`
to check whether the bytes are available. An automatic field can queue a
download on the sender too. After upload, `file_status` may show
`FileStatus::ToDownload` until the next download pass finds the local file
and clears the entry without requesting its chunks. The three methods return
`SyncError::Off` before network access if the database lacks sync state for
the supplied library.

The counts `parked` and `waiting` are of one run: the files it set aside, and
those due as it ended. A file set aside by an earlier run is in neither until
its retry is due, so a later run can report 0 for both while a file is still
missing. `Library::queued_downloads_page` lists every download still queued,
and `queued_uploads_page` every upload. A run that dies while it moves a file
leaves its hold on it, and other runs wait up to ten minutes for the hold to
end before one takes the file.

At the start of an app transfer, removal check, eviction or download cleanup,
the library checks the installed registry, client layout, membership and
`Hooks::check_schema` in a single read transaction. Offline recovery checks
the registry, layout and schema before selecting a page. A schema hook refusal
returns `SyncError::Prepare(Problem::Hook(_))`. Recovery wraps that error in
`fongo_sync_client::Error::Application`. These checks release the snapshot
before file or network I/O. Use the same `Config::state_dir` for every
opener so that migrations through `Library::open` cannot overlap these
operations. Coordinate migrations yourself when using direct SQL, older
builds without this lock or independent openers without a state directory.

To manage space used by completed files, check the upload queue locally and
ask which copies can be removed now. Both methods leave the files in place.

```rust
let pending = library.queued_uploads(credentials.library_id()).await?;
let allowed = library
    .may_drop(&transport, &credentials, &now, &[file.hash])
    .await?;
```

Keep all contents in `pending`, including parked uploads. An empty queue alone
does not authorize deletion. `may_drop` uses the same transfer lock and
membership checks as `upload` and can contact the server. Keep the copy on
error or a false answer. Coordinate edits and removal in the app and never
cache a positive answer. Use `fetch` to restore an on-demand copy later.

For a long upload queue, list distinct content hashes in pages. This
includes parked uploads and requires no network access.

```rust
let mut after = None;
loop {
    let page = library
        .queued_uploads_page(credentials.library_id(), after, 100)
        .await?;
    let Some(&last) = page.last() else { break };
    // Display or process this page before reading the next one.
    after = Some(last);
}
```

Each page starts after the previous hash and reads a fresh snapshot.
Refresh from the beginning to see additions behind the cursor. Use
`queued_uploads` for the whole queue in one snapshot. With a client
connection, `fongo_sync_client::queued_uploads_page` can also read
successive pages inside a single transaction.

For a Unix `DirectoryStore`, request removal of one local copy directly.

```rust
let removed = library
    .evict(&transport, &credentials, &store, &now, file)
    .await?;
```

Use the private store for this database and library. `evict` runs its own
`may_drop` check and returns true only when it removes the file. It keeps
the original file open across the server request, then takes a SQLite write
lock to check for intervening commits and remove only that same file.
Both `Library::may_drop` and `Library::evict` reject removal if another
connection commits between the initial schema snapshot and the final
database version check. Retry to evaluate the new state.
A missing file, failed eligibility check, busy directory or replacement can
return false. Existing readers can finish. The final local step may finish
after cancellation. If an error occurs during removal, check `store.open`
before retrying. Coordinate new references with eviction, including the
interval between importing bytes and saving their reference.

App transfers and offline recovery share access while pending migrations,
leave and library moves require exclusive access. A conflict returns `MembershipError::Busy` for a
membership change or `SyncError::Busy` for an online transfer. Offline recovery
wraps the busy error in `fongo_sync_client::Error::Application`. Retry once the
other operation releases its lock. A blocking file operation can retain the
lock after cancellation. Ordinary row sync can still run.
Give independent opens the same `Config::state_dir` and keep its `transfers.lock`
file in place. Without that directory only clones of one open coordinate.
When calling the underlying client directly, stop transfers and recovery
before migrating, leaving, moving a library, evicting files or cleaning up downloads.

After a crash, `library.cleanup_downloads(library_id, &store).await?` removes
abandoned partial downloads from that library's private `DirectoryStore`.
Use the same database and store as the downloader. This call returns the
number removed and can be retried after an error. It takes exclusive transfer
access, returning `SyncError::Busy` on conflict, and needs no network. Like
`cleanup_imports`, it is available on Unix except ESP-IDF, Horizon and Redox.
If cancelled during the directory scan, the scan finishes in the background
with the lock held.

For a custom store, `fongo_sync_client::queued_partials` lists every
`(FileRef, PartialToken)` to keep. Exclude transfers and recovery from before
the query until deletion finishes. The recovery page alone skips files with
live leases or no recorded progress that the queue can still need.

<a id="file-lifecycle"></a>The application manages the file lifecycle as follows.

1. puts a file's bytes into the store before it writes a reference to it into a row (a reference
   written first waits as not held, and only delays the upload);
2. calls `upload` after each sync, or on a timer, on a connection of its own, and after a run that
   counts files `parked` tells the user of those `file_status` says wait to be uploaded and are not
   on the server: neither the server nor this device holds them;
3. calls `download` on a timer and after a sync that reports automatic files, again 15 seconds
   after a run whose report counts files `parked`, which their sender may be uploading still, and
   `fetch` when the reader wants a file fetched on demand, or an automatic one before its turn;
4. deletes a local copy only where `may_drop` says it may, which is the one way it can lose a
   file for every device; to make room it may let go of on-demand files the state still names
   where `may_drop` says so, and `fetch` them again later. One race remains: a change naming the
   file, written after `may_drop` answers and before its claim reaches the server, names a file
   the server may delete meanwhile;
5. keeps the store's promises for partial files, below, and may delete partial files that no
   queue row names, which a crash can leave, while no transfer runs;
6. calls `note_files` for operations it runs itself;
7. keeps, as well as every file a row names, every content `queued_uploads` lists: contents still
   to be uploaded from this device, queued or parked after a failure or a refusal.

`FileReader::read` and `PartialFile::read_at` can return fewer bytes than requested.
Return zero only at the end. A count larger than the supplied buffer is a store
error. If verification hits this error, the client keeps the downloaded bytes
so it can check them again locally.

On first use, each transfer queue builds separate indexes for files ready
without a delay and files scheduled for retry. Uploads take the oldest first.
Downloads take requested files first, then smaller files, then older ones.
Each page merges ready files with retries whose wait has elapsed. For a large group
of retries, the client can read in transfer order to avoid sorting them on
every page. When some files are still waiting, it samples up to 100 retries
after the current position and uses the deadline index if due retries are sparse.
The client also samples up to 100 leased files in transfer order. When many
leases have expired and their files are due, it reads them in that order.
Otherwise it looks up expired leases by deadline. Each page returns at most
100 files, even when the app passes `usize::MAX` for `max_files`. The client
applies `max_files` across all pages.
Page selection skips files with live leases, so even a run taking one file can
reach later work. If another worker claims a file after selection, it keeps the
file and the selected slot still counts against the limit. The report counts
every due file left in the queue, including leased files.

A store that cannot serve a file now, as when the folder holding it is away, answers
`StoreError::not_now` for it, from any operation: a transfer run lets go of that file and leaves
its queue row due as it was, keeping a download's progress, with no try counted, no refusal and
no backoff, and takes the next file in its place, so such files do not count against the run's
`max_files`. A later run asks again. A run reads the queue ahead of where it works and takes a
row only while it is still due: one that another run or connection finished or set aside
meanwhile does not count either, and the run takes the next in its place. A `discard` of a partial file no queue row names any more
is the exception: what became of the file is decided by then and stands, whatever `discard`
answers, and a partial file it does not drop is left behind, as a crash can leave one. Every run
that passes a file away still pays two short write transactions for it, to take and let go of
its hold.

A store with no room to write to answers `StoreError::full`, as `DirectoryStore` does on a full
disk or past a quota. That ends the run with `Error::Store`, so that no more is fetched for the
store to refuse, and leaves every file due, with its progress; the next run goes on once there is
room.

`may_drop` says yes only when no upload of the content is queued, no automatic field names it,
nothing of the device's own that could name it is unsent, being sent or appended without its
claim, and the server answers that it holds the file complete. If another connection
commits between the local checks and the final database version check, `may_drop`
returns false for every file in that call. Ask again to check the new state.
Repeated hashes are checked once and get the same answer at each position in the input.
The local upload queue is checked in batches of up to 128 distinct hashes in one
transaction. An upload of any size for that content in the current library blocks
deletion. The server queries run after the transaction ends.
A local file that nothing refers to and that was never uploaded is therefore not droppable. "Complete" is the server's word: a
member of the library holding its key could complete a blob under a reference with other
content, and a device that let go of its copy then cannot get the file back (it shows as
damaged), a limit of this version of the protocol.

After a transfer error releases the file, the next run resumes from the last
durable chunk. If a restored partial file is shorter than the recorded progress,
the client keeps its complete chunks and downloads the missing tail. It
corrects the saved chunk count before requesting attachment metadata, so
the app sees the remaining progress even if that request fails. Every
chunk it writes is synced before progress is recorded. The final check covers
both the retained and newly downloaded bytes. If the store becomes unavailable
during this check, the next run can verify the complete local copy even if
the server has since lost the attachment. Both `download` and `fetch` still need
the server’s capabilities response with file support enabled.

The client opens a downloaded chunk directly in its response buffer and writes
the file bytes to the partial file before fetching the next chunk. For custom
transfers, `FileOpener::open_in_place` returns a slice into the supplied buffer.
Use `FileOpener::open` to keep the original stored bytes. Both require checking
the assembled file against its reference. On upload, `FileSealer` waits to
allocate the next chunk until it receives more bytes or needs to emit padding.
For a queued upload, the client reads from the handle it opened to check
availability. A retry that needs the file again opens a fresh reader at byte
zero. The separate walk of file references can also open files to check
whether the store holds them.

Use a connection with no open transaction for `upload`, `download`, `fetch`,
`finish_download` and `may_drop`. Each checks the connection first and returns
`Error::ConnectionUnsound` if a transaction is open. This keeps file acceptance
and server requests outside transactions the caller could roll back.

After a restart, an app using `fongo-sync-app` can recover local downloads
offline with its open `Library`, file store and a clock returning Unix seconds.
Use a positive page size and advance even if a file still needs more chunks.

```rust
let mut after = None;
loop {
    let page = library
        .recover_downloads(library_id, &store, &now, after, 8)
        .await?;
    let Some(&(last, _)) = page.last() else { break };
    after = Some(last);
}
```

Each page returns pairs of file references and queue statuses. Completed work
survives an error. Retry from the same cursor and scan from the beginning later
for leases that expire behind it. To refresh an attachment list separately, use
`library.file_status(library_id, &files).await?`. Neither method contacts the server.

With a client connection, use `recoverable_downloads(conn, library_id, now, after, limit)`
to find local files worth checking. Pass Unix seconds, start with `None` and a
positive page size, then pass the last file of each page as `Some(file)` until
the page is empty. Advance even when a file stays queued. Each page reads the
queue without claiming work. Scan again later for leases that expire behind
the cursor. Listed files may still need more chunks. A released partial can
appear with zero recorded chunks if the store finished writing before a
database update failed.

Recovery and cleanup can use an index containing only downloads with
partial files. New databases get it when the client creates its tables.
An existing layout 7 database gets it on the next download. Both
`recoverable_downloads` and `queued_partials` work without the index
and leave the schema unchanged.

To display all pending downloads, including files that have yet to start,
use `queued_downloads_page`. The app can read progress without opening
the file store or contacting the server.

```rust
let mut after = None;
loop {
    let page = library
        .queued_downloads_page(library_id, after, 100)
        .await?;
    let Some(&(last, _)) = page.last() else { break };
    // Each pair holds a file reference and its FileStatus::ToDownload.
    after = Some(last);
}
```

Pages are ordered by hash and size. Each page reads a fresh snapshot.
Refresh from the start for changes behind the cursor. The listing shows
saved chunk counts, whether the file was requested and the latest refusal.
A verified download shows all chunks complete even if an older build
saved only the verification mark. The store may still need to publish
the file. Check `FileStore::open` before displaying it.
The listing includes retries, files held by another worker and downloads that also
have a pending upload. Use `recoverable_downloads` to select candidates
for offline recovery.

For an attachment list, pass all visible references to `file_status` in one call.
It reads both queues in one transaction, batches distinct references by hash and
size, and returns one answer per input in order, including repeats. On client
layouts 5 and 6 it shows saved progress and refusals before the first transfer
upgrades the database. Earlier layouts have no file queues. An upload
takes precedence if the same reference is also queued for download.

While offline, call `finish_download(conn, replica, library_id, store, now, file)`
with a clock returning Unix seconds. It checks a queued file without a network
request, even during backoff. It can finish a complete local copy after the
store becomes available again. Both offline recovery and online retry
check a released partial that contains the full file, even if the queue
never recorded its final chunk. If the extra bytes fail verification,
the next online transfer resumes from the recorded progress and checks
the whole file before accepting it.
If the store reports a released partial missing through `reopen_partial`,
offline recovery clears its recorded progress and removes it from later
recovery scans. The download stays queued with its original retry deadline.
An online retry can start from the first chunk.

For a released, unmarked download, offline recovery checks an incomplete
file through `reopen_partial` and counts only whole recorded chunks still
present. With `DirectoryStore` this only needs read access to the partial
file. A complete copy still needs write access for syncing and any
truncation. Online retries check the length again after fetching metadata,
so a prefix shortened during that request is downloaded again as needed.

`finish_download` never requests an on-demand file or creates state for a new library.
An existing queue from an older build may need a layout upgrade. Check `FileStore::open` before showing
the attachment because `FileStatus::Idle` can also mean nothing is queued.
A live lease returns `FileStatus::Downloading`. After a crash, offline recovery
rechecks a marked file once the lease expires. If a restore changed its
length, recovery works on a separate copy because another run could still
publish the original. An unmarked file is always copied because the old
writer could still resume. Allow space for one extra copy.

If a restore left trailing bytes, recovery copies only the expected length
and verifies the copy against the attachment reference. It never truncates
the original in place. When only part of the file survives,
it copies complete chunks up to the recorded progress and
checks the copy against those bytes. The next online transfer downloads the
rest and verifies the entire file before acceptance. Call `finish_download`
before reconnecting to retain these chunks. Starting an online transfer
directly after lease expiry starts the unmarked file afresh.

If the expired writer's partial file is missing or too short to recover any
recorded chunk, recovery resets progress to zero and keeps the download queued.
The file drops out of recovery scans until a new transfer starts. A temporarily
unavailable store should return `StoreError::not_now` to preserve progress.
If the copy fails verification, the original stays queued. If the original
transfer makes progress or finishes during copying, recovery discards the
extra copy.

Run `cargo test --locked -p fongo-sync-app --test purge two_libraries_recover`
to exercise attachment recovery across two simulated devices with SQLite databases,
in-memory file stores and the testkit server. One test interrupts the receiving device
before acceptance and checks that it restores the complete cover offline after reopening.
Another uses `server.hold_nth_on(Endpoint::ChunkDown, 2)` to interrupt a two-chunk
download. It recovers the first chunk offline, restarts the store and verifies that only
the second chunk transfers on reconnect. The upload test reopens the sender after
cancellation or a lost reply to a chunk or completion request. It checks that the sender
skips stored chunks and the receiving app sees the file only once complete.

On Unix, run
`cargo test --locked -p fongo-sync-app --test purge resume_after_a_downloader_process_exits`
to test the app across processes over loopback HTTP. The child reopens the device
identity, SQLite database and checked attachment directory. While its second chunk
request waits, the parent can reopen the current schema, while a pending
migration, leave and move completion all return busy. The child exits without
running destructors. The OS releases the transfer lock and the parent migrates
the database while the download lease still applies. The test advances the server clock, recovers
the first chunk offline and checks that only the remaining chunk transfers on retry.

Run `cargo test --locked -p fongo-sync-app --test purge resume_after_an_uploader_process_exits`
on Unix for the upload path. For a two-chunk file, a sender exits after the server stores the first
chunk and again after it completes the attachment, each time before the client
receives the reply. Each process reopens the database, identity and attachment
store. The test checks the server saw exactly two chunk uploads and one completion,
then fetches the file on the other device despite its earlier incomplete-file
refusal and checks every byte. For an empty file and a small file, the sender
exits after the server accepts the whole file. Once the lease expires, the sender
repeats the single request with the entire encrypted body. The test verifies that
only one copy is published and the other device can read the original bytes.

On Unix, run `cargo test --locked -p fongo-sync-client --test races -- recover_after_process_exit`
to check offline recovery on disk. A child process exits after syncing a one-chunk file,
after marking it verified in SQLite, or after publishing it by rename. The parent reopens
the database and store after each exit and checks the final bytes and queue. It also
checks recovery after the partial file disappears. This covers
process termination with a test store. Test your own store on the target filesystem too.

For a filesystem store, implement `FileStore::reopen_partial` by opening the existing
file read-only without creating it. Return `Ok(None)` if it disappeared or was
never created. A failed request for blob metadata can leave a token with zero
recorded chunks. Recovery and online retries use `reopen_partial` to check
that token without creating an empty file. Recovery can also race with another
run renaming the file into place. The default calls `partial`
for compatibility, so stores using it must ensure a repeated `accept` cannot replace
a published file with an empty partial recreated under the same token.

A download is assembled in a partial file named by the content and a random token the client
makes, and recorded on the file's queue row. The store must write a partial file only through
the handles it gave for that token, keep each token's file apart, finish each write before its
call returns (an async file handle that buffers must flush), and have `accept` take exactly that
token's file, atomically and durably (a rename after a sync), never showing a partial file as
the file. It need not keep unsynced writes, guard against two writers, or know about runs. A
run reads its partial file back whole and checks it against the reference, then, in one
transaction, finds the row still naming its token and the file still wanted and marks the row,
and only then asks the store to accept that token. A run that takes up a file another run may
still be working on, because its lease ran out, starts a fresh token; the slow run, when it comes
back, finds its token gone, discards its partial file and accepts nothing. A marked row left by a
crash keeps its token. Recovery reads the marked file through again, then checks in one
transaction that it still owns the row and the file is still wanted before acceptance.
If another run takes over while the store publishes the file, the original run leaves
the recovery queue entry and lease intact. The store only ever accepts bytes that were
checked whole, whatever the timing of runs on other
connections or processes. A lease only spares duplicate work. Uploads and downloads
take or renew a lease for ten minutes. If the device clock moves back and a lease
ends more than ten minutes in the future, the client treats it as expired. This
also applies when finding and finishing downloads offline. If an upload stalls
and another run takes over, the old run can still finish its request. Its
result cannot remove the replacement's queue entry or release its lease.

The client records each transfer failure and schedules its retry in one
transaction. For failures with exponential backoff, the first wait is one
hour. Each further failure doubles the wait up to a day, or a week for a
damaged download. A file that is not on the server yet is asked for again
after 15 seconds, 1, 4 and 16 minutes first, since the row naming it arrives
before its sender has uploaded it: nine requests on the first day for a file
that never comes, and soon one a day. Those short waits do not lengthen the
wait after another kind of failure. Overlapping runs use the attempt count at the time the
failure is recorded, even if another run has retried the file since the
queue was read.

When the clock moves back past the start of a retry wait, the next run of
that queue counts the saved delay from the corrected time. Polling again
does not extend it. This keeps the original wait even when the server changes
how long it keeps an incomplete upload. For an upload recorded by an older client,
the delay can include time spent transferring since the last lease renewal.
When an upload or download retry starts, its wait is satisfied. If the app
stops during that transfer and a clock correction expires its lease, the next
run can retry immediately even if the old deadline is now in the future.
Checking a partial file offline does not count as starting a download retry.
The client uses the failure type and attempt count to reconstruct a pending
download delay so an offline check cannot restart or shorten the wait.
On first use each queue builds an index to check for clock corrections
without scanning all waiting files on later runs.

A file's state is idle (held, not wanted, or on demand and not asked for), waiting to upload,
waiting to download with its progress, or being downloaded by another run (said by `fetch`),
each with the last refusal: not offered, not entitled, over the allowance, library full, too
large, not on the server, damaged, or not held. A damaged file is never accepted; it is tried
again after a backoff of up to a week, or at once by `fetch`. The server sees a file's keyed
name, stored size and chunk count, and who sends or fetches it when; never its content, true
size, content hash or the row that names it.

## Structure

Three layers, each tested against the one above it:

1. **Specification.** `model::view` says what every replica must show for a set of changes. It
   is slow and plain on purpose.
2. **Decisions, as pure functions in `fongo-sync-core`.**
   - `source`: what a replica keeps of each change (`admit`), and the `Source` trait: the
     indexed questions the evaluator asks of those facts.
   - `eval`: `Session::target` computes one entity's group, liveness and row on demand, pulling
     only the facts it needs, within explicit `Limits`; `Session::origin`, the writes that made
     the group and that put each value in its row. `Evaluator::affected` names the entities
     whose rows may change when a batch is merged.
   - `plan`: `edits` and `record` turn an application's row edits (a row compared with its
     image) into changes; `write` turns a target into a row action; `clashes` finds groups an
     identity key says are one; `order` orders row actions for tables with NOT NULL, unique and
     foreign-key constraints, parking only the fields that break a cycle and reporting rows it
     cannot write. Its module documentation lists what an adapter must do.
3. **Mechanics.** A storage adapter keeps facts, rows, row images and a mapping from entities to
   local rows; it asks the core what to do and does it. `crates/core/tests/sim` is such an
   adapter over in-memory tables, with no SQL: the executable design of one. `fongo-sync-sqlite`
   is the same design over SQLite, answering the core's questions with indexed queries inside
   one transaction per operation.

What is tested against what (`crates/core/tests`):

| test | checks |
|---|---|
| `eval.rs` | `target` for every gid equals `model::view`, and `origin` the writes behind it, over schemas from a small family and random schemas, with hostile change sets; answers under tight limits do not depend on what was asked before; hostile rewrites of a natural key neither hide the entity nor grow the store |
| `affected.rs` | the incremental law: re-evaluating only what `affected` names after each batch, delivered in random order with repeats, keeps the rows equal to `model::view`, over both kinds of schema |
| `plan.rs` | recorded edits round-trip; `edits` never reports what an adapter wrote; `clashes` equals `model::unmerged_identities`; every step of an ordered plan keeps NOT NULL, unique and foreign-key constraints, and nothing is parked or stuck where no cycle forces it |
| `scaling.rs` | the work of `affected` and `target` grows with what changed, not with what is stored, checked as a ratio between two sizes |
| `work.rs` | counted work of `affected`, `target` and `order` stays within a stated bound over random schemas, batches and plans and a set of named hard shapes (needs the `work-counters` feature) |
| `sim` | several replicas over tables with real constraints, random edits and partial, reordered, per-device, repeated delivery, and replicas replaced by a copy of another's database or by a backup of their own, which issue clocks already issued: rows equal `model::view` of what each replica merged after every step and once everything is delivered; no replica sends a value its application did not write, and every write an application made is in the merged state, or lost a tie at its clock to a greater value; also every short script over a small alphabet |

For a split edit, `eval.rs` also checks all 4,683 ways to assign six
changes to successive nonempty batches. Two linked copies lose their
respective owners, an alias links them to a survivor, and three field
writes give one copy the whole edit and the other only its first field.
The test runs with each copy holding the whole edit. It checks both
values and their original clocks on the survivor, that every forwarded
write changes a register, and that replaying a batch sends nothing more.

`FONGO_WORK_CASES` raises the number of random cases in `work.rs`, and `FONGO_SIM_CASES` and
`FONGO_EXHAUSTIVE_LENGTH` those of `sim`: its random scripts and the length of its short ones.
Every property test draws its cases from a fixed seed unless `PROPTEST_RNG_SEED` names another,
so a run is repeatable; `make deep` passes a new seed each time and prints it.

## Verification

One chain, each link checked against the one above it:

1. **Laws, in [Lean 4](https://lean-lang.org).** `lean/` restates the core: clocks, registers
   under both strategies, a replica's state as a fold over the changes it received, alias groups,
   liveness through owners, and the view over several collections. `lean/FongoSync/Laws.lean` states every law in one
   place; the other files prove them. Among them: a replica's registers, groups and view do not
   depend on the order changes arrive in or on duplicates, with no condition on clocks; of two
   changes to one register at one clock the greater value wins, and a register holds the greatest
   of what it was given in the order its strategy names; the
   view depends on nothing but registers, the gids seen and the groups; which writes to a natural
   key field count depends only on the set of writes; a `together` set shows the fields one live
   member wrote at the latest clock any live member wrote to the set, one write where no two
   changes to a register share a clock and otherwise, field by field, the greater value; and
   every `Clock::tick` is later than every reading issued or observed before it, for a clock that
   ignores observed readings in or past the last millisecond `Hlc::encode` holds and has not yet
   issued the last reading it holds.
   The Lean values have no reals: that an integer and a real compare exactly is checked in Rust,
   against a comparison of the two by integer arithmetic.
   `make lean` builds the proofs and fails if any law rests on an unproven step; `make check`
   includes it.
2. **The reference model, in Rust.** `fongo_sync_core::model::view` states the same semantics in
   full and executably: a slow, plain function from a schema and a set of changes to what an
   application sees. Its own tests check that it ignores order and duplicates and hold one case
   for each rule.
3. **The storage adapter.** `fongo-sync-sqlite`'s tests compare each replica with the model of
   the changes it has taken in, not only with other replicas. After every apply and collect its
   registers and alias groups must be the model's, and every row it is not holding back the
   model's row; once nothing waits, its rows must be exactly `model::view`, with no two sharing
   an identity. What a replica sends is checked against what its application wrote, told apart
   from what the kernel wrote by comparing tables between kernel steps, since a replica that
   sends a value it only held back makes every replica agree on a wrong answer; and every value
   the application wrote must be sent and, once everything is exchanged, be in the merged
   state. Who made each live group, and wrote the latest of each field and of lists of its
   fields, as `Replica::made` and `Replica::written_here` answer, is checked against the model at
   the same steps, and so are the files each replica reports as referred to: exactly those the
   protocol's definition gives over the changes it holds under its registry, with its rows held
   back and kept as its own, never fewer than the definition gives under a later registry that
   marks a field it does not know, and changed by each apply, collect and purge only as that
   operation reports and only through a change that sets a reference; and no member a purge
   cleared is live once everything is exchanged (`tests/files.rs` holds the directed cases). The model check
   reads the kernel only through `Replica::inspect` and the public lookups, so it holds any
   implementation to the same account (some tests also read the kernel's tables, to set up or
   observe one case), and `Registry::model_schema` gives the model's schema; a
   registry the model cannot answer for is refused. Random scripts run in `tests/property.rs`,
   and in `tests/identity_upgrade.rs` for replicas that upgrade, each at its own time, to a
   registry declaring an identity over rows that already share it,
   and `tests/moved_keys.rs` moves natural rows among each other's keys against removals made
   elsewhere,
   every script up to a small length in `tests/exhaustive.rs`, both repeatable from a seed;
   `make deep` runs them longer; both, and `tests/differential.rs`, also collect in bounded
   steps of sizes each case picks, checking the model after every step, some on a clock that moves
   only now and then, so that many writes share a millisecond, and with databases copied or
   restored from a backup, whose writes share clocks; where no database is copied, no apply may
   report a shared node. `tests/copies.rs` holds directed cases of those, and of what an apply
   reports and must not report. `tests/steps.rs` requires
   collecting in steps to send, hold and show what one collect does, and `tests/placings.rs`
   what collects placed between the same writes do. `tests/departures.rs`
   holds the ways an earlier adapter was seen to depart from the model; `tests/crash.rs` stops an
   apply, a collect, a suspend, a resume and every step of a bounded install or collect at every
   statement and requires the database unchanged and the rest to complete, as `tests/files.rs`
   does for a step of purging; `tests/guards.rs`
   calls every entry point with no kernel tables, with capture suspended and with tables of
   other layouts, and makes another connection write in the middle of every call that writes;
   `tests/bench.rs` requires a small batch, with a field naming files or without, and each
   question about files to run the same statements in a large library as in a small one.
   `make speed` runs the speed suite, which is not part of `make check`: it is run before a
   release (`make release-check`) and on changes to the paths that collect, apply, send, join,
   open and upgrade. `tests/scaling.rs` counts the steps SQLite takes, which grow with the rows it
   visits, and the pages it reads, and requires collecting in steps, applying in parts, sending
   in pages, declaring an identity in steps and capturing the application's writes to cost at
   most a little over ten times as much for ten times the rows, idle work no more in a library
   ten times as large, and opening a library a few passes over its schema for each collection;
   and fixed scenarios at 1,000 rows hold their counts to
   `crates/client/tests/speed/baseline.json`. For a single write synced between devices,
   random IDs affect how many index pages SQLite visits. The baseline uses the median page
   count and the highest statement, step and scan counts across five independent libraries.
   `make speed-bench` times the scenarios at 1,000 and 20,000 rows.
   Where the core plans no write (rows that wait on each other through columns none of which
   accepts NULL), rows wait for the application: ignored tests in `crates/core/tests/plan.rs`,
   `tests/converge.rs` and `tests/property.rs` show it.

Nothing mechanically links the Lean to the Rust. `lean/` mirrors `crates/core/src/change.rs`,
`clock.rs` and `model.rs` by hand, so a proof covers the Rust only as far as that transcription is
faithful. The one cross-check is `make lean-diff` (part of `make check`), which compares output on
fixed cases: `model::view` against the single-collection Lean view, computed and proven equal to
its specification, and against a computed view over several collections, also proven equal to its
specification, keys, groups and liveness; `Schema::check` against `Schema.Restricted`, which
states every rule of `Schema::check` but those on identity keys, on schemas that each break or
keep one rule (a collection owning its own rows also breaks the rule against ownership cycles,
which on both sides refuses it alone, so the rule against owning its own rows is never the only
one tested); and `Clock` against `Clock.lean` on fixed histories. The Lean view covers several
collections, which collection a gid belongs to, the changes `model::view` ignores, `together` sets
and natural keys, but not `Real` values, and it is a specification: it states the first key that
derives a gid, the least groups and the least live set rather than computing them.

## Licence

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the
[MIT licence](LICENSE-MIT), at your option.

## Contributing

This repository is not accepting contributions at the moment. Pull requests will be closed
unread; bug reports are welcome as issues.
