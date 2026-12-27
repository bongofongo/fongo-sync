# A database written by revision `bd41f69`

`device.db` is a device's database exactly as this repository's crates at
`bd41f690b4fe5f3c68fa6b806e3200d076695866` wrote it, closed after a WAL checkpoint: kernel tables
of layout 7, client tables of layout 7. `server.json` is what that revision's `TestServer` held
for the library then. `old_build.rs` opens them with the current build. Never regenerate them with
a later revision, which would defeat their purpose.

The library was made for this fixture and holds nothing. Its credentials, in `server.json`, are
public test data.

## What the database holds

- Rows two devices synced: books (minted, with an identity, a set of fields that change together,
  a `Max` field, a cover fetched automatically and a local dependent), highlights and notes that
  hang from them, note bodies and tags with natural keys, a book file fetched on demand, and two
  tables that are not synced.
- A cursor at 6. Envelope 7 is this device's own, recorded as being sent: the server has it, and
  the answer was lost. Envelope 8 is the other device's, not read yet.
- A conflict in a note's body that no sync returned.
- Changes collected and not sent, and five writes not collected: three inserts, an update and a
  delete.
- A book and a highlight deleted, and one book made on both devices and merged by its ISBN.
- A list held back, as this device has another of the same unique name.
- A flashcard and a publisher the other device wrote under the application's next schema, which
  this device's registry does not declare.
- A cover to upload, and a cover whose download was cut off at its first chunk.

## `server.json`

`library`, `credentials` (this device's, `Credentials::to_bytes`) and `log` (the envelopes in
order) are hex; `devices` is the server's answer to a request for the device list; `rows` is every
row the application's tables showed at closing; `log_when_closed` is the log's length then;
`server_files` and `device_files` are the contents of the files each held complete.

## How it was made

`write_fixture.rs.txt` is the generator, a test for the old tree:

```sh
git archive bd41f69 | tar -x -C "$OLD"
cp write_fixture.rs.txt "$OLD/crates/testkit/tests/write_fixture.rs"
cd "$OLD" && FIXTURE_DIR=/an/empty/directory cargo test --locked -p fongo-sync-testkit --test write_fixture
```

It ran with that revision's own `Cargo.lock` and toolchain, Rust 1.97.1. That lock bundles SQLite
3.46.0, whose number the file's header holds as the last to write it, so the test also shows that
a database written under 3.46.0 opens under the SQLite bundled now. Each run makes other
keys, ids and times.
