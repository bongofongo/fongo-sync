# Databases written by revision `3719db5`

`device.db` and `quiet.db` are two devices' databases exactly as this repository's crates at
`3719db53c07a1b3cef29e5ec8ca8bc83d5822fdb` wrote them, each closed after a WAL checkpoint: client
tables of layout 8, the last to pack three facts into `blobs_seen`. `server.json` is what that
revision's `TestServer` held for each library then. `old_build.rs` opens them with the current
build. Never regenerate them with a later revision, which would defeat their purpose.

The libraries were made for this fixture and hold nothing. Their credentials, in `server.json`, are
public test data.

## What `device.db` holds

What `../bd41f69/README.md` says of the database there, two envelopes later in the log: a cursor at
7, this device's envelope 8 recorded as being sent, which the server has, and the other device's
envelope 9, not read yet. Beside it:

- The first cover of one book, uploaded, replaced and retired, still kept as a content to retire.
- `blobs_seen` at 1: the server offers files, and one was named.

## What `quiet.db` holds

A library in which no file was ever named, on a server that offers files. Its device sent one book,
left a settled report out on the day `server.json` names, and has renamed the book since. So
`blobs_seen` packs all three facts: `day * 4 + 2 + 1`.

## `server.json`

As in `../bd41f69/README.md`, for `device.db`; `quiet` holds the same of the library of `quiet.db`,
with `day`, in days since the epoch.

## How it was made

`write_fixture.rs.txt` is the generator, a test for the old tree:

```sh
git archive 3719db5 | tar -x -C "$OLD"
cp write_fixture.rs.txt "$OLD/crates/testkit/tests/write_fixture.rs"
cd "$OLD" && FIXTURE_DIR=/an/empty/directory cargo test --locked -p fongo-sync-testkit --test write_fixture
```

It ran with that revision's own `Cargo.lock` and toolchain, Rust 1.97.1. Each run makes other keys,
ids and times.
