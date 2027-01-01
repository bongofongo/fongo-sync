//! A write to a set of fields that change together crosses a sync whole: sealed into one
//! envelope, applied in one transaction where an earlier version cut it between envelopes, and
//! its conflict with a local write reported once, with every field of the set.

#[allow(dead_code)]
mod support;

use std::time::Duration;

use fongo_sync_client::protocol::{encode_batch, open, random_nonce, seal, sealed_len};
use fongo_sync_client::sqlite::core::{Change, Gid, Value};
use fongo_sync_client::sqlite::{Applied, Collection, Conflict, Registry, Replica, SetConflict};
use fongo_sync_client::{
    Apply, Credentials, Error, Pace, SyncReport, create_library, join_library, merge_applied,
    sync_with,
};
use sqlx::SqliteConnection;
use support::{Peer, Server, is_append, now};

const ITEMS: &str = "CREATE TABLE item_fields (
    id INTEGER PRIMARY KEY,
    name TEXT,
    value TEXT,
    source TEXT,
    fetched_at INTEGER)";

const SET: [&str; 3] = ["value", "source", "fetched_at"];

/// The tests' usual collections, and fields an item holds as a provider fetched them: a value and
/// where it came from report conflicts, and change together with when they were fetched.
fn registry(set: &[&str]) -> Registry {
    let mut collections = support::registry().collections().to_vec();
    collections.push(
        Collection::minted("item_fields", "item_fields", "id")
            .field("name")
            .field_reporting_conflicts("value")
            .field_reporting_conflicts("source")
            .field("fetched_at")
            .together(set),
    );
    Registry::new(collections).unwrap()
}

/// A provider's device and a reader's, in one library, each over its registry.
async fn devices(server: &Server, provider: &[&str], reader: &[&str]) -> [Peer; 2] {
    let made = create_library(server, now).await.unwrap();
    let joined = join_library(server, &made.recovery_code(), now)
        .await
        .unwrap();
    [
        Peer::new_over(made, &[ITEMS], Replica::new(registry(provider))).await,
        Peer::new_over(joined, &[ITEMS], Replica::new(registry(reader))).await,
    ]
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn pace(apply: usize, seal: u32) -> Pace {
    Pace {
        apply,
        seal,
        hold: Duration::ZERO,
        pause: Duration::ZERO,
        ..Pace::default()
    }
}

/// Syncs at a pace, keeping conflicts as `sync` does, and counts the changes each apply is given.
struct Paced {
    pace: Pace,
    applies: Vec<usize>,
    keep: bool,
}

impl Paced {
    fn new(apply: usize, seal: u32) -> Paced {
        Paced {
            pace: pace(apply, seal),
            applies: Vec::new(),
            keep: true,
        }
    }
}

impl Apply for Paced {
    async fn apply(
        &mut self,
        conn: &mut SqliteConnection,
        replica: &Replica,
        changes: &[Change],
    ) -> Result<Applied, Error> {
        if !changes.is_empty() {
            self.applies.push(changes.len());
        }
        Ok(replica.apply(conn, changes).await?)
    }

    fn pace(&self) -> Pace {
        self.pace
    }

    fn keeps_conflicts(&self) -> bool {
        self.keep
    }
}

async fn sync_paced(
    peer: &mut Peer,
    server: &Server,
    paced: &mut Paced,
) -> Result<SyncReport, Error> {
    sync_with(
        &mut peer.conn,
        &peer.replica,
        server,
        &peer.credentials,
        now,
        paced,
    )
    .await
}

/// The item both devices hold, as the provider fetched it first, and the reader's own write to
/// it, not yet sent.
async fn read_apart(server: &Server, provider: &mut Peer, reader: &mut Peer) {
    provider
        .run("INSERT INTO item_fields (name, value, source, fetched_at) VALUES ('Middlemarch', 'base', 'shelf', 1)")
        .await;
    provider.sync(server).await.unwrap();
    reader.sync(server).await.unwrap();
    later();
    reader
        .run("UPDATE item_fields SET value = 'mine', source = 'reader', fetched_at = 2")
        .await;
    later();
}

const PROVIDED: &str =
    "UPDATE item_fields SET value = 'theirs', source = 'provider', fetched_at = 3 WHERE id = 1";

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

fn fields(set: &SetConflict) -> Vec<(String, Option<Value>, Value, Value)> {
    set.fields
        .iter()
        .map(|f| {
            (
                f.field.clone(),
                f.base.clone(),
                f.local.clone(),
                f.remote.clone(),
            )
        })
        .collect()
}

fn reported_fields(report: &SyncReport) -> Vec<String> {
    let mut fields: Vec<String> = report
        .applied
        .conflicts
        .iter()
        .map(|c| c.field.clone())
        .collect();
    fields.sort();
    fields
}

/// Every envelope in the log: its length and its changes.
fn envelopes(server: &Server, peers: &[&Peer]) -> Vec<(usize, Vec<Change>)> {
    let keys = peers[0].credentials.library().clone();
    server
        .log(keys.id)
        .iter()
        .map(|envelope| {
            let opened = open(envelope, &keys, |device| {
                peers
                    .iter()
                    .find(|p| p.credentials.device_id() == device)
                    .map(|p| p.credentials.device().verifying_key())
            })
            .unwrap();
            (envelope.len(), opened.changes)
        })
        .collect()
}

/// Whether some envelope carries part of a write to the set and the next the rest.
fn cut_inside_a_set(log: &[(usize, Vec<Change>)]) -> bool {
    log.windows(2).any(|pair| {
        let (Some(last), Some(first)) = (pair[0].1.last(), pair[1].1.first()) else {
            return false;
        };
        SET.contains(&last.field.as_str())
            && SET.contains(&first.field.as_str())
            && (last.gid, last.clock) == (first.gid, first.clock)
    })
}

/// The shape an application pins: a provider's write to an item's value, source and fetch time
/// against a reader's, sealed one change to an envelope and applied one envelope at a time, is
/// reported to the reader once, with all three fields, from one apply.
#[tokio::test]
async fn a_providers_write_against_a_readers_is_one_set_conflict_from_one_apply() {
    let server = Server::new();
    let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
    read_apart(&server, &mut provider, &mut reader).await;
    provider.run(PROVIDED).await;
    let mut sending = Paced::new(1, 1);
    sync_paced(&mut provider, &server, &mut sending)
        .await
        .unwrap();
    let log = envelopes(&server, &[&provider, &reader]);
    assert!(!cut_inside_a_set(&log), "{log:?}");
    let last = &log.last().unwrap().1;
    assert_eq!(
        last.iter().map(|c| c.field.as_str()).collect::<Vec<_>>(),
        SET,
        "the set write is carried whole past one change"
    );

    let mut paced = Paced::new(1, 1);
    let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
    assert!(report.applied.conflicts.is_empty(), "{report:?}");
    assert_eq!(report.applied.set_conflicts.len(), 1, "{report:?}");
    let set = &report.applied.set_conflicts[0];
    assert_eq!(
        (set.collection.as_str(), set.key.as_deref(), set.remote_won),
        ("item_fields", Some("[1]"), true)
    );
    assert_eq!(
        fields(set),
        [
            (
                "value".into(),
                Some(text("base")),
                text("mine"),
                text("theirs")
            ),
            (
                "source".into(),
                Some(text("shelf")),
                text("reader"),
                text("provider")
            ),
            (
                "fetched_at".into(),
                Some(Value::Int(1)),
                Value::Int(2),
                Value::Int(3)
            ),
        ]
    );
    assert!(paced.applies.contains(&3), "{:?}", paced.applies);
    // Kept until returned, then forgotten: the next sync reports nothing.
    let again = reader.sync(&server).await.unwrap();
    assert!(again.applied.conflicts.is_empty() && again.applied.set_conflicts.is_empty());
}

/// Many records can share exactly the same values. A later set replaces
/// one matching report of each kind, preserving the order of survivors.
#[tokio::test]
async fn merging_large_batches_matches_local_edits_only_within_their_entity() {
    let server = Server::new();
    let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
    read_apart(&server, &mut provider, &mut reader).await;
    provider.run(PROVIDED).await;
    provider.sync(&server).await.unwrap();
    let template = reader
        .sync(&server)
        .await
        .unwrap()
        .applied
        .set_conflicts
        .remove(0);
    let mut previous = Applied::default();
    let mut next = Applied::default();
    let mut expected = Applied::default();
    for id in 0..6000_u128 {
        let mut set = template.clone();
        set.gid = Gid(id.to_le_bytes());
        let f = &set.fields[0];
        let field = Conflict {
            collection: set.collection.clone(),
            gid: set.gid,
            key: set.key.clone(),
            field: f.field.clone(),
            base: f.base.clone(),
            local: f.local.clone(),
            remote: f.remote.clone(),
            remote_won: set.remote_won,
        };
        previous.set_conflicts.push(set.clone());
        previous.conflicts.push(field.clone());
        if id % 2 == 0 {
            expected.set_conflicts.push(set.clone());
            expected.conflicts.push(field);
            match id % 6 {
                0 => set.collection = "another".into(),
                2 => set.fields[0].base = None,
                _ => set.fields[0].local = text("another edit"),
            }
        } else if id % 3 == 0 {
            let mut duplicate = set.clone();
            duplicate.remote_won = !duplicate.remote_won;
            previous.set_conflicts.push(duplicate.clone());
            expected.set_conflicts.push(duplicate);
            let mut duplicate = field;
            duplicate.remote_won = !duplicate.remote_won;
            previous.conflicts.push(duplicate.clone());
            expected.conflicts.push(duplicate);
        }
        set.fields[0].remote = text("later");
        next.set_conflicts.push(set);
    }
    next.set_conflicts.reverse();
    expected.set_conflicts.extend(next.set_conflicts.clone());
    let start = std::time::Instant::now();
    merge_applied(&mut previous, next);
    eprintln!("merging 6000 grouped edits took {:?}", start.elapsed());
    assert_eq!(previous.conflicts.len(), expected.conflicts.len());
    assert_eq!(previous.set_conflicts.len(), expected.set_conflicts.len());
    for (got, want) in previous.conflicts.iter().zip(&expected.conflicts) {
        assert_eq!(got, want);
    }
    for (got, want) in previous.set_conflicts.iter().zip(&expected.set_conflicts) {
        assert_eq!(got, want);
    }
}

/// A sync that keeps a set conflict and then fails leaves it kept as the conflicts of its
/// fields that report conflicts, which the next sync reports each on its own.
#[tokio::test]
async fn a_set_conflict_kept_by_a_failed_sync_comes_back_field_by_field() {
    let server = Server::new();
    let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
    read_apart(&server, &mut provider, &mut reader).await;
    provider.run(PROVIDED).await;
    provider.sync(&server).await.unwrap();
    server.fail_if(is_append);
    assert!(reader.sync(&server).await.is_err());
    server.behave();
    let report = reader.sync(&server).await.unwrap();
    assert!(report.applied.set_conflicts.is_empty(), "{report:?}");
    assert_eq!(reported_fields(&report), ["source", "value"]);
    let value = report
        .applied
        .conflicts
        .iter()
        .find(|c| c.field == "value")
        .unwrap();
    assert_eq!(
        (&value.base, &value.local, &value.remote, value.remote_won),
        (&Some(text("base")), &text("mine"), &text("theirs"), true)
    );
}

/// Seals each of `changes` into an envelope of its own, as a version that cut set writes did,
/// and appends them to the log in order.
fn append_one_by_one(server: &Server, sender: &Credentials, changes: &[Change]) {
    for change in changes {
        let envelope = seal(
            std::slice::from_ref(change),
            sender.library(),
            sender.epoch(),
            sender.device(),
            random_nonce().unwrap(),
        );
        server.inject(sender.library_id(), envelope);
    }
}

/// What `peer` collects and has not sent, taken from its outbox as sent elsewhere.
async fn taken_out(peer: &mut Peer) -> Vec<Change> {
    peer.replica.collect(&mut peer.conn).await.unwrap();
    let outbox = peer.replica.outbox(&mut peer.conn, u32::MAX).await.unwrap();
    peer.replica
        .acknowledge(&mut peer.conn, outbox.through, &outbox.changes)
        .await
        .unwrap();
    outbox.changes
}

/// A whole set supersedes an earlier partial report of the same edit.
/// In the opposite order the later field carries a new remote value.
#[tokio::test]
async fn whole_and_partial_conflicts_merge_in_apply_order() {
    for keep in [true, false] {
        for whole_first in [true, false] {
            let server = Server::new();
            let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
            read_apart(&server, &mut provider, &mut reader).await;
            for whole in [whole_first, !whole_first] {
                if whole {
                    provider.run(PROVIDED).await;
                    provider.sync(&server).await.unwrap();
                } else {
                    provider
                        .run("UPDATE item_fields SET value = 'partial'")
                        .await;
                    let changes = taken_out(&mut provider).await;
                    let value = changes.into_iter().find(|c| c.field == "value").unwrap();
                    append_one_by_one(&server, &provider.credentials, &[value]);
                }
                later();
            }
            let mut paced = Paced::new(1, 1000);
            paced.keep = keep;
            let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
            assert_eq!(report.applied.set_conflicts.len(), 1, "{report:?}");
            if whole_first {
                assert_eq!(paced.applies, [3, 1]);
                assert_eq!(reported_fields(&report), ["value"]);
                assert_eq!(report.applied.conflicts[0].remote, text("partial"));
            } else {
                assert_eq!(paced.applies, [1, 3]);
                assert!(report.applied.conflicts.is_empty(), "{report:?}");
            }
        }
    }
}

/// A set write an earlier version cut into one envelope per change is held together past
/// `Pace::apply`, while fewer than twice that many changes are held: under that cap it is one
/// apply and one set conflict, and where the cap stops it, the parts are applied apart and each
/// field reports its own conflict.
#[tokio::test]
async fn a_set_write_cut_by_an_earlier_version_is_held_together_up_to_twice_the_apply() {
    for (apply, applies, whole) in [(2, vec![3], true), (1, vec![2, 1], false)] {
        let server = Server::new();
        let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
        read_apart(&server, &mut provider, &mut reader).await;
        provider.run(PROVIDED).await;
        let cut = taken_out(&mut provider).await;
        assert_eq!(cut.len(), 3);
        append_one_by_one(&server, &provider.credentials, &cut);
        let mut paced = Paced::new(apply, 1_000);
        let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
        assert_eq!(paced.applies, applies, "{apply}");
        if whole {
            assert!(report.applied.conflicts.is_empty(), "{report:?}");
            assert_eq!(report.applied.set_conflicts.len(), 1, "{report:?}");
        } else {
            assert!(report.applied.set_conflicts.is_empty(), "{report:?}");
            assert_eq!(reported_fields(&report), ["source", "value"]);
        }
    }
}

/// A page of the log ending inside a cut set write does not end the apply that holds it.
#[tokio::test]
async fn a_cut_set_write_is_held_together_across_a_page() {
    let server = Server::new();
    let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
    read_apart(&server, &mut provider, &mut reader).await;
    let mut cut = Vec::new();
    for name in ["Emma", "Mansfield Park"] {
        provider
            .run(&format!(
                "UPDATE item_fields SET name = '{name}' WHERE id = 1"
            ))
            .await;
        cut.extend(taken_out(&mut provider).await);
        later();
    }
    provider.run(PROVIDED).await;
    cut.extend(taken_out(&mut provider).await);
    assert_eq!(cut.len(), 5);
    append_one_by_one(&server, &provider.credentials, &cut);
    // A page holds four envelopes, the first of them the one at the cursor: the page ends after
    // the set's first field.
    assert_eq!(server.with(|s| s.caps.max_page_batches), Some(4));
    let mut paced = Paced::new(3, 1_000);
    let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
    assert_eq!(paced.applies, [5]);
    assert!(report.applied.conflicts.is_empty(), "{report:?}");
    assert_eq!(report.applied.set_conflicts.len(), 1, "{report:?}");
}

/// An item whose `note` sits between two fields of the set, so a write to the set and to `note`
/// interleaves them.
const NOTED: &str = "CREATE TABLE noted (
    id INTEGER PRIMARY KEY,
    name TEXT,
    value TEXT,
    note TEXT,
    source TEXT,
    fetched_at INTEGER)";

fn noted_registry() -> Registry {
    let mut collections = support::registry().collections().to_vec();
    collections.push(
        Collection::minted("noted", "noted", "id")
            .field("name")
            .field_reporting_conflicts("value")
            .field("note")
            .field_reporting_conflicts("source")
            .field("fetched_at")
            .together(&SET),
    );
    Registry::new(collections).unwrap()
}

/// The count rule holds a cut set write as the page-end rule does: where what is held ends
/// inside the set and the next envelope carries only the field between its parts, the write is
/// held on, so it is one apply and one set conflict.
#[tokio::test]
async fn a_cut_set_write_is_held_on_across_a_field_between_its_parts() {
    let server = Server::new();
    let made = create_library(&server, now).await.unwrap();
    let joined = join_library(&server, &made.recovery_code(), now)
        .await
        .unwrap();
    let mut provider = Peer::new_over(made, &[NOTED], Replica::new(noted_registry())).await;
    let mut reader = Peer::new_over(joined, &[NOTED], Replica::new(noted_registry())).await;
    provider
        .run("INSERT INTO noted (name, value, note, source, fetched_at) VALUES ('Middlemarch', 'base', 'n', 'shelf', 1)")
        .await;
    provider.sync(&server).await.unwrap();
    reader.sync(&server).await.unwrap();
    later();
    reader
        .run("UPDATE noted SET value = 'mine', source = 'reader', fetched_at = 2")
        .await;
    later();
    let mut cut = Vec::new();
    for name in ["Emma", "Mansfield Park"] {
        provider
            .run(&format!("UPDATE noted SET name = '{name}' WHERE id = 1"))
            .await;
        cut.extend(taken_out(&mut provider).await);
        later();
    }
    provider
        .run("UPDATE noted SET value = 'theirs', note = 'n2', source = 'provider', fetched_at = 3")
        .await;
    cut.extend(taken_out(&mut provider).await);
    assert_eq!(
        cut.iter().map(|c| c.field.as_str()).collect::<Vec<_>>(),
        ["name", "name", "value", "note", "source", "fetched_at"]
    );
    append_one_by_one(&server, &provider.credentials, &cut);
    // Three held when `note` comes: one more is past `Pace::apply`, and `note` is of no set.
    let mut paced = Paced::new(3, 1_000);
    let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
    assert_eq!(paced.applies, [6]);
    assert!(report.applied.conflicts.is_empty(), "{report:?}");
    assert_eq!(report.applied.set_conflicts.len(), 1, "{report:?}");
}

const SHELVED: &str =
    "CREATE TABLE shelved (id INTEGER PRIMARY KEY, isbn TEXT UNIQUE, value TEXT, source TEXT)";

fn shelved_registry() -> Registry {
    let mut collections = support::registry().collections().to_vec();
    collections.push(
        Collection::minted("shelved", "shelved", "id")
            .field("isbn")
            .field_reporting_conflicts("value")
            .field("source")
            .together(&["value", "source"])
            .identity(&["isbn"]),
    );
    Registry::new(collections).unwrap()
}

/// One local write to a set met by two remote writes to it in two applies of one sync, with an
/// identity merge of the entity between them, is reported once, with the later remote write. The
/// merge moves the first report to the group's gid, the lesser of the two; it moves only where the
/// twin's gid is the lesser, so the case is drawn until it is.
#[tokio::test]
async fn a_set_conflict_moved_by_an_identity_merge_is_reported_once() {
    let mut lesser_twin = false;
    for _ in 0..64 {
        let server = Server::new();
        let made = create_library(&server, now).await.unwrap();
        let code = made.recovery_code();
        let registry = shelved_registry;
        let mut maker = Peer::new_over(made, &[SHELVED], Replica::new(registry())).await;
        let joined = join_library(&server, &code, now).await.unwrap();
        let mut twin = Peer::new_over(joined, &[SHELVED], Replica::new(registry())).await;
        let joined = join_library(&server, &code, now).await.unwrap();
        let mut reader = Peer::new_over(joined, &[SHELVED], Replica::new(registry())).await;
        maker
            .run("INSERT INTO shelved (isbn, value, source) VALUES ('m', 'base', 'shelf')")
            .await;
        maker.sync(&server).await.unwrap();
        reader.sync(&server).await.unwrap();
        later();
        twin.run("INSERT INTO shelved (isbn, value, source) VALUES ('m', 'twin', 'twin')")
            .await;
        let made_twice = taken_out(&mut twin).await;
        later();
        reader.run("UPDATE shelved SET value = 'mine'").await;
        later();
        maker
            .run("UPDATE shelved SET value = 'r1', source = 'p1'")
            .await;
        let first = taken_out(&mut maker).await;
        later();
        maker
            .run("UPDATE shelved SET value = 'r2', source = 'p2'")
            .await;
        let second = taken_out(&mut maker).await;
        for (sender, changes) in [(&maker, &first), (&twin, &made_twice), (&maker, &second)] {
            let c = &sender.credentials;
            let envelope = seal(
                changes,
                c.library(),
                c.epoch(),
                c.device(),
                random_nonce().unwrap(),
            );
            server.inject(c.library_id(), envelope);
        }
        let item = maker.replica.gid_of(&mut maker.conn, "shelved", 1).await;
        let other = twin.replica.gid_of(&mut twin.conn, "shelved", 1).await;
        let (item, other) = (item.unwrap().unwrap(), other.unwrap().unwrap());
        let mut paced = Paced::new(1, 1_000);
        let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
        assert!(report.applied.conflicts.is_empty(), "{report:?}");
        let remote: Vec<Vec<Value>> = report
            .applied
            .set_conflicts
            .iter()
            .map(|s| s.fields.iter().map(|f| f.remote.clone()).collect())
            .collect();
        assert_eq!(remote, [vec![text("r2"), text("p2")]], "{report:?}");
        if other < item {
            lesser_twin = true;
            break;
        }
    }
    assert!(lesser_twin, "no twin of a lesser gid was drawn");
}

/// A provider whose registry draws the set without the fetch time writes value and source alone:
/// a reader that draws it wider never holds the write whole, reports each field on its own, and
/// holds nothing past twice `Pace::apply` waiting for the rest.
#[tokio::test]
async fn a_set_drawn_narrower_by_the_sender_is_reported_field_by_field_within_the_cap() {
    let server = Server::new();
    let [mut provider, mut reader] = devices(&server, &["value", "source"], &SET).await;
    read_apart(&server, &mut provider, &mut reader).await;
    for n in 2..6 {
        provider
            .run(&format!(
                "INSERT INTO item_fields (name, value) VALUES ('Item {n}', 'v')"
            ))
            .await;
    }
    provider
        .run("UPDATE item_fields SET value = 'theirs', source = 'provider' WHERE id = 1")
        .await;
    let mut sending = Paced::new(1, 1);
    sync_paced(&mut provider, &server, &mut sending)
        .await
        .unwrap();
    let log = envelopes(&server, &[&provider, &reader]);
    assert!(log.len() > 6, "{log:?}");
    let mut paced = Paced::new(1, 1_000);
    let report = sync_paced(&mut reader, &server, &mut paced).await.unwrap();
    assert!(report.applied.set_conflicts.is_empty(), "{report:?}");
    assert_eq!(reported_fields(&report), ["source", "value"]);
    assert!(paced.applies.iter().all(|&n| n <= 2), "{:?}", paced.applies);
}

/// The length of the envelope a set write seals to alone.
fn sealed_alone(changes: &[Change]) -> usize {
    sealed_len(encode_batch(changes).len())
}

/// An envelope as long as the server takes holds a set write exactly that long, alone; one byte
/// less, and collecting holds the row back whole.
#[tokio::test]
async fn a_set_write_exactly_as_long_as_an_envelope_goes_alone_and_one_byte_longer_waits() {
    let long = "x".repeat(400);
    let server = Server::new();
    let [mut provider, mut reader] = devices(&server, &SET, &SET).await;
    provider.sync(&server).await.unwrap();
    provider
        .run("INSERT INTO books (title) VALUES ('Middlemarch')")
        .await;
    provider
        .run(&format!("INSERT INTO item_fields (name, value, source, fetched_at) VALUES ('Middlemarch', '{long}', '{long}', 1)"))
        .await;
    provider.replica.collect(&mut provider.conn).await.unwrap();
    let outbox = provider
        .replica
        .outbox(&mut provider.conn, u32::MAX)
        .await
        .unwrap();
    let set: Vec<Change> = outbox
        .changes
        .iter()
        .filter(|c| SET.contains(&c.field.as_str()))
        .cloned()
        .collect();
    let limit = sealed_alone(&set);
    server.with(|s| s.caps.max_batch_bytes = Some(limit as u64));
    provider.sync(&server).await.unwrap();
    let log = envelopes(&server, &[&provider, &reader]);
    assert!(!cut_inside_a_set(&log), "{log:?}");
    assert!(log.iter().all(|(len, _)| *len <= limit), "{log:?}");
    let alone: Vec<&(usize, Vec<Change>)> = log
        .iter()
        .filter(|(_, changes)| changes.iter().any(|c| c.field == "value"))
        .collect();
    assert_eq!(alone.len(), 1);
    assert_eq!(alone[0].0, limit);
    assert_eq!(alone[0].1, set);
    reader.sync(&server).await.unwrap();
    assert_eq!(
        reader
            .lines("SELECT CAST(length(value) + length(source) AS TEXT) FROM item_fields")
            .await,
        ["800"]
    );

    server.with(|s| s.caps.max_batch_bytes = Some(limit as u64 - 1));
    later();
    provider
        .run(&format!("INSERT INTO item_fields (name, value, source, fetched_at) VALUES ('Persuasion', '{long}', '{long}', 1)"))
        .await;
    let report = provider.sync(&server).await.unwrap();
    let held: Vec<(&str, &str, &str, usize)> = report
        .applied
        .too_large
        .iter()
        .map(|t| {
            (
                t.collection.as_str(),
                t.key.as_str(),
                t.field.as_str(),
                t.bytes,
            )
        })
        .collect();
    assert_eq!(held, [("item_fields", "[2]", "value", limit)]);
}
