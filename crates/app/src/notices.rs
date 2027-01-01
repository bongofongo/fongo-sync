use std::fmt::{self, Write as _};

use fongo_sync_client::protocol::{DeviceId, LibraryId};
use fongo_sync_client::sqlite::core::Gid;
use fongo_sync_client::sqlite::{Applied, Collected, Held, Registry, TooLarge, Unsendable, Unsent};
use fongo_sync_client::{Refusal, Refused, SyncReport};
use serde::{Deserialize, Serialize};
use sqlx::sqlite::SqliteConnection;
use sqlx::{AssertSqlSafe, Connection, Row};

use crate::library::{Hooks, Library};

/// The most notices kept of each kind. Past it the oldest seen go first, then the oldest unseen,
/// but never an unseen conflict.
pub const NOTICES_KEPT_PER_KIND: usize = 200;

const NOTICES: &str = "fongo_app_notices";
const META: &str = "fongo_app_meta";
const LAYOUT: i64 = 1;
const LAYOUT_KEY: &str = "notices_layout";
const VERSION_KEY: &str = "notices_version";
const FOUND_KEY: &str = "found";
const APPLICATION: &str = "app:";

/// What a notice tells. `Debug` shows a key and the application's data by their lengths alone, as
/// they may hold what the user typed.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Told {
    /// A field edited here and elsewhere at once, as the kernel's `Conflict` reports it: the
    /// field's strategy chose between the two, and `remote_won` says which it kept. Told again
    /// whenever an apply reports it again.
    ///
    /// Of two devices that edited the field at once, only the one whose edit the server took later
    /// is told. The other takes the winning value without a notice, even where its own edit lost.
    /// The notice holds neither value: they are in the `applied.conflicts` of the [`SyncReport`]
    /// of the sync that found the conflict.
    ///
    /// Where `field` is `$deleted`, a deletion took concurrent work on the row: work done here
    /// where `remote_won` is true, work done elsewhere where this device deleted the row. `key`
    /// is then `None`, and `Replica::merged` reads what the row held by [`Notice::conflict_gid`].
    Conflict {
        collection: String,
        key: Option<String>,
        field: String,
        remote_won: bool,
    },
    /// Concurrent writes to fields that change together. One notice names
    /// every field in registry order, including those that do not report
    /// conflicts individually. The winning write applies to the whole set.
    SetConflict {
        collection: String,
        gid: Gid,
        key: Option<String>,
        fields: Vec<String>,
        remote_won: bool,
    },
    /// An entity whose row could not be written yet, as the kernel's `Held` reports it; later
    /// syncs try again.
    Held {
        collection: String,
        gid: Gid,
        key: Option<String>,
    },
    /// A row held back whole because a change to it is too large to send, as the kernel's
    /// `TooLarge` reports it; it is sent once the value is shortened.
    TooLarge {
        collection: String,
        key: String,
        field: String,
        bytes: usize,
        max: u64,
    },
    /// A row held back whole because it cannot be sent as it is written, as the kernel's
    /// `Unsendable` reports it; it is sent once the application rewrites it.
    Unsendable {
        collection: String,
        key: String,
        key_bytes: Vec<u8>,
        why: Unsent,
    },
    /// Two databases write as one node, as the kernel's `SharedNode` reports it: with `here`, a
    /// copy of this database, such as a backup restored, syncs as this device; otherwise two
    /// copies of another device's database sync as that device.
    Copied { node: Gid, here: bool },
    /// An envelope the server served was skipped, as the client's
    /// [`Refused`](fongo_sync_client::Refused) reports it: changes one device sent could not be
    /// read here and are missing on this device until they are sent again. The other devices may
    /// have read them. It is told once for each place `seq` in a library's log, and stays seen
    /// once marked.
    ///
    /// `device` is the device the envelope names as its author, `None` where not even that could
    /// be read. Where `why` is anything but [`Refusal::Undecryptable`], [`Refusal::Malformed`] or
    /// [`Refusal::SteppedPast`] no signature vouches for it: say that the changes claim to come
    /// from that device, not that they do.
    ///
    /// Nothing this device can call brings the changes back, and what they were is not known.
    /// The application can tell the user which device to look at. The changes come when the same
    /// fields are edited again on a device that has them; when such a device resolves a
    /// [`LogFault`](fongo_sync_client::LogFault) of its own with
    /// [`resend_all`](fongo_sync_client::resend_all), which refuses to run without one; or when
    /// the devices move to a new library, as each then sends everything it holds.
    Refused {
        seq: u64,
        device: Option<DeviceId>,
        why: Refusal,
    },
    /// Claiming, settling or retiring files stopped short, after the rows were exchanged.
    FilesFailed { message: String },
    /// The device's secrets are kept where its credential store would rather not keep them, as
    /// in a file because the keychain refused them ([`crate::CredentialStore::secrets_in_file`]).
    /// A create, join or move tells it. An [`IdentityFile`](crate::IdentityFile) given no keychain
    /// always has it told, and nothing failed: mark it seen, and it stays seen until the device
    /// leaves the library. Where a keychain was given, tell the user, and try again with
    /// [`IdentityFile::move_to_keychain`](crate::IdentityFile::move_to_keychain), which leaves this
    /// notice as it is.
    SecretsInFile,
    /// One of the application's own, from [`Library::tell`].
    Application {
        kind: String,
        key: String,
        data: String,
    },
}

/// Text or bytes by their length.
struct Length(usize);

impl fmt::Debug for Length {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({} bytes)", self.0)
    }
}

impl fmt::Debug for Told {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let some = |key: &Option<String>| key.as_ref().map(|key| Length(key.len()));
        match self {
            Told::Conflict {
                collection,
                key,
                field,
                remote_won,
            } => f
                .debug_struct("Conflict")
                .field("collection", collection)
                .field("key", &some(key))
                .field("field", field)
                .field("remote_won", remote_won)
                .finish(),
            Told::SetConflict {
                collection,
                gid,
                key,
                fields,
                remote_won,
            } => f
                .debug_struct("SetConflict")
                .field("collection", collection)
                .field("gid", gid)
                .field("key", &some(key))
                .field("fields", fields)
                .field("remote_won", remote_won)
                .finish(),
            Told::Held {
                collection,
                gid,
                key,
            } => f
                .debug_struct("Held")
                .field("collection", collection)
                .field("gid", gid)
                .field("key", &some(key))
                .finish(),
            Told::TooLarge {
                collection,
                key,
                field,
                bytes,
                max,
            } => f
                .debug_struct("TooLarge")
                .field("collection", collection)
                .field("key", &Length(key.len()))
                .field("field", field)
                .field("bytes", bytes)
                .field("max", max)
                .finish(),
            Told::Unsendable {
                collection,
                key,
                key_bytes,
                why,
            } => f
                .debug_struct("Unsendable")
                .field("collection", collection)
                .field("key", &Length(key.len()))
                .field("key_bytes", &Length(key_bytes.len()))
                .field("why", why)
                .finish(),
            Told::Copied { node, here } => f
                .debug_struct("Copied")
                .field("node", node)
                .field("here", here)
                .finish(),
            Told::Refused { seq, device, why } => f
                .debug_struct("Refused")
                .field("seq", seq)
                .field("device", device)
                .field("why", why)
                .finish(),
            Told::FilesFailed { message } => f
                .debug_struct("FilesFailed")
                .field("message", message)
                .finish(),
            Told::SecretsInFile => f.write_str("SecretsInFile"),
            Told::Application { kind, key, data } => f
                .debug_struct("Application")
                .field("kind", kind)
                .field("key", &Length(key.len()))
                .field("data", &Length(data.len()))
                .finish(),
        }
    }
}

/// One thing told, kept until there are too many of its kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    /// Stable while the notice is kept: telling the same thing again keeps it.
    pub id: i64,
    /// Which telling this is: telling the same thing again gives the notice a greater one, so
    /// marking seen what was shown never marks what was told since.
    pub rev: i64,
    /// When it was last told, in seconds since the Unix epoch.
    pub at: i64,
    /// Whether it was marked seen since it was last told.
    pub seen: bool,
    pub told: Told,
}

impl Notice {
    /// Finds the entity from a [held notice](Told::Held) in a sync report
    /// from the same library. Use the report from [`crate::Synced::last`]
    /// for the reason and local key at the end of that sync. The key saved
    /// in the notice may have changed or been reused.
    ///
    /// Returns `None` for other notices or if the report does not list this
    /// entity. A match can itself have no known [reason](Held::reason).
    pub fn held_in<'a>(&self, report: &'a SyncReport) -> Option<&'a Held> {
        let Told::Held {
            collection, gid, ..
        } = &self.told
        else {
            return None;
        };
        report
            .applied
            .held
            .iter()
            .find(|row| row.collection == *collection && row.gid == *gid)
    }

    /// Looks up the entity recorded for a field or set conflict in this
    /// library. Returns `None` for other notices, older field notices without
    /// an entity ID, or a missing or changed telling. Marking it seen is fine.
    ///
    /// A local key in the summary may have been reused. After collecting
    /// local changes, use [`Replica::key_for_gid`](fongo_sync_client::sqlite::Replica::key_for_gid)
    /// and read the row in the same transaction as this lookup. The entity
    /// may no longer have a local row. Discard listings after a restore, as
    /// a backup can reuse the same numbers, timestamp and summary.
    pub async fn conflict_gid(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Option<Gid>, NoticesError> {
        if !matches!(self.told, Told::Conflict { .. } | Told::SetConflict { .. }) {
            return Ok(None);
        }
        snapshot(conn, async |conn| {
            if readable(conn).await?.is_none() {
                return Ok(None);
            }
            let row: Option<(String, String)> = sqlx::query_as(
                "SELECT key, data FROM main.fongo_app_notices
                 WHERE id = ?1 AND rev = ?2 AND at = ?3 AND kind = 'conflict'",
            )
            .bind(self.id)
            .bind(self.rev)
            .bind(self.at)
            .fetch_optional(conn)
            .await
            .map_err(NoticesError::Database)?;
            let Some((key, data)) = row else {
                return Ok(None);
            };
            if decode(&data).as_ref() != Some(&self.told) {
                return Ok(None);
            }
            Ok(match &self.told {
                Told::SetConflict { gid, .. } => Some(*gid),
                Told::Conflict {
                    collection, field, ..
                } => serde_json::from_str::<(String, FieldEntity, String)>(&key)
                    .ok()
                    .filter(|(c, _, f)| c == collection && f == field)
                    .and_then(|(_, entity, _)| Gid::from_hex(&entity.gid)),
                _ => None,
            })
        })
        .await
    }

    /// The notice as it was shown, to mark it seen with [`Library::mark_seen`].
    pub fn shown(&self) -> Shown {
        Shown {
            id: self.id,
            rev: self.rev,
        }
    }
}

/// A notice as it was shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shown {
    pub id: i64,
    pub rev: i64,
}

/// The notices as this process last wrote or read them: what [`Library::notices_changed`]
/// streams.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Unseen {
    /// Grows with each telling or mark that changes the notices, in whatever process.
    /// Leaving clears the count and keeps this revision for the next telling.
    pub version: i64,
    /// Notices not marked seen since they were last told.
    pub count: usize,
}

/// What the last round that succeeded found standing, until a later one finds otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Found {
    /// The library this round synced with. Older builds did not save its ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub library: Option<LibraryId>,
    /// When that round ran, in seconds since the Unix epoch.
    pub at: i64,
    /// Reading stopped at a change a later version of the protocol may have written: nothing
    /// after it is read until the application is updated.
    pub needs_update: bool,
    /// Reading stopped at a change from a device the server does not list yet.
    pub blocked: bool,
    /// Entities still waiting at the end of this round ([`Applied::waiting`]).
    /// A successful sync can leave rows waiting. Acknowledging notices does
    /// not change this count. Older builds did not record it (`None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<usize>,
    /// The client needs another round to continue reading or checking the log
    /// ([`SyncReport::more`]). The app normally runs it immediately, but it
    /// may fail or be interrupted. Older reports have no value (`None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub more: Option<bool>,
    /// Another sync was sending local changes when this round tried to send
    /// ([`SyncReport::sending_elsewhere`]). This describes the saved round,
    /// not whether a sender is still running. Older reports have no value (`None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sending_elsewhere: Option<bool>,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum NoticesError {
    /// The notices were laid down by a newer build: only such a build reads or changes them.
    /// Syncs go on, telling nothing.
    #[error("this library's notices were written by a newer version of the application")]
    Newer { found: i64 },
    /// The stored revision is already the largest SQLite integer. The
    /// telling or mark is rolled back so no earlier revision is reused.
    #[error("the library has no notice revisions left")]
    RevisionExhausted,
    #[error("the library's notices could not be read or written")]
    Database(#[source] sqlx::Error),
}

#[derive(Serialize, Deserialize)]
struct StoredSet {
    gid: String,
    fields: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "told", rename_all = "snake_case")]
enum Stored {
    Conflict {
        collection: String,
        key: Option<String>,
        field: String,
        remote_won: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        set: Option<StoredSet>,
    },
    // Also read the original standalone set notice.
    SetConflict {
        collection: String,
        gid: String,
        key: Option<String>,
        fields: Vec<String>,
        remote_won: bool,
    },
    Held {
        collection: String,
        gid: String,
        key: Option<String>,
    },
    TooLarge {
        collection: String,
        key: String,
        field: String,
        bytes: usize,
        max: u64,
    },
    Unsendable {
        collection: String,
        key: String,
        key_bytes: String,
        why: String,
    },
    Copied {
        node: String,
        here: bool,
    },
    Refused {
        seq: u64,
        device: Option<String>,
        why: String,
    },
    FilesFailed {
        message: String,
    },
    SecretsInFile,
    Application {
        kind: String,
        key: String,
        data: String,
    },
}

/// Whether telling the same thing again makes it a new telling, or leaves it as it was kept.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Again {
    /// An event: told again, it is unseen again.
    Retell,
    /// Something that stands: told again with what it was kept with, it keeps its telling and
    /// stays seen if it was, so that what stands across syncs is not told after each one.
    Keep,
}

/// One notice to keep.
pub(crate) struct Telling {
    kind: String,
    key: String,
    data: String,
    again: Again,
    legacy_conflict_key: Option<String>,
    /// A field replayed by the client may already be covered by a set
    /// notice. Match both the key and the full stored summary.
    covered_by: Option<(String, Box<Told>)>,
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}

fn unsent_name(why: Unsent) -> &'static str {
    match why {
        Unsent::NotUtf8 => "not_utf8",
        Unsent::KeyNotUtf8 => "key_not_utf8",
        _ => "other",
    }
}

fn unsent_from(name: &str) -> Option<Unsent> {
    match name {
        "not_utf8" => Some(Unsent::NotUtf8),
        "key_not_utf8" => Some(Unsent::KeyNotUtf8),
        _ => None,
    }
}

fn refusal_name(why: Refusal) -> &'static str {
    match why {
        Refusal::Malformed => "malformed",
        Refusal::WrongLibrary => "wrong_library",
        Refusal::RecoveryKey => "recovery_key",
        Refusal::UnknownDevice => "unknown_device",
        Refusal::BadSignature => "bad_signature",
        Refusal::Undecryptable => "undecryptable",
        Refusal::SteppedPast => "stepped_past",
        _ => "other",
    }
}

fn refusal_from(name: &str) -> Option<Refusal> {
    [
        Refusal::Malformed,
        Refusal::WrongLibrary,
        Refusal::RecoveryKey,
        Refusal::UnknownDevice,
        Refusal::BadSignature,
        Refusal::Undecryptable,
        Refusal::SteppedPast,
    ]
    .into_iter()
    .find(|&why| refusal_name(why) == name)
}

#[derive(Serialize, Deserialize)]
struct FieldEntity {
    gid: String,
}

fn set_key(collection: &str, gid: Gid, fields: &[String]) -> String {
    serde_json::json!([collection, gid.to_hex(), fields]).to_string()
}

impl Telling {
    pub(crate) fn of(told: &Told, again: Again) -> Telling {
        let (kind, key, stored) = match told.clone() {
            Told::Conflict {
                collection,
                key,
                field,
                remote_won,
            } => (
                "conflict".to_string(),
                serde_json::json!([collection, key, field]).to_string(),
                Stored::Conflict {
                    collection,
                    key,
                    field,
                    remote_won,
                    set: None,
                },
            ),
            // Share the retention rule for unseen conflicts. An array of
            // fields in the key is distinct from a single field's string.
            Told::SetConflict {
                collection,
                gid,
                key,
                fields,
                remote_won,
            } => (
                "conflict".to_string(),
                set_key(&collection, gid, &fields),
                // Earlier readers show a field conflict and ignore the set.
                Stored::Conflict {
                    collection,
                    key,
                    field: fields.first().cloned().unwrap_or_default(),
                    remote_won,
                    set: Some(StoredSet {
                        gid: gid.to_hex(),
                        fields,
                    }),
                },
            ),
            Told::Held {
                collection,
                gid,
                key,
            } => (
                "held".to_string(),
                serde_json::json!([collection, gid.to_hex()]).to_string(),
                Stored::Held {
                    collection,
                    gid: gid.to_hex(),
                    key,
                },
            ),
            Told::TooLarge {
                collection,
                key,
                field,
                bytes,
                max,
            } => (
                "too_large".to_string(),
                serde_json::json!([collection, key]).to_string(),
                Stored::TooLarge {
                    collection,
                    key,
                    field,
                    bytes,
                    max,
                },
            ),
            Told::Unsendable {
                collection,
                key,
                key_bytes,
                why,
            } => (
                "unsendable".to_string(),
                serde_json::json!([collection, hex(&key_bytes)]).to_string(),
                Stored::Unsendable {
                    collection,
                    key,
                    key_bytes: hex(&key_bytes),
                    why: unsent_name(why).to_string(),
                },
            ),
            Told::Copied { node, here } => (
                "copied".to_string(),
                node.to_hex(),
                Stored::Copied {
                    node: node.to_hex(),
                    here,
                },
            ),
            Told::Refused { seq, device, why } => (
                "refused".to_string(),
                seq.to_string(),
                Stored::Refused {
                    seq,
                    device: device.map(|d| hex(&d.0)),
                    why: refusal_name(why).to_string(),
                },
            ),
            Told::FilesFailed { message } => (
                "files_failed".to_string(),
                String::new(),
                Stored::FilesFailed { message },
            ),
            Told::SecretsInFile => (
                "secrets_in_file".to_string(),
                String::new(),
                Stored::SecretsInFile,
            ),
            Told::Application { kind, key, data } => (
                format!("{APPLICATION}{kind}"),
                key.clone(),
                Stored::Application { kind, key, data },
            ),
        };
        Telling {
            kind,
            key,
            data: serde_json::to_string(&stored).unwrap_or_default(),
            again,
            legacy_conflict_key: None,
            covered_by: None,
        }
    }
}

fn told_from(stored: Stored) -> Option<Told> {
    Some(match stored {
        Stored::Conflict {
            collection,
            key,
            field,
            remote_won,
            set: None,
        } => Told::Conflict {
            collection,
            key,
            field,
            remote_won,
        },
        Stored::Conflict {
            collection,
            key,
            remote_won,
            set: Some(StoredSet { gid, fields }),
            ..
        }
        | Stored::SetConflict {
            collection,
            gid,
            key,
            fields,
            remote_won,
        } => Told::SetConflict {
            collection,
            gid: Gid::from_hex(&gid)?,
            key,
            fields,
            remote_won,
        },
        Stored::Held {
            collection,
            gid,
            key,
        } => Told::Held {
            collection,
            gid: Gid::from_hex(&gid)?,
            key,
        },
        Stored::TooLarge {
            collection,
            key,
            field,
            bytes,
            max,
        } => Told::TooLarge {
            collection,
            key,
            field,
            bytes,
            max,
        },
        Stored::Unsendable {
            collection,
            key,
            key_bytes,
            why,
        } => Told::Unsendable {
            collection,
            key,
            key_bytes: unhex(&key_bytes)?,
            why: unsent_from(&why)?,
        },
        Stored::Copied { node, here } => Told::Copied {
            node: Gid::from_hex(&node)?,
            here,
        },
        Stored::Refused { seq, device, why } => Told::Refused {
            seq,
            device: match device {
                Some(device) => Some(DeviceId(unhex(&device)?.try_into().ok()?)),
                None => None,
            },
            why: refusal_from(&why)?,
        },
        Stored::FilesFailed { message } => Told::FilesFailed { message },
        Stored::SecretsInFile => Told::SecretsInFile,
        Stored::Application { kind, key, data } => Told::Application { kind, key, data },
    })
}

fn too_large(rows: &[TooLarge], out: &mut Vec<Telling>) {
    for row in rows {
        let told = Told::TooLarge {
            collection: row.collection.clone(),
            key: row.key.clone(),
            field: row.field.clone(),
            bytes: row.bytes,
            max: row.max,
        };
        out.push(Telling::of(&told, Again::Keep));
    }
}

fn unsendable(rows: &[Unsendable], out: &mut Vec<Telling>) {
    for row in rows {
        let told = Told::Unsendable {
            collection: row.collection.clone(),
            key: row.key.clone(),
            key_bytes: row.key_bytes.clone(),
            why: row.why,
        };
        out.push(Telling::of(&told, Again::Keep));
    }
}

fn conflicts(applied: &Applied, replay: Option<&Registry>, out: &mut Vec<Telling>) {
    let again = if replay.is_some() {
        Again::Keep
    } else {
        Again::Retell
    };
    for c in &applied.conflicts {
        let told = Told::Conflict {
            collection: c.collection.clone(),
            key: c.key.clone(),
            field: c.field.clone(),
            remote_won: c.remote_won,
        };
        let mut telling = Telling::of(&told, again);
        // Local keys can be absent or reused. Keep them in the public
        // summary, but use a distinct key shape for entity identity.
        let key = serde_json::json!([
            c.collection,
            FieldEntity {
                gid: c.gid.to_hex()
            },
            c.field
        ])
        .to_string();
        let legacy = std::mem::replace(&mut telling.key, key);
        if replay.is_some() {
            telling.legacy_conflict_key = Some(legacy);
        }
        // After a failed send the client can replay the reporting fields
        // individually. A new partial conflict from an apply must always
        // be told, even if a previous whole set had the same winner.
        if let Some(fields) = replay
            .and_then(|r| {
                r.collections()
                    .iter()
                    .find(|group| group.name == c.collection)
            })
            .and_then(|group| group.together.iter().find(|set| set.contains(&c.field)))
        {
            telling.covered_by = Some((
                set_key(&c.collection, c.gid, fields),
                Box::new(Told::SetConflict {
                    collection: c.collection.clone(),
                    gid: c.gid,
                    key: c.key.clone(),
                    fields: fields.clone(),
                    remote_won: c.remote_won,
                }),
            ));
        }
        out.push(telling);
    }
    for set in &applied.set_conflicts {
        let told = Told::SetConflict {
            collection: set.collection.clone(),
            gid: set.gid,
            key: set.key.clone(),
            fields: set.fields.iter().map(|f| f.field.clone()).collect(),
            remote_won: set.remote_won,
        };
        out.push(Telling::of(&told, again));
    }
}

/// What one apply tells, kept in its transaction.
pub(crate) fn of_applied(applied: &Applied) -> Vec<Telling> {
    let mut out = Vec::new();
    conflicts(applied, None, &mut out);
    for held in &applied.held {
        let told = Told::Held {
            collection: held.collection.clone(),
            gid: held.gid,
            key: held.key.clone(),
        };
        out.push(Telling::of(&told, Again::Keep));
    }
    for shared in &applied.shared {
        let told = Told::Copied {
            node: shared.node,
            here: shared.here,
        };
        out.push(Telling::of(&told, Again::Retell));
    }
    too_large(&applied.too_large, &mut out);
    unsendable(&applied.unsendable, &mut out);
    out
}

/// What one step of collecting tells, kept in its transaction.
pub(crate) fn of_collected(collected: &Collected) -> Vec<Telling> {
    let mut out = Vec::new();
    too_large(&collected.too_large, &mut out);
    unsendable(&collected.unsendable, &mut out);
    out
}

/// What the envelopes one transaction skipped tell, kept in it. A place in the log is told once,
/// though the log is read again from its start; another library's log has places of its own.
pub(crate) fn of_refused(refused: &[Refused], library: LibraryId) -> Vec<Telling> {
    refused
        .iter()
        .map(|one| {
            let told = Told::Refused {
                seq: one.seq,
                device: one.device,
                why: one.reason,
            };
            let mut telling = Telling::of(&told, Again::Keep);
            telling.key = serde_json::json!([hex(&library.0), one.seq]).to_string();
            telling
        })
        .collect()
}

/// What a round that succeeded tells beyond its applies: its conflicts as it leaves them, which
/// the applies kept already unless the client kept them, or an apply's key for one has changed
/// since; and files that failed.
pub(crate) fn of_round(report: &SyncReport, registry: &Registry) -> Vec<Telling> {
    let mut out = Vec::new();
    conflicts(&report.applied, Some(registry), &mut out);
    if let Some(message) = &report.files.failed {
        let told = Told::FilesFailed {
            message: message.clone(),
        };
        out.push(Telling::of(&told, Again::Retell));
    }
    out
}

pub(crate) fn found_of(report: &SyncReport, at: i64, library: LibraryId) -> Found {
    Found {
        library: Some(library),
        at,
        needs_update: report.newer.is_some(),
        blocked: report.blocked.is_some(),
        waiting: Some(report.applied.waiting),
        more: Some(report.more),
        sending_elsewhere: Some(report.sending_elsewhere),
    }
}

/// Lays down the notices' tables where they are not.
pub(crate) async fn create(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    sqlx::query("CREATE TABLE IF NOT EXISTS main.fongo_app_meta (key TEXT PRIMARY KEY NOT NULL, value) WITHOUT ROWID")
    .execute(&mut *conn)
    .await?;
    // A later layout may have retired the notice table or either key.
    let layout: Option<i64> =
        sqlx::query_scalar("SELECT (SELECT value FROM main.fongo_app_meta WHERE key = ?)")
            .bind(LAYOUT_KEY)
            .fetch_one(&mut *conn)
            .await?;
    if layout.is_some_and(|found| found > LAYOUT) {
        return Ok(());
    }
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS main.fongo_app_notices (
           id INTEGER PRIMARY KEY,
           kind TEXT NOT NULL,
           key TEXT NOT NULL,
           rev INTEGER NOT NULL,
           seen INTEGER NOT NULL DEFAULT 0,
           at INTEGER NOT NULL,
           data TEXT NOT NULL,
           UNIQUE (kind, key)
         )",
    )
    .execute(&mut *conn)
    .await?;
    // SQLite includes the rowid (the notice ID) after the revision.
    sqlx::query("CREATE INDEX IF NOT EXISTS main.fongo_app_notices_rev ON fongo_app_notices (rev)")
        .execute(&mut *conn)
        .await?;
    // Acknowledged conflicts can remain until the next conflict arrives.
    // Count and page unread candidates without scanning that history.
    sqlx::query("CREATE INDEX IF NOT EXISTS main.fongo_app_unread ON fongo_app_notices (id) WHERE seen < rev")
    .execute(&mut *conn)
    .await?;
    // A page in display order must also skip acknowledged entries
    // within one large revision. SQLite uses the notice ID as the tie-breaker.
    sqlx::query("CREATE INDEX IF NOT EXISTS main.fongo_app_unread_rev ON fongo_app_notices (rev) WHERE seen < rev")
    .execute(&mut *conn)
    .await?;
    // Only acknowledged conflicts can be evicted. The unread backlog
    // is unbounded and need not occupy this index.
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS main.fongo_app_seen_conflicts ON fongo_app_notices (kind, rev)
         WHERE kind = 'conflict' AND seen >= rev",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query("INSERT OR IGNORE INTO main.fongo_app_meta (key, value) VALUES (?1, ?2), (?3, 0)")
        .bind(LAYOUT_KEY)
        .bind(LAYOUT)
        .bind(VERSION_KEY)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Removes the notices and what the last round found, whatever their layout, in one
/// transaction. The version stays, in a table of this layout holding nothing else, so that no
/// telling after it takes the revision of one shown before it, and a mark made before it marks
/// none told after.
///
/// With `keep_untold`, those [`untold`] counts stay, for a leave that gives nothing up: it found none
/// before it asked the credential store to remove the identity, and one told since was not shown.
/// Notices of a newer layout then all stay, and it fails.
pub(crate) async fn forget(
    conn: &mut SqliteConnection,
    keep_untold: bool,
) -> Result<(), NoticesError> {
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(NoticesError::Database)?;
    if keep_untold && untold(&mut tx).await? > 0 {
        forget_told(&mut tx).await
    } else {
        forget_all(&mut tx).await
    }
    .map_err(NoticesError::Database)?;
    tx.commit().await.map_err(NoticesError::Database)
}

/// Removes all but the notices [`untold`] counts. The version goes on, since a count published at
/// one version is taken to hold for as long as it stands.
async fn forget_told(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM main.{NOTICES} WHERE NOT ({UNTOLD})"
    )))
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM main.fongo_app_meta WHERE key = ?")
        .bind(FOUND_KEY)
        .execute(&mut *conn)
        .await?;
    let version: i64 = sqlx::query_scalar("SELECT value FROM main.fongo_app_meta WHERE key = ?")
        .bind(VERSION_KEY)
        .fetch_one(&mut *conn)
        .await?;
    set_version(conn, version.saturating_add(1)).await
}

async fn forget_all(conn: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    let meta: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(META)
            .fetch_one(&mut *conn)
            .await?;
    let version: Option<i64> = if meta > 0 {
        Some(
            sqlx::query_scalar("SELECT coalesce((SELECT CAST(value AS INTEGER) FROM main.fongo_app_meta WHERE key = ?), 0)")
            .bind(VERSION_KEY)
            .fetch_one(&mut *conn)
            .await?,
        )
    } else {
        None
    };
    for sql in [
        "DROP TABLE IF EXISTS main.fongo_app_notices",
        "DROP TABLE IF EXISTS main.fongo_app_meta",
    ] {
        sqlx::query(sql).execute(&mut *conn).await?;
    }
    if let Some(version) = version {
        sqlx::query(
            "CREATE TABLE main.fongo_app_meta (key TEXT PRIMARY KEY NOT NULL, value) WITHOUT ROWID",
        )
        .execute(&mut *conn)
        .await?;
        sqlx::query("INSERT INTO main.fongo_app_meta (key, value) VALUES (?1, ?2), (?3, ?4)")
            .bind(LAYOUT_KEY)
            .bind(LAYOUT)
            .bind(VERSION_KEY)
            .bind(version)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Which notices [`untold`] counts. The kinds it leaves out are named, so that one only a newer
/// build knows counts.
const UNTOLD: &str = "seen < rev AND kind NOT IN
    ('held', 'too_large', 'unsendable', 'copied', 'files_failed', 'secrets_in_file')";

/// How many notices not marked seen tell what nothing else does: a conflict, an envelope refused, or
/// what the application told. The others say how things stand, which the rows held back, the files
/// and the device's identity show by themselves. One only a newer build can read counts too, as a
/// leave would drop it for that build as well.
pub(crate) async fn untold(conn: &mut SqliteConnection) -> Result<u64, NoticesError> {
    let Some(version) = readable(conn).await? else {
        return Ok(0);
    };
    let count: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM main.{NOTICES} WHERE {UNTOLD} AND rev <= ?1"
    )))
    .bind(version)
    .fetch_one(conn)
    .await
    .map_err(NoticesError::Database)?;
    Ok(u64::try_from(count).unwrap_or(0))
}

/// After leave, only the metadata table survives. Reading the revision
/// must neither reset it to zero nor lay down the notices again.
#[derive(Default)]
struct Standing {
    version: i64,
    has_notices: bool,
}

async fn standing(conn: &mut SqliteConnection) -> Result<Standing, NoticesError> {
    let (meta, has_notices): (bool, bool) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = ?1),
                EXISTS(SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = ?2)",
    )
    .bind(META)
    .bind(NOTICES)
    .fetch_one(&mut *conn)
    .await
    .map_err(NoticesError::Database)?;
    if !meta {
        return Ok(Standing::default());
    }
    let row = sqlx::query("SELECT (SELECT value FROM main.fongo_app_meta WHERE key = ?1), (SELECT value FROM main.fongo_app_meta WHERE key = ?2)")
    .bind(LAYOUT_KEY)
    .bind(VERSION_KEY)
    .fetch_one(conn)
    .await
    .map_err(NoticesError::Database)?;
    if let Some(found) = row
        .try_get::<Option<i64>, _>(0)
        .map_err(NoticesError::Database)?
        && found > LAYOUT
    {
        return Err(NoticesError::Newer { found });
    }
    Ok(Standing {
        version: row
            .try_get::<Option<i64>, _>(1)
            .map_err(NoticesError::Database)?
            .unwrap_or(0),
        has_notices,
    })
}

async fn readable(conn: &mut SqliteConnection) -> Result<Option<i64>, NoticesError> {
    let state = standing(conn).await?;
    Ok(state.has_notices.then_some(state.version))
}

/// The version, with the tables laid down where they are not; a version a leave kept goes on.
async fn writable(conn: &mut SqliteConnection) -> Result<i64, NoticesError> {
    if let Some(version) = readable(conn).await? {
        return Ok(version);
    }
    create(conn).await.map_err(NoticesError::Database)?;
    Ok(readable(conn).await?.unwrap_or(0))
}

fn next_revision(version: i64) -> Result<i64, NoticesError> {
    version
        .checked_add(1)
        .ok_or(NoticesError::RevisionExhausted)
}

async fn set_version(conn: &mut SqliteConnection, version: i64) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE main.fongo_app_meta SET value = ?2 WHERE key = ?1")
        .bind(VERSION_KEY)
        .bind(version)
        .execute(conn)
        .await
        .map(drop)
}

/// Keeps `tellings`, at `at`, in the transaction open on `conn`, all with one new telling; where
/// the notices are a newer build's, keeps nothing. Answers the telling, where any notice changed.
pub(crate) async fn keep(
    conn: &mut SqliteConnection,
    tellings: &[Telling],
    at: i64,
) -> Result<Option<i64>, NoticesError> {
    if tellings.is_empty() {
        return Ok(None);
    }
    let rev = match writable(conn).await {
        Ok(version) => next_revision(version)?,
        Err(NoticesError::Newer { found }) => {
            tracing::warn!(found, "the notices are a newer build's: nothing is told");
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    let mut changed = 0;
    let mut kinds: Vec<&str> = Vec::new();
    for t in tellings {
        if let Some((key, expected)) = &t.covered_by {
            // Compare the notice itself across serialization versions.
            let saved: Option<String> = sqlx::query_scalar(
                "SELECT data FROM main.fongo_app_notices WHERE kind = 'conflict' AND key = ?1",
            )
            .bind(key)
            .fetch_optional(&mut *conn)
            .await
            .map_err(NoticesError::Database)?;
            if saved.as_deref().and_then(decode).as_ref() == Some(expected.as_ref()) {
                continue;
            }
        }
        if let Some(legacy) = &t.legacy_conflict_key {
            // A previous build may have kept this conflict before a failed
            // send. Adopt an exact replay once, preserving id, rev and seen.
            // Fresh applies cannot safely infer an old notice's entity.
            sqlx::query(
                "UPDATE OR IGNORE main.fongo_app_notices SET key = ?1
                 WHERE kind = 'conflict' AND key = ?2 AND data = ?3",
            )
            .bind(&t.key)
            .bind(legacy)
            .bind(&t.data)
            .execute(&mut *conn)
            .await
            .map_err(NoticesError::Database)?;
        }
        let only_changed = match t.again {
            Again::Retell => "",
            Again::Keep => "WHERE data IS NOT excluded.data",
        };
        changed += sqlx::query(AssertSqlSafe(format!("INSERT INTO main.{NOTICES} (kind, key, rev, seen, at, data) VALUES (?1, ?2, ?3, 0, ?4, ?5)
             ON CONFLICT (kind, key) DO UPDATE
             SET rev = excluded.rev, at = excluded.at, data = excluded.data {only_changed}")))
        .bind(&t.kind)
        .bind(&t.key)
        .bind(rev)
        .bind(at)
        .bind(&t.data)
        .execute(&mut *conn)
        .await
        .map_err(NoticesError::Database)?
        .rows_affected();
        if !kinds.contains(&t.kind.as_str()) {
            kinds.push(&t.kind);
        }
    }
    if changed == 0 {
        return Ok(None);
    }
    set_version(conn, rev)
        .await
        .map_err(NoticesError::Database)?;
    let bound = i64::try_from(NOTICES_KEPT_PER_KIND).unwrap_or(i64::MAX);
    for kind in kinds {
        if kind == "conflict" {
            // Count unread entries only until they fill the allowance.
            // Keep the newest seen entries that fit in the remaining places.
            sqlx::query(
                "DELETE FROM main.fongo_app_notices WHERE id IN (
                   SELECT id FROM main.fongo_app_notices
                    WHERE kind = 'conflict' AND seen >= rev
                    ORDER BY rev DESC, id DESC LIMIT -1 OFFSET (
                      SELECT ?1 - count(*) FROM (
                        SELECT 1 FROM main.fongo_app_notices
                         WHERE kind = 'conflict' AND seen < rev LIMIT ?1)))",
            )
            .bind(bound)
            .execute(&mut *conn)
            .await
            .map_err(NoticesError::Database)?;
        } else {
            sqlx::query("DELETE FROM main.fongo_app_notices WHERE id IN (
                   SELECT id FROM main.fongo_app_notices WHERE kind = ?1
                    ORDER BY seen >= rev DESC, rev, id
                    LIMIT max(0, (SELECT count(*) FROM main.fongo_app_notices WHERE kind = ?1) - ?2))")
            .bind(kind)
            .bind(bound)
            .execute(&mut *conn)
            .await
            .map_err(NoticesError::Database)?;
        }
    }
    Ok(Some(rev))
}

/// Records what the round that succeeded found standing, in the transaction open on `conn`.
pub(crate) async fn keep_found(
    conn: &mut SqliteConnection,
    found: &Found,
) -> Result<(), NoticesError> {
    match writable(conn).await {
        Ok(_) => {}
        Err(NoticesError::Newer { .. }) => return Ok(()),
        Err(error) => return Err(error),
    }
    sqlx::query(
        "INSERT INTO main.fongo_app_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
    )
    .bind(FOUND_KEY)
    .bind(serde_json::to_string(found).unwrap_or_default())
    .execute(conn)
    .await
    .map(drop)
    .map_err(NoticesError::Database)
}

/// A leave can drop the tables after the layout check, and a telling
/// can change the count after the revision has been read. Even independent
/// openers must see the entire result from one database snapshot. A caller's
/// transaction is one already. Beginning a savepoint in it would let a call
/// dropped there roll the caller's transaction back (sqlx 0.9).
async fn snapshot<T>(
    conn: &mut SqliteConnection,
    read: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, NoticesError>,
) -> Result<T, NoticesError> {
    if conn.is_in_transaction() {
        return read(conn).await;
    }
    let mut tx = conn.begin().await.map_err(NoticesError::Database)?;
    let value = read(&mut tx).await?;
    tx.commit().await.map_err(NoticesError::Database)?;
    Ok(value)
}

async fn unseen(
    conn: &mut SqliteConnection,
    previous: Option<Unseen>,
) -> Result<Unseen, NoticesError> {
    let Standing {
        version,
        has_notices,
    } = standing(conn).await?;
    if !has_notices {
        return Ok(Unseen { version, count: 0 });
    }
    // A telling or acknowledgement advances the revision. Leaving drops
    // the notices but keeps that revision, and the table can already have
    // been recreated by the time another process looks.
    if let Some(last) = previous
        && version > 0
        && last.version == version
    {
        if last.count == 0
            || sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM main.fongo_app_notices)")
                .fetch_one(conn)
                .await
                .map_err(NoticesError::Database)?
        {
            return Ok(last);
        }
        return Ok(Unseen { version, count: 0 });
    }
    let count = count_unread(conn, version, None).await?;
    Ok(Unseen { version, count })
}

async fn count_unread(
    conn: &mut SqliteConnection,
    version: i64,
    kind: Option<&str>,
) -> Result<usize, NoticesError> {
    let mut count = 0;
    // No display order is needed for the badge. Map to () so the result
    // takes constant space even with an unbounded unread conflict history.
    let filter = if kind.is_some() { " AND kind = ?2" } else { "" };
    let sql = format!("SELECT data FROM main.{NOTICES} WHERE seen < rev AND rev <= ?1{filter}");
    let mut query = sqlx::query(AssertSqlSafe(sql)).bind(version);
    if let Some(kind) = kind {
        query = query.bind(kind);
    }
    query
        .try_map(|row: sqlx::sqlite::SqliteRow| {
            if decode(row.try_get(0)?).is_some() {
                count += 1;
            }
            Ok(())
        })
        .fetch_all(conn)
        .await
        .map_err(NoticesError::Database)?;
    Ok(count)
}

pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

impl<H: Hooks> Library<H> {
    /// The notices kept, newest first. These include rows held back during local
    /// collection, even offline, what syncs of this library told on this device
    /// in any process, and what the application told ([`Library::tell`]), each kind
    /// kept to [`NOTICES_KEPT_PER_KIND`]. Each is kept in the transaction that found it: an
    /// apply's conflicts with the apply, and an envelope skipped with the client's cursor past it,
    /// so that none is lost to a round that fails later, and what a round found as a whole once it
    /// has succeeded. Leaving sync forgets them. One a newer build told, of a kind this build does
    /// not know, is left out.
    ///
    /// They are kept in two tables of the database, `fongo_app_notices` and `fongo_app_meta`,
    /// which an open of a synced library, a create, a join or the first telling lays down. Their
    /// names are reserved to the kernel, whose change capture never sees them. Leaving sync drops
    /// the notices, and keeps of `fongo_app_meta` only the last telling's number, so that a mark
    /// made before the leave marks none told after it.
    pub async fn notices(&self) -> Result<Vec<Notice>, NoticesError> {
        self.notices_page(None, usize::MAX).await
    }

    /// Returns up to `limit` visible notices, newest first. Pass `None` for
    /// the first page and [`Notice::shown`] of the last item for the next.
    /// A shorter page ends the listing. Zero requests no entries.
    ///
    /// Each call reads one snapshot. A notice told again between calls moves
    /// to the front. Refresh from the beginning to see new tellings, and
    /// discard saved positions after restoring a backup.
    pub async fn notices_page(
        &self,
        before: Option<Shown>,
        limit: usize,
    ) -> Result<Vec<Notice>, NoticesError> {
        self.notice_page(before, limit, Listing::All).await
    }

    /// Returns up to `limit` visible unseen notices, newest first, with the
    /// same cursor rules as [`Self::notices_page`]. Reading leaves them unseen.
    /// Pass the displayed entries to [`Self::mark_seen_if_unchanged`]. The
    /// last entry's cursor still works after marking the page seen.
    /// A notice told again moves to the front, so refresh from `None` to see it.
    pub async fn unseen_notices_page(
        &self,
        before: Option<Shown>,
        limit: usize,
    ) -> Result<Vec<Notice>, NoticesError> {
        self.notice_page(before, limit, Listing::Unseen).await
    }

    async fn notice_page(
        &self,
        before: Option<Shown>,
        limit: usize,
        listing: Listing,
    ) -> Result<Vec<Notice>, NoticesError> {
        let mut conn = self.connect().await.map_err(NoticesError::Database)?;
        let listed = snapshot(&mut conn, async |conn| {
            list(conn, before, limit, listing).await
        })
        .await;
        let _ = conn.close().await;
        listed
    }

    /// Marks these notices seen, as they were shown: one told again since stays unseen, as does
    /// one no longer kept, which is not an error. A restored backup can reuse
    /// both numbers in [`Shown`]. Use [`Self::mark_seen_if_unchanged`] for
    /// dialogs that may stay open across a restore.
    pub async fn mark_seen(&self, shown: &[Shown]) -> Result<(), NoticesError> {
        self.mark(Mark::These(shown)).await
    }

    /// Marks only notices whose ID, revision, timestamp and decoded content
    /// still match the listing. Pass the original entries from [`Self::notices`].
    /// Checks and marks share a write transaction. A changed or missing notice
    /// is skipped without preventing other matches from being marked.
    ///
    /// Identical notices with the same timestamp and numbers cannot be
    /// distinguished after a restore. Discard open dialogs on restore if
    /// every occurrence requires a separate acknowledgement.
    pub async fn mark_seen_if_unchanged(&self, notices: &[Notice]) -> Result<(), NoticesError> {
        self.mark(Mark::Unchanged(notices)).await
    }

    /// Marks seen the notices this build can list through `up_to`, the greatest
    /// `rev` the listing showed. Newer and unrecognized notices stay unseen.
    pub async fn mark_all_seen(&self, up_to: i64) -> Result<(), NoticesError> {
        self.mark(Mark::UpTo(up_to)).await
    }

    /// Tells one of the application's own notices, of the application's `kind`: telling the
    /// same `kind` and `key` again replaces its `data` and makes it unseen again. Answers it as
    /// told, to mark it seen.
    pub async fn tell(&self, kind: &str, key: &str, data: &str) -> Result<Shown, NoticesError> {
        let told = Told::Application {
            kind: kind.to_string(),
            key: key.to_string(),
            data: data.to_string(),
        };
        let telling = Telling::of(&told, Again::Retell);
        let _notices = self.notice_turn.lock().await;
        let mut conn = self.connect().await.map_err(NoticesError::Database)?;
        let shown = self.tell_and_refresh(&mut conn, &telling).await;
        let _ = conn.close().await;
        shown
    }

    /// How many notices this build can list are unseen, with the revision from the same snapshot.
    /// Updates [`Library::notices_changed`] on this opening and its clones. An application
    /// whose syncs run in another process can ask from time to time. This reads
    /// the notices even if the revision is unchanged, as after restoring a backup.
    pub async fn unseen(&self) -> Result<Unseen, NoticesError> {
        let _notices = self.notice_turn.lock().await;
        let mut conn = self.connect().await.map_err(NoticesError::Database)?;
        // An explicit read always checks the stored notices, even after
        // a database restore that reused a revision.
        let read = self.read_unseen(&mut conn, None).await;
        let _ = conn.close().await;
        read
    }

    /// Starts with the count and revision read at open, or zeroes when they could
    /// not be read. This library and its clones update the stream when they tell,
    /// mark, collect, sync or leave. Automatic refreshes reuse the count at the
    /// same revision. Call [`Library::unseen`] after restoring a backup, to pick up
    /// changes by another opening or process, or to check for a read error.
    pub fn notices_changed(&self) -> tokio::sync::watch::Receiver<Unseen> {
        self.unseen_sender().subscribe()
    }

    /// What the last round that succeeded found standing, in whatever process it ran; `None`
    /// before one has, and after leaving sync. After a move this may still
    /// describe the previous library. Use [`Self::found_for`] to check the ID.
    pub async fn found(&self) -> Result<Option<Found>, NoticesError> {
        let mut conn = self.connect().await.map_err(NoticesError::Database)?;
        let found = snapshot(&mut conn, found_on).await;
        let _ = conn.close().await;
        found
    }

    /// The last successful round saved in this database, only if it names
    /// `library`. Pass the active identity's library ID. Returns `None` if
    /// there is no report, the last round synced a different library, or
    /// an older build saved it without an ID.
    pub async fn found_for(&self, library: LibraryId) -> Result<Option<Found>, NoticesError> {
        Ok(self
            .found()
            .await?
            .filter(|found| found.library == Some(library)))
    }

    pub(crate) async fn publish_unseen(&self, conn: &mut SqliteConnection) {
        let _notices = self.notice_turn.lock().await;
        let _ = self.refresh_unseen(conn).await;
    }

    /// Under the notice turn, so a slower reader cannot publish an older
    /// snapshot over a later one.
    pub(crate) async fn refresh_unseen(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Unseen, NoticesError> {
        let previous = *self.unseen_sender().borrow();
        self.read_unseen(conn, Some(previous)).await
    }

    async fn read_unseen(
        &self,
        conn: &mut SqliteConnection,
        previous: Option<Unseen>,
    ) -> Result<Unseen, NoticesError> {
        let read = snapshot(conn, async |conn| unseen(conn, previous).await).await?;
        if *self.unseen_sender().borrow() != read {
            self.unseen_sender().send_replace(read);
        }
        Ok(read)
    }

    async fn mark(&self, mark: Mark<'_>) -> Result<(), NoticesError> {
        let _notices = self.notice_turn.lock().await;
        let mut conn = self.connect().await.map_err(NoticesError::Database)?;
        let result = self.mark_and_refresh(&mut conn, mark).await;
        let _ = conn.close().await;
        result
    }

    async fn mark_and_refresh(
        &self,
        conn: &mut SqliteConnection,
        mark: Mark<'_>,
    ) -> Result<(), NoticesError> {
        // Restore-sensitive marks must recount even when the revision matches.
        let previous =
            (!matches!(mark, Mark::Unchanged(_))).then(|| *self.unseen_sender().borrow());
        let marked = mark_on(conn, mark, previous).await;
        // Recheck the revision after commit. Another writer can already have
        // changed the inbox, or a leave can have cleared it at the same revision.
        let _ = self
            .read_unseen(conn, marked.as_ref().copied().unwrap_or(previous))
            .await;
        marked.map(drop)
    }

    async fn tell_and_refresh(
        &self,
        conn: &mut SqliteConnection,
        telling: &Telling,
    ) -> Result<Shown, NoticesError> {
        let previous = *self.unseen_sender().borrow();
        let result = tell_with_badge(conn, telling, Some(previous)).await;
        let candidate = result.as_ref().map_or(Some(previous), |(_, badge)| *badge);
        let _ = self.read_unseen(conn, candidate).await;
        result.map(|(shown, _)| shown)
    }

    /// Tells `told` on `conn`, outside any transaction, logging a failure.
    pub(crate) async fn tell_quietly(&self, conn: &mut SqliteConnection, told: &Told) {
        let _notices = self.notice_turn.lock().await;
        if let Err(error) = self
            .tell_and_refresh(conn, &Telling::of(told, Again::Keep))
            .await
        {
            tracing::warn!(%error, "a notice could not be kept");
        }
    }
}

enum Mark<'a> {
    These(&'a [Shown]),
    Unchanged(&'a [Notice]),
    UpTo(i64),
}

fn decode(data: &str) -> Option<Told> {
    told_from(serde_json::from_str(data).ok()?)
}

#[derive(Clone, Copy)]
enum Listing {
    All,
    Unseen,
}

/// Seek by revision and ID even within a large telling. Advance past every
/// row examined, including notices only a newer build understands.
async fn scan_page(
    conn: &mut SqliteConnection,
    listing: Listing,
    up_to: i64,
    before: Option<Shown>,
    take: usize,
    mut visit: impl FnMut(Shown, &sqlx::sqlite::SqliteRow) -> Result<(), sqlx::Error> + Send,
) -> Result<Option<Shown>, NoticesError> {
    let filter = match listing {
        Listing::All => "",
        Listing::Unseen => "AND seen < rev",
    };
    let comparison = if before.is_some() { "<" } else { "<=" };
    let position = before.unwrap_or(Shown {
        rev: up_to,
        id: i64::MAX,
    });
    let mut last = None;
    // A tuple comparison can scan every preceding ID in a large telling.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT id, rev, seen, at, data FROM main.{NOTICES}
         WHERE rev = ?1 AND id {comparison} ?2 {filter}
         UNION ALL
         SELECT id, rev, seen, at, data FROM main.{NOTICES} WHERE rev < ?1 {filter}
         ORDER BY rev DESC, id DESC LIMIT ?3"
    )))
    .bind(position.rev)
    .bind(position.id)
    .bind(i64::try_from(take).unwrap_or(i64::MAX))
    .try_map(|row: sqlx::sqlite::SqliteRow| {
        let shown = Shown {
            id: row.try_get(0)?,
            rev: row.try_get(1)?,
        };
        last = Some(shown);
        visit(shown, &row)
    })
    .fetch_all(conn)
    .await
    .map_err(NoticesError::Database)?;
    Ok(if rows.len() == take { last } else { None })
}

async fn list(
    conn: &mut SqliteConnection,
    mut before: Option<Shown>,
    limit: usize,
    listing: Listing,
) -> Result<Vec<Notice>, NoticesError> {
    if readable(conn).await?.is_none() || limit == 0 {
        return Ok(Vec::new());
    }
    let mut notices = Vec::new();
    let mut take = limit;
    loop {
        before = scan_page(
            conn,
            listing,
            i64::MAX,
            before,
            take,
            |Shown { id, rev }, row| {
                if notices.len() < limit
                    && let Some(told) = decode(row.try_get(4)?)
                {
                    notices.push(Notice {
                        id,
                        rev,
                        at: row.try_get(3)?,
                        seen: row.try_get::<i64, _>(2)? >= rev,
                        told,
                    });
                }
                Ok(())
            },
        )
        .await?;
        if notices.len() == limit || before.is_none() {
            return Ok(notices);
        }
        // Unknown notices do not fill a page. Skip long runs of them
        // without issuing one query per row for small page sizes.
        take = (limit - notices.len()).max(64);
    }
}

async fn tell_with_badge(
    conn: &mut SqliteConnection,
    telling: &Telling,
    previous: Option<Unseen>,
) -> Result<(Shown, Option<Unseen>), NoticesError> {
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(NoticesError::Database)?;
    let version = readable(&mut tx).await?;
    // A single telling can replace an unread notice, reopen a seen one,
    // or evict another of the same kind. Count that kind on both sides
    // when two bounded scans cost less than revisiting a large inbox.
    let other = if let Some(last) = previous
        && version == Some(last.version)
        && last.version > 0
        && last.count > 2 * NOTICES_KEPT_PER_KIND
        && telling.kind != "conflict"
    {
        // Leave can clear and recreate the table at the same revision.
        let current = unseen(&mut tx, Some(last)).await?;
        let before = count_unread(&mut tx, last.version, Some(&telling.kind)).await?;
        current.count.checked_sub(before)
    } else {
        None
    };
    let revision = keep(&mut tx, std::slice::from_ref(telling), now()).await?;
    let badge = match (other, revision) {
        (Some(base), Some(version)) => {
            let after = count_unread(&mut tx, version, Some(&telling.kind)).await?;
            base.checked_add(after)
                .map(|count| Unseen { version, count })
        }
        (_, None) => previous,
        _ => None,
    };
    let shown: (i64, i64) =
        sqlx::query_as("SELECT id, rev FROM main.fongo_app_notices WHERE kind = ?1 AND key = ?2")
            .bind(&telling.kind)
            .bind(&telling.key)
            .fetch_one(&mut *tx)
            .await
            .map_err(NoticesError::Database)?;
    tx.commit().await.map_err(NoticesError::Database)?;
    Ok((
        Shown {
            id: shown.0,
            rev: shown.1,
        },
        badge,
    ))
}

const MARK_BATCH: usize = 512;

// Walk a bounded, nonempty array without relying on a table function
// whose name an application table or view may already occupy.
const POSITIONS: &str = "WITH RECURSIVE shown(i) AS (
    VALUES(0) UNION ALL SELECT i + 1 FROM shown WHERE i + 1 < ?2
)";

/// Match the pair, so a stale revision cannot match a different notice
/// that happened to be shown in the same batch.
fn mark_sql() -> String {
    format!(
        "UPDATE main.{NOTICES} SET seen = rev WHERE seen < rev AND (id, rev) IN
         ({POSITIONS} SELECT json_extract(?1, '$[' || i || '][0]'),
                             json_extract(?1, '$[' || i || '][1]') FROM shown)"
    )
}

async fn mark_batch(conn: &mut SqliteConnection, shown: &[[i64; 2]]) -> Result<u64, NoticesError> {
    if shown.is_empty() {
        return Ok(0);
    }
    Ok(sqlx::query(AssertSqlSafe(mark_sql()))
        .bind(serde_json::json!(shown).to_string())
        .bind(shown.len() as i64)
        .execute(conn)
        .await
        .map_err(NoticesError::Database)?
        .rows_affected())
}

/// Public Shown pairs can also name notices this build cannot display.
/// Return only IDs from the update so SQLite need not buffer a batch of
/// potentially large payloads. Decode each changed row once, even when
/// several pairs in the selection match it.
async fn mark_selected(
    conn: &mut SqliteConnection,
    pairs: &[[i64; 2]],
) -> Result<(u64, u64), NoticesError> {
    let ids: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!("{} RETURNING id", mark_sql())))
        .bind(serde_json::json!(pairs).to_string())
        .bind(pairs.len() as i64)
        .fetch_all(&mut *conn)
        .await
        .map_err(NoticesError::Database)?;
    if ids.is_empty() {
        return Ok((0, 0));
    }
    let mut visible = 0;
    sqlx::query(AssertSqlSafe(format!(
        "{POSITIONS}
         SELECT n.data FROM shown CROSS JOIN main.{NOTICES} AS n
         WHERE n.id = json_extract(?1, '$[' || i || ']')"
    )))
    .bind(serde_json::json!(ids).to_string())
    .bind(ids.len() as i64)
    .try_map(|row: sqlx::sqlite::SqliteRow| {
        if decode(row.try_get(0)?).is_some() {
            visible += 1;
        }
        Ok(())
    })
    .fetch_all(conn)
    .await
    .map_err(NoticesError::Database)?;
    Ok((ids.len() as u64, visible))
}

/// Look up only the displayed IDs. The JSON array position ties each
/// candidate to its original notice, even if an ID occurs twice.
async fn unchanged(
    conn: &mut SqliteConnection,
    notices: &[Notice],
) -> Result<Vec<[i64; 2]>, NoticesError> {
    let ids: Vec<_> = notices.iter().map(|n| n.id).collect();
    let mut matches = Vec::new();
    sqlx::query(AssertSqlSafe(format!(
        "{POSITIONS}
         SELECT i, n.rev, n.at, n.data
         FROM shown CROSS JOIN main.{NOTICES} AS n
         WHERE n.id = json_extract(?1, '$[' || i || ']') AND n.seen < n.rev"
    )))
    .bind(serde_json::json!(ids).to_string())
    .bind(ids.len() as i64)
    .try_map(|row: sqlx::sqlite::SqliteRow| {
        let notice = &notices[row.try_get::<i64, _>(0)? as usize];
        if row.try_get::<i64, _>(1)? == notice.rev
            && row.try_get::<i64, _>(2)? == notice.at
            && decode(row.try_get(3)?).as_ref() == Some(&notice.told)
        {
            matches.push([notice.id, notice.rev]);
        }
        Ok(())
    })
    .fetch_all(conn)
    .await
    .map_err(NoticesError::Database)?;
    Ok(matches)
}

async fn mark_on(
    conn: &mut SqliteConnection,
    mark: Mark<'_>,
    previous: Option<Unseen>,
) -> Result<Option<Unseen>, NoticesError> {
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(NoticesError::Database)?;
    let Some(version) = readable(&mut tx).await? else {
        return Ok(None);
    };
    let mut badge = previous.filter(|last| version > 0 && last.version == version);
    let mut changed = 0;
    let mut hidden = 0;
    match mark {
        Mark::These(shown) => {
            for batch in shown.chunks(MARK_BATCH) {
                let pairs: Vec<_> = batch.iter().map(|s| [s.id, s.rev]).collect();
                if badge.is_some() {
                    let (marked, visible) = mark_selected(&mut tx, &pairs).await?;
                    changed += marked;
                    hidden += marked - visible;
                } else {
                    changed += mark_batch(&mut tx, &pairs).await?;
                }
            }
        }
        Mark::Unchanged(notices) => {
            for batch in notices.chunks(MARK_BATCH) {
                let pairs = unchanged(&mut tx, batch).await?;
                changed += mark_batch(&mut tx, &pairs).await?;
            }
        }
        Mark::UpTo(up_to) => {
            let mut pairs = Vec::with_capacity(MARK_BATCH);
            let mut before = None;
            loop {
                pairs.clear();
                before = scan_page(
                    &mut tx,
                    Listing::Unseen,
                    up_to,
                    before,
                    MARK_BATCH,
                    |shown, row| {
                        if decode(row.try_get(4)?).is_some() {
                            pairs.push([shown.id, shown.rev]);
                        }
                        Ok(())
                    },
                )
                .await?;
                changed += mark_batch(&mut tx, &pairs).await?;
                if before.is_none() {
                    break;
                }
            }
        }
    }
    if changed > 0 {
        let next = next_revision(version)?;
        set_version(&mut tx, next)
            .await
            .map_err(NoticesError::Database)?;
        badge = badge.and_then(|last| {
            Some(Unseen {
                version: next,
                count: last
                    .count
                    .checked_sub(usize::try_from(changed - hidden).ok()?)?,
            })
        });
    }
    tx.commit().await.map_err(NoticesError::Database)?;
    Ok(badge)
}

async fn found_on(conn: &mut SqliteConnection) -> Result<Option<Found>, NoticesError> {
    if readable(conn).await?.is_none() {
        return Ok(None);
    }
    let value: Option<String> =
        sqlx::query_scalar("SELECT value FROM main.fongo_app_meta WHERE key = ?1")
            .bind(FOUND_KEY)
            .fetch_optional(conn)
            .await
            .map_err(NoticesError::Database)?;
    Ok(value.and_then(|v| serde_json::from_str(&v).ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use sqlx::sqlite::SqliteConnectOptions;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn tell_on(
        conn: &mut SqliteConnection,
        telling: &Telling,
    ) -> Result<Shown, NoticesError> {
        tell_with_badge(conn, telling, None)
            .await
            .map(|(shown, _)| shown)
    }

    /// A notice names the row it is about by its key, which may be what the user typed.
    #[test]
    fn the_debug_output_of_notices_hides_keys_and_the_applications_data() {
        let secret = || "[\"s3cret-title\"]".to_owned();
        let collection = || "books".to_owned();
        for told in [
            Told::Conflict {
                collection: collection(),
                key: Some(secret()),
                field: "title".into(),
                remote_won: true,
            },
            Told::SetConflict {
                collection: collection(),
                gid: Gid([1; 16]),
                key: Some(secret()),
                fields: vec!["title".into()],
                remote_won: true,
            },
            Told::Held {
                collection: collection(),
                gid: Gid([1; 16]),
                key: Some(secret()),
            },
            Told::TooLarge {
                collection: collection(),
                key: secret(),
                field: "title".into(),
                bytes: 9,
                max: 8,
            },
            Told::Unsendable {
                collection: collection(),
                key: secret(),
                key_bytes: secret().into_bytes(),
                why: Unsent::KeyNotUtf8,
            },
            Told::Application {
                kind: collection(),
                key: secret(),
                data: secret(),
            },
        ] {
            let notice = Notice {
                id: 1,
                rev: 1,
                at: 0,
                seen: false,
                told,
            };
            for text in [format!("{notice:?}"), format!("{notice:#?}")] {
                assert!(!text.contains("s3cret"), "{text}");
                assert!(!text.contains("115, 51, 99"), "{text}");
                assert!(text.contains("books"), "{text}");
            }
        }
    }

    #[tokio::test]
    async fn app_tables_named_json_each_do_not_prevent_acknowledgement() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        create(&mut conn).await.unwrap();
        sqlx::query("CREATE TABLE json_each (value TEXT)")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("CREATE TEMP VIEW json_each AS SELECT 1 AS value")
            .execute(&mut conn)
            .await
            .unwrap();
        for key in ["one", "two", "three"] {
            let told = Told::Application {
                kind: "draft".into(),
                key: key.into(),
                data: String::new(),
            };
            tell_on(&mut conn, &Telling::of(&told, Again::Retell))
                .await
                .unwrap();
        }
        let notices = list(&mut conn, None, 3, Listing::Unseen).await.unwrap();
        mark_on(&mut conn, Mark::Unchanged(&notices[..1]), None)
            .await
            .unwrap();
        assert_eq!(
            list(&mut conn, None, 3, Listing::Unseen).await.unwrap(),
            notices[1..]
        );
        mark_on(&mut conn, Mark::UpTo(notices[0].rev), None)
            .await
            .unwrap();
        assert_eq!(unseen(&mut conn, None).await.unwrap().count, 0);
    }

    #[tokio::test]
    async fn keyless_replays_adopt_a_seen_legacy_conflict_only_once() {
        use fongo_sync_client::sqlite::{Conflict, core::Value};

        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        create(&mut conn).await.unwrap();
        let legacy = Telling::of(
            &Told::Conflict {
                collection: "books".into(),
                key: None,
                field: "title".into(),
                remote_won: true,
            },
            Again::Retell,
        );
        keep(&mut conn, &[legacy], 1).await.unwrap();
        sqlx::query("UPDATE fongo_app_notices SET seen = rev")
            .execute(&mut conn)
            .await
            .unwrap();
        let before = list(&mut conn, None, 10, Listing::All).await.unwrap();
        assert_eq!(before[0].conflict_gid(&mut conn).await.unwrap(), None);
        let mut applied = Applied::default();
        for id in [1, 2] {
            applied.conflicts.push(Conflict {
                collection: "books".into(),
                gid: Gid([id; 16]),
                key: None,
                field: "title".into(),
                base: None,
                local: Value::Null,
                remote: Value::Null,
                remote_won: true,
            });
        }
        let mut replay = Vec::new();
        conflicts(&applied, Some(&Registry::new(vec![]).unwrap()), &mut replay);
        assert_eq!(keep(&mut conn, &replay[..1], 2).await.unwrap(), None);
        assert_eq!(
            list(&mut conn, None, 10, Listing::All).await.unwrap(),
            before
        );
        keep(&mut conn, &replay, 3).await.unwrap();
        assert_eq!(keep(&mut conn, &replay, 4).await.unwrap(), None);
        let both = list(&mut conn, None, 10, Listing::All).await.unwrap();
        assert_eq!(both.len(), 2);
        assert_eq!(both[1], before[0]);
        assert!(!both[0].seen);
    }

    #[tokio::test]
    async fn every_reason_an_envelope_is_refused_for_is_told_once_in_each_library() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let refused: Vec<Refused> = [
            Refusal::Malformed,
            Refusal::WrongLibrary,
            Refusal::RecoveryKey,
            Refusal::UnknownDevice,
            Refusal::BadSignature,
            Refusal::Undecryptable,
            Refusal::SteppedPast,
        ]
        .into_iter()
        .zip(1..)
        .map(|(reason, seq)| Refused {
            seq,
            device: (seq > 1).then_some(DeviceId([0xab; 16])),
            reason,
        })
        .collect();
        for library in [LibraryId([1; 16]), LibraryId([2; 16])] {
            let tellings = of_refused(&refused, library);
            let rev = keep(&mut conn, &tellings, 1).await.unwrap().unwrap();
            assert_eq!(keep(&mut conn, &tellings, 2).await.unwrap(), None);
            let mut told = list(&mut conn, None, 99, Listing::All).await.unwrap();
            told.retain(|n| n.rev == rev);
            told.reverse();
            let want: Vec<Told> = refused
                .iter()
                .map(|r| Told::Refused {
                    seq: r.seq,
                    device: r.device,
                    why: r.reason,
                })
                .collect();
            let told: Vec<Told> = told.into_iter().map(|n| n.told).collect();
            assert_eq!(told, want);
        }
    }

    async fn count_instructions(conn: &mut SqliteConnection) -> Arc<AtomicUsize> {
        let work = Arc::new(AtomicUsize::new(0));
        let counter = work.clone();
        conn.lock_handle()
            .await
            .unwrap()
            .set_progress_handler(1, move || {
                counter.fetch_add(1, Ordering::Relaxed);
                true
            });
        work
    }

    /// Marking a large conflict backlog seen leaves the rows in place
    /// until another conflict arrives. A fresh count should visit only
    /// unread candidates.
    #[tokio::test]
    async fn refreshing_the_badge_skips_acknowledged_history() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        create(&mut conn).await.unwrap();
        let work = count_instructions(&mut conn).await;
        let mut costs = Vec::new();
        for count in [100, 10000] {
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT OR IGNORE INTO fongo_app_notices (id, kind, key, rev, seen, at, data)
                SELECT n, 'conflict', n, 1, 1, 0, '{"told":"conflict","collection":"books",
                    "field":"title","remote_won":false}' FROM rows"#,
            )
            .bind(count)
            .execute(&mut conn)
            .await
            .unwrap();
            sqlx::query("UPDATE fongo_app_notices SET seen = 0, rev = 2 WHERE id = ?")
                .bind(count)
                .execute(&mut conn)
                .await
                .unwrap();
            set_version(&mut conn, 2).await.unwrap();
            work.store(0, Ordering::Relaxed);
            assert_eq!(
                unseen(&mut conn, None).await.unwrap(),
                Unseen {
                    version: 2,
                    count: 1
                }
            );
            let refresh = work.swap(0, Ordering::Relaxed);
            mark_on(&mut conn, Mark::UpTo(2), None).await.unwrap();
            let mark = work.load(Ordering::Relaxed);
            costs.push((refresh, mark));
            assert_eq!(unseen(&mut conn, None).await.unwrap().count, 0);
        }
        eprintln!("SQLite instructions for refresh and mark at 100 and 10,000 notices: {costs:?}");
        assert!(
            costs[1].0 <= costs[0].0 * 2 && costs[1].1 <= costs[0].1 * 2,
            "{costs:?}"
        );
    }

    #[tokio::test]
    async fn marking_an_old_revision_skips_newer_unread_notices() {
        let mut costs = Vec::new();
        let mut selected = Vec::new();
        for count in [100, 10000] {
            let config = Config::new(
                SqliteConnectOptions::new().in_memory(true),
                Registry::new(vec![]).unwrap(),
            );
            let library = Library::open(config, (), &()).await.unwrap().library;
            let mut conn = library.connect().await.unwrap();
            create(&mut conn).await.unwrap();
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT INTO fongo_app_notices (id, kind, key, rev, at, data)
                SELECT n, 'conflict', n, CASE WHEN n = 1 THEN 1 ELSE 2 END, 0,
                    '{"told":"conflict","collection":"books","field":"title","remote_won":false}'
                FROM rows"#,
            )
            .bind(count)
            .execute(&mut conn)
            .await
            .unwrap();
            set_version(&mut conn, 2).await.unwrap();
            library.publish_unseen(&mut conn).await;
            let badge = library.notices_changed();
            assert_eq!(badge.borrow().count, count as usize);
            let work = count_instructions(&mut conn).await;
            library
                .mark_and_refresh(&mut conn, Mark::UpTo(1))
                .await
                .unwrap();
            assert_eq!(
                *badge.borrow(),
                Unseen {
                    version: 3,
                    count: count as usize - 1
                }
            );
            costs.push(work.load(Ordering::Relaxed));
            let seen: Vec<i64> =
                sqlx::query_scalar("SELECT id FROM fongo_app_notices WHERE seen >= rev")
                    .fetch_all(&mut conn)
                    .await
                    .unwrap();
            assert_eq!(seen, [1]);
            let one = Shown { id: 2, rev: 2 };
            let stale = Shown { id: 3, rev: 1 };
            work.store(0, Ordering::Relaxed);
            library
                .mark_and_refresh(&mut conn, Mark::These(&[one, stale, one]))
                .await
                .unwrap();
            selected.push(work.load(Ordering::Relaxed));
            assert_eq!(
                *badge.borrow(),
                Unseen {
                    version: 4,
                    count: count as usize - 2
                }
            );
            let fresh = unseen(&mut conn, None).await.unwrap();
            assert_eq!(*badge.borrow(), fresh);
        }
        eprintln!(
            "SQLite instructions for an old acknowledgement at 100 and 10,000 notices: {costs:?}"
        );
        assert!(costs[1] <= costs[0] * 2, "{costs:?}");
        eprintln!(
            "SQLite instructions for selected notices at 100 and 10,000 notices: {selected:?}"
        );
        assert!(selected[1] <= selected[0] * 2, "{selected:?}");
    }

    #[tokio::test]
    async fn selected_marks_count_visible_changes_once_across_batches() {
        let config = Config::new(
            SqliteConnectOptions::new().in_memory(true),
            Registry::new(vec![]).unwrap(),
        );
        let library = Library::open(config, (), &()).await.unwrap().library;
        let mut conn = library.connect().await.unwrap();
        create(&mut conn).await.unwrap();
        sqlx::query(r#"INSERT INTO fongo_app_notices (id, kind, key, rev, at, data) VALUES
            (1, 'future', 'a', 1, 0, '{"told":"future"}'),
            (2, 'conflict', 'b', 1, 0, '{"told":"conflict","collection":"books","field":"title","remote_won":false}'),
            (3, 'conflict', 'c', 2, 0, '{"told":"conflict","collection":"books","field":"title","remote_won":true}')"#)
            .execute(&mut conn).await.unwrap();
        set_version(&mut conn, 2).await.unwrap();
        library.publish_unseen(&mut conn).await;
        let badge = library.notices_changed();
        assert_eq!(badge.borrow().count, 2);
        let mut selected = vec![Shown { id: 2, rev: 1 }; MARK_BATCH + 1];
        selected.extend([Shown { id: 1, rev: 1 }, Shown { id: 3, rev: 1 }]);
        library
            .mark_and_refresh(&mut conn, Mark::These(&selected))
            .await
            .unwrap();
        let fresh = unseen(&mut conn, None).await.unwrap();
        assert_eq!(
            fresh,
            Unseen {
                version: 3,
                count: 1
            }
        );
        assert_eq!(*badge.borrow(), fresh);
        let seen: Vec<i64> =
            sqlx::query_scalar("SELECT id FROM fongo_app_notices WHERE seen >= rev ORDER BY id")
                .fetch_all(&mut conn)
                .await
                .unwrap();
        assert_eq!(seen, [1, 2]);
    }

    #[tokio::test]
    async fn an_acknowledgement_recounts_after_another_writer_changes_the_inbox() {
        let config = Config::new(
            SqliteConnectOptions::new().in_memory(true),
            Registry::new(vec![]).unwrap(),
        );
        let library = Library::open(config, (), &()).await.unwrap().library;
        let mut conn = library.connect().await.unwrap();
        let badge = library.notices_changed();
        let tell = |key: &str| {
            Telling::of(
                &Told::Application {
                    kind: "book".into(),
                    key: key.into(),
                    data: String::new(),
                },
                Again::Retell,
            )
        };
        let first = tell_on(&mut conn, &tell("first")).await.unwrap();
        library.publish_unseen(&mut conn).await;
        assert_eq!(badge.borrow().count, 1);
        let second = tell_on(&mut conn, &tell("second")).await.unwrap();
        library
            .mark_and_refresh(&mut conn, Mark::UpTo(first.rev))
            .await
            .unwrap();
        assert_eq!(
            *badge.borrow(),
            Unseen {
                version: second.rev + 1,
                count: 1
            }
        );

        // A telling between the commit and badge publication also wins.
        let previous = *badge.borrow();
        let candidate = mark_on(&mut conn, Mark::UpTo(second.rev), Some(previous))
            .await
            .unwrap();
        assert_eq!(candidate.unwrap().count, 0);
        let third = tell_on(&mut conn, &tell("third")).await.unwrap();
        library.read_unseen(&mut conn, candidate).await.unwrap();
        assert_eq!(
            *badge.borrow(),
            Unseen {
                version: third.rev,
                count: 1
            }
        );
    }

    #[tokio::test]
    async fn application_notices_refresh_the_badge_without_scanning_unrelated_conflicts() {
        let mut costs = Vec::new();
        for count in [500, 10000] {
            let config = Config::new(
                SqliteConnectOptions::new().in_memory(true),
                Registry::new(vec![]).unwrap(),
            );
            let library = Library::open(config, (), &()).await.unwrap().library;
            let mut conn = library.connect().await.unwrap();
            create(&mut conn).await.unwrap();
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT INTO fongo_app_notices (kind, key, rev, at, data)
                SELECT 'conflict', n, 1, 0, '{"told":"conflict","collection":"books",
                    "field":"title","remote_won":false}' FROM rows"#,
            )
            .bind(count)
            .execute(&mut conn)
            .await
            .unwrap();
            set_version(&mut conn, 1).await.unwrap();
            library.publish_unseen(&mut conn).await;
            let badge = library.notices_changed();
            let work = count_instructions(&mut conn).await;
            let tell = |key: &str| {
                Telling::of(
                    &Told::Application {
                        kind: "book".into(),
                        key: key.into(),
                        data: "new".into(),
                    },
                    Again::Retell,
                )
            };
            let first = library
                .tell_and_refresh(&mut conn, &tell("a"))
                .await
                .unwrap();
            costs.push(work.load(Ordering::Relaxed));
            assert_eq!(badge.borrow().count, count as usize + 1);
            library
                .tell_and_refresh(&mut conn, &tell("a"))
                .await
                .unwrap();
            assert_eq!(badge.borrow().count, count as usize + 1);
            let latest = list(&mut conn, None, 1, Listing::All).await.unwrap()[0].shown();
            assert_eq!(first.id, latest.id);
            library
                .mark_and_refresh(&mut conn, Mark::These(&[latest]))
                .await
                .unwrap();
            assert_eq!(badge.borrow().count, count as usize);
            library
                .tell_and_refresh(&mut conn, &tell("a"))
                .await
                .unwrap();
            assert_eq!(badge.borrow().count, count as usize + 1);
            let fresh = unseen(&mut conn, None).await.unwrap();
            assert_eq!(*badge.borrow(), fresh);

            // At capacity, evict a seen row, an unknown row and a visible
            // unread row. Only the first two replacements increase the badge.
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT INTO fongo_app_notices (kind, key, rev, seen, at, data)
                SELECT 'app:book', n, 1, n = 2, 0,
                    CASE WHEN n = 1 THEN '{"told":"future"}' ELSE ?2 END FROM rows"#,
            )
            .bind(NOTICES_KEPT_PER_KIND as i64 - 1)
            .bind(tell("old").data)
            .execute(&mut conn)
            .await
            .unwrap();
            library.read_unseen(&mut conn, None).await.unwrap();
            let full = count as usize + NOTICES_KEPT_PER_KIND;
            assert_eq!(badge.borrow().count, full - 2);
            for (key, expected) in [("b", full - 1), ("c", full), ("d", full)] {
                library
                    .tell_and_refresh(&mut conn, &tell(key))
                    .await
                    .unwrap();
                let fresh = unseen(&mut conn, None).await.unwrap();
                assert_eq!(fresh.count, expected);
                assert_eq!(*badge.borrow(), fresh);
            }

            // A leave can empty the inbox without advancing its revision.
            forget(&mut conn, false).await.unwrap();
            create(&mut conn).await.unwrap();
            library
                .tell_and_refresh(&mut conn, &tell("new"))
                .await
                .unwrap();
            assert_eq!(badge.borrow().count, 1);
        }
        eprintln!(
            "SQLite instructions to tell and refresh with 500 and 10,000 conflicts: {costs:?}"
        );
        assert!(costs[1] <= costs[0] * 2, "{costs:?}");
    }

    #[tokio::test]
    async fn saving_a_conflict_does_not_scan_the_unread_backlog() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        create(&mut conn).await.unwrap();
        let work = count_instructions(&mut conn).await;
        let mut costs = Vec::new();
        for count in [300, 10000] {
            sqlx::query("DELETE FROM fongo_app_notices")
                .execute(&mut conn)
                .await
                .unwrap();
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT INTO fongo_app_notices (kind, key, rev, seen, at, data)
                SELECT 'conflict', n, 1, n = ?1, 0, '{"told":"conflict","collection":"books",
                    "field":"title","remote_won":false}' FROM rows"#,
            )
            .bind(count)
            .execute(&mut conn)
            .await
            .unwrap();
            set_version(&mut conn, 1).await.unwrap();
            let new = Telling::of(
                &Told::Conflict {
                    collection: "books".into(),
                    key: Some("[new]".into()),
                    field: "title".into(),
                    remote_won: false,
                },
                Again::Retell,
            );
            work.store(0, Ordering::Relaxed);
            keep(&mut conn, &[new], 10).await.unwrap();
            costs.push(work.load(Ordering::Relaxed));
            let counts: (i64, i64) =
                sqlx::query_as("SELECT count(*), sum(seen >= rev) FROM fongo_app_notices")
                    .fetch_one(&mut conn)
                    .await
                    .unwrap();
            assert_eq!(counts, (count, 0));
        }
        eprintln!("SQLite instructions to save one conflict at 300 and 10,000 entries: {costs:?}");
        assert!(costs[1] <= costs[0] * 2, "{costs:?}");
    }

    #[tokio::test]
    async fn a_short_notice_page_does_not_scan_the_whole_history() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        create(&mut conn).await.unwrap();
        let work = count_instructions(&mut conn).await;
        let mut costs = Vec::new();
        for count in [100, 10000] {
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT OR IGNORE INTO fongo_app_notices (id, kind, key, rev, at, data)
                SELECT n, 'conflict', n, 1, 0, '{"told":"conflict","collection":"books",
                    "field":"title","remote_won":false}' FROM rows"#,
            )
            .bind(count)
            .execute(&mut conn)
            .await
            .unwrap();
            work.store(0, Ordering::Relaxed);
            let page = list(&mut conn, Some(Shown { id: 50, rev: 1 }), 10, Listing::All)
                .await
                .unwrap();
            costs.push(work.load(Ordering::Relaxed));
            assert_eq!(page.len(), 10);
            assert_eq!(page[0].id, 49);
        }
        eprintln!("SQLite instructions for ten entries at 100 and 10,000 notices: {costs:?}");
        assert!(costs[1] <= costs[0] * 2, "{costs:?}");
    }

    #[tokio::test]
    async fn unseen_pages_seek_past_acknowledged_conflicts() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        create(&mut conn).await.unwrap();
        let work = count_instructions(&mut conn).await;
        let mut costs = Vec::new();
        for count in [100, 10000] {
            sqlx::query(
                r#"WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                INSERT OR IGNORE INTO fongo_app_notices (id, kind, key, rev, seen, at, data)
                SELECT n, 'conflict', n, 1, n > 10, 0, '{"told":"conflict","collection":"books",
                    "field":"title","remote_won":false}' FROM rows"#,
            )
            .bind(count)
            .execute(&mut conn)
            .await
            .unwrap();
            work.store(0, Ordering::Relaxed);
            let first = list(&mut conn, None, 5, Listing::Unseen).await.unwrap();
            let rest = list(
                &mut conn,
                Some(Shown { id: count, rev: 1 }),
                10,
                Listing::Unseen,
            )
            .await
            .unwrap();
            costs.push(work.load(Ordering::Relaxed));
            assert_eq!(first, rest[..5]);
            assert_eq!(rest.len(), 10);
            assert_eq!(rest[0].id, 10);
            assert!(rest.iter().all(|notice| !notice.seen));
        }
        eprintln!("SQLite instructions for unseen pages at 100 and 10,000 notices: {costs:?}");
        assert!(costs[1] <= costs[0] * 2, "{costs:?}");
    }

    #[tokio::test]
    async fn an_idle_sync_does_not_rescan_unread_conflicts() {
        let config = Config::new(
            SqliteConnectOptions::new().in_memory(true),
            Registry::new(vec![]).unwrap(),
        );
        let library = Library::open(config, (), &()).await.unwrap().library;
        let mut conn = library.connect().await.unwrap();
        create(&mut conn).await.unwrap();
        let mut badge = library.notices_changed();
        let work = count_instructions(&mut conn).await;
        let mut costs = Vec::new();
        for (revision, count) in [(1, 10), (2, 10000)] {
            sqlx::query("WITH RECURSIVE rows(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM rows WHERE n < ?1)
                 INSERT OR IGNORE INTO fongo_app_notices (kind, key, rev, at, data)
                 SELECT 'conflict', n, ?2, 0, json_object('told','conflict','collection','books',
                    'key', printf('[%d]', n), 'field','title','remote_won',json('false')) FROM rows")
                .bind(count as i64).bind(revision).execute(&mut conn).await.unwrap();
            set_version(&mut conn, revision).await.unwrap();
            library.publish_unseen(&mut conn).await;
            assert_eq!(
                *badge.borrow_and_update(),
                Unseen {
                    version: revision,
                    count
                }
            );
            work.store(0, Ordering::Relaxed);
            library.publish_unseen(&mut conn).await;
            costs.push(work.load(Ordering::Relaxed));
            assert!(!badge.has_changed().unwrap());
        }
        conn.lock_handle().await.unwrap().remove_progress_handler();
        // Another process can leave and rejoin between two refreshes
        // without advancing the last telling's number.
        forget(&mut conn, false).await.unwrap();
        create(&mut conn).await.unwrap();
        library.publish_unseen(&mut conn).await;
        assert_eq!(
            *badge.borrow(),
            Unseen {
                version: 2,
                count: 0
            }
        );
        eprintln!("SQLite instructions per idle refresh at 10 and 10,000 conflicts: {costs:?}");
        assert!(costs[1] <= costs[0] * 2, "{costs:?}");
    }
}
