use std::collections::BTreeSet;

use fongo_sync_core::model;
use fongo_sync_core::{DELETED, Strategy, Value};
use fongo_sync_protocol::FileRef;

use crate::error::{Error, Result};

/// How an entity is identified.
#[derive(Debug, Clone)]
pub enum Key {
    /// The table has an `INTEGER PRIMARY KEY` column that means nothing outside this database, so
    /// the replica mints a global id for each row. [`crate::Replica::install`] refuses any other
    /// column.
    Minted { column: String },
    /// These fields are the identity, so every replica derives the same global id from them. Each
    /// of their columns must be declared `NOT NULL` or be the table's `INTEGER PRIMARY KEY`, an
    /// alias for the rowid, which never holds NULL; [`crate::Replica::install`] checks. It
    /// checks too that the rowid or a unique index that is not partial, over some of these
    /// columns, holds the key unique, that none is declared `BLOB`, and that each compares as
    /// `BINARY`.
    Natural { fields: Vec<String> },
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Kind {
    Plain,
    /// Holds the local id of a row in a minted collection, translated to its global id in transit.
    /// `owned` says what a deleted target means: the row goes with it, or the field goes null.
    Ref {
        collection: String,
        owned: bool,
    },
    /// Names a file stored beside the changes: an encoded [`FileRef`] or NULL. To merging it is
    /// a plain field merged by clock; see [`Collection::file`].
    File,
}

/// A field of a collection, as [`Collection`]'s builders declare it. Made outside this crate with
/// [`Field::new`], so that a field added here does not break the code that makes one.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Field {
    pub name: String,
    pub kind: Kind,
    pub strategy: Strategy,
    /// Whether an apply reports a local edit and a remote one made without seeing each other.
    pub reports_conflicts: bool,
    /// For a field naming files, when a device that lacks a file it names fetches it; ignored
    /// for any other field. See [`Collection::file_fetched`].
    pub fetch: Fetch,
    /// The field of the same collection whose value dates each write to this one, in place of the
    /// clock's reading. See [`Collection::field_stamped`].
    pub stamp: Option<String>,
}

impl Field {
    /// A field `name` of `kind`, merged by clock, reporting no conflicts, fetched as it appears
    /// where it names files, and dated by the clock. The builders of [`Collection`] declare every
    /// field an application needs; this is for one they do not make, whose public fields are then
    /// set and which is pushed to [`Collection::fields`]. [`Registry::new`] refuses what it does
    /// not support.
    pub fn new(name: &str, kind: Kind) -> Field {
        Field {
            name: name.into(),
            kind,
            strategy: Strategy::Lww,
            reports_conflicts: false,
            fetch: Fetch::Automatic,
            stamp: None,
        }
    }
}

/// When a device fetches a file a field names, as [`Replica::fetch_of`](crate::Replica::fetch_of)
/// answers for a content. It is this device's behaviour, not merging: it is not recorded with
/// the fields that name files, and a registry may change it in any version.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Fetch {
    /// As soon as a reference to it arrives, such as a cover image.
    #[default]
    Automatic,
    /// Only when the application asks for it, such as a large document.
    OnDemand,
}

/// One synced table.
#[derive(Debug, Clone)]
pub struct Collection {
    pub name: String,
    pub table: String,
    pub key: Key,
    pub fields: Vec<Field>,
    /// Sets of fields that name the thing itself. Two entities whose values for every field of one
    /// set are equal and not null are the same entity, and become one on every replica.
    pub identity: Vec<Vec<String>>,
    /// Columns of tables outside the registry that hold this collection's local ids, as
    /// `(table, column)`.
    pub local_dependents: Vec<(String, String)>,
    /// Columns the kernel does not sync, and what to put in them when it inserts a row.
    pub local_defaults: Vec<(String, LocalDefault)>,
    /// Sets of fields that change together.
    pub together: Vec<Vec<String>>,
}

/// What the kernel writes into a column it does not sync when it inserts a row.
#[derive(Debug, Clone, PartialEq)]
pub enum LocalDefault {
    Value(Value),
    /// An SQL expression, written into the insert as given. It comes from the application,
    /// never from what a user typed.
    Sql(String),
}

impl Collection {
    pub fn minted(name: &str, table: &str, key_column: &str) -> Collection {
        Collection {
            name: name.into(),
            table: table.into(),
            key: Key::Minted {
                column: key_column.into(),
            },
            fields: Vec::new(),
            identity: Vec::new(),
            local_dependents: Vec::new(),
            local_defaults: Vec::new(),
            together: Vec::new(),
        }
    }

    pub fn natural(name: &str, table: &str, key_fields: &[&str]) -> Collection {
        Collection {
            name: name.into(),
            table: table.into(),
            key: Key::Natural {
                fields: key_fields.iter().map(|f| (*f).into()).collect(),
            },
            fields: Vec::new(),
            identity: Vec::new(),
            local_dependents: Vec::new(),
            local_defaults: Vec::new(),
            together: Vec::new(),
        }
    }

    pub fn field(self, name: &str) -> Collection {
        self.field_with(name, Strategy::Lww)
    }

    pub fn field_with(mut self, name: &str, strategy: Strategy) -> Collection {
        self.fields.push(Field {
            name: name.into(),
            kind: Kind::Plain,
            strategy,
            reports_conflicts: false,
            fetch: Fetch::Automatic,
            stamp: None,
        });
        self
    }

    /// A field whose latest write is the one the application dated latest, in `stamp`: another
    /// field of this collection, merged by greatest value, holding milliseconds since the Unix
    /// epoch in a column declared with integer affinity. Each write to the field is dated by the
    /// value `stamp` holds in the row as written, with the counter and node of the clock's reading
    /// for it; so is a row adopted at install, with its adoption's counter. The field then merges
    /// by clock as any field does: the latest stamp wins, then the greater counter, then the
    /// greater node, then the greater value.
    ///
    /// A stamp more than a day past the device's wall time as the row was last written, or as the
    /// row is adopted, is taken as a day past that time: the write is dated so, and a write to
    /// `stamp` is collected, sent and written back to the row with that value, alike however late
    /// or in however many steps it is collected. So a stamp written wrong, as one in microseconds,
    /// holds the field for a day at most; a day leaves room for devices whose clocks disagree by
    /// hours and for stamps written in local time. The bound is the wall time and not the clock's
    /// reading, which a change dated ahead moves on, so a kept stamp another replica takes for a
    /// reading never carries it further. It bounds the stamps the application writes against the
    /// time on the device that writes them, not the clock itself: a device whose clock runs ahead
    /// bounds them against its own time. A stamp that is NULL, not an
    /// integer, or negative is none: the write is dated as adopted rows are, before every stamped
    /// write, and a write to `stamp` is collected as NULL, so the row shows the greatest stamp the
    /// replica holds.
    ///
    /// So on such a field a later write on one device no longer comes after an earlier one: a write
    /// stamped earlier than the value the replica holds loses to it at once, and the kernel writes
    /// the winner back into the row; it is sent all the same. A row deleted and made again at its
    /// key with a stamp earlier than the one its value held, or with none, shows that value again
    /// at once: the deletion ended the row, not the value. Two writes stamped alike by one device,
    /// as when the application changes the field and leaves the stamp, can share a clock, and the
    /// greater value wins.
    ///
    /// A stamp is not a reading of this replica's clock: collecting one does not move the clock,
    /// applying one does not either, and neither counts as evidence that another database writes as
    /// this one ([`crate::SharedNode`]). A replica whose registry declares the field without
    /// stamping it, of an earlier build or not, takes a stamp as a reading: its clock moves up to
    /// the latest stamp it receives, as to any change dated ahead, and so does one whose registry
    /// lacked the collection once it upgrades to such a registry. Such a replica collects `stamp`
    /// as written, without the bound. One whose registry lacks the collection moves its clock for
    /// none, though it, like one that declares the field without stamping it, can report such
    /// evidence for two writes stamped alike. Writes to a stamp field that a replica's registry
    /// does not yet declare, of a collection it does, are kept by clock: once it declares the
    /// field, it holds the latest of those stamps, not the greatest, until a greater one is
    /// written.
    ///
    /// The field is plain, not part of the key, an identity or a set of fields that change
    /// together, and reports no conflicts. Stamping a field is how this replica dates its own
    /// writes, and is not recorded: a registry may stamp a field it declared before, or stop.
    pub fn field_stamped(mut self, name: &str, stamp: &str) -> Collection {
        self.fields.push(Field {
            name: name.into(),
            kind: Kind::Plain,
            strategy: Strategy::Lww,
            reports_conflicts: false,
            fetch: Fetch::Automatic,
            stamp: Some(stamp.into()),
        });
        self
    }

    /// A field whose concurrent edits [`crate::Replica::apply`] reports in
    /// [`crate::Applied::conflicts`], so the application can combine them. The later edit is
    /// still the one kept until the application writes something else.
    ///
    /// `$deleted` ([`fongo_sync_core::DELETED`]) names no column: declared so, it asks for the
    /// work on this collection's rows that a deletion took, reported as a [`crate::Conflict`] over
    /// `$deleted`. A collection that does not ask is told of none, whatever its fields report, and
    /// nothing is read or kept for it. Asking is this replica's alone, not recorded with the
    /// fields nor told to others: a registry may begin to ask or stop in any version, and an
    /// install that begins writes no row again. Reports then cover the work done from that install
    /// on, and not what already waited to be sent. [`Registry::collections`] shows no such field.
    pub fn field_reporting_conflicts(mut self, name: &str) -> Collection {
        self.fields.push(Field {
            name: name.into(),
            kind: Kind::Plain,
            strategy: Strategy::Lww,
            reports_conflicts: true,
            fetch: Fetch::Automatic,
            stamp: None,
        });
        self
    }

    /// Declares a table the kernel does not sync whose `column` refers to this collection's rows.
    /// When two entities merge and one of their rows is given up, rows of `table` that point at
    /// it are moved to the row kept, unless that would break a constraint of `table`; those are
    /// left to its `ON DELETE` action. If that action refuses the deletion, the merge of the two
    /// rows waits, reported in [`crate::Applied::held`], and is tried again by every apply until
    /// the application lets the row go; meanwhile nothing written to that row is sent.
    pub fn local_dependent(mut self, table: &str, column: &str) -> Collection {
        self.local_dependents.push((table.into(), column.into()));
        self
    }

    /// A column this replica keeps for itself that must be filled when the kernel inserts a row,
    /// such as a `NOT NULL` column without a `DEFAULT`.
    pub fn local_default(mut self, column: &str, value: LocalDefault) -> Collection {
        self.local_defaults.push((column.into(), value));
        self
    }

    /// Declares fields that only make sense together, such as a status and the dates that go
    /// with it. A write to any of them records all of them at one clock, and the newest such
    /// write wins as a whole, so merging never yields a combination no replica wrote; a field of
    /// it whose part of that write has not arrived yet reads NULL. The exception is two writes
    /// at one clock, which two databases writing as one node make (see
    /// [`crate::SharedNode`]): each field then takes the greater of its two values, which can
    /// mix the writes. The fields must be plain fields merged by clock, not references nor part
    /// of the key.
    ///
    /// A write to a set travels whole. `fongo-sync-client` seals no envelope that ends one
    /// midway ([`crate::Replica::continues`]), and collecting holds back the row of a set write
    /// that seals to an envelope longer than the server accepts, as it holds back a row with a
    /// change too long ([`crate::TooLarge`]). Where a field of the set reports conflicts, every
    /// local edit to the set is remembered for every field of it, and a local write and a
    /// remote one are reported once, with every field of the set ([`crate::SetConflict`]), when
    /// one apply holds the remote write whole. A replica of an earlier version may cut a set
    /// write between two envelopes; the client's sync holds those together a while, and an
    /// apply that holds only part of a remote set write reports its fields' conflicts each on
    /// its own.
    ///
    /// A registry that draws a set anew (adds a field to one, merges two, or groups fields
    /// written apart) leaves the writes made before it holding only part of the new set. On
    /// install, each replica records such a set again for every entity whose set is not whole:
    /// each field with the value the merged changes hold, or for a field the registry has just
    /// declared that nothing holds yet, the value in the row, at the clock just past the latest
    /// write to the set this replica holds, carrying its own id; a set no change holds anything
    /// of takes the clock of a found row. A held-back row's values and an edit not yet collected
    /// are never sent this way: the edit is collected afterwards, as an edit. So an edit to the
    /// set made elsewhere and not yet received still wins, unless it was made in the same
    /// millisecond as that latest write, as is any part of that write still on its way, or it is
    /// older than that write and wrote a field of the new set that the write did not. Such an
    /// edit is lost for good: the record replaces it in the merge, so it does not come back when
    /// the set is later narrowed. Replicas that do this apart agree on one of their values. Sets
    /// removed, narrowed or reordered send nothing; a field that leaves a set shows its own
    /// latest write that the merge still holds, which the install writes into the rows: it
    /// writes every row of the collection again, in its one transaction. A replica with an edit
    /// to a field of the set that reports conflicts, not yet sent, is told of such a record as a
    /// [`crate::Conflict`] whose remote value is the base, and keeps its edit.
    ///
    /// Adding a field to a set changes what the set means. Where a replica still on the old
    /// registry writes the set after another has recorded it again, the new field reads NULL on
    /// every upgraded replica until that one upgrades and records the set again with the value
    /// it received, or its own if it received none; if the set is written on an upgraded replica
    /// meanwhile, that write records the NULL and the value is gone.
    pub fn together(mut self, fields: &[&str]) -> Collection {
        self.together
            .push(fields.iter().map(|f| (*f).into()).collect());
        self
    }

    /// Declares an identity: two live entities equal on all of `fields`, none of them null, are
    /// the same entity, and become one on every replica, with one row. Only a minted collection
    /// can have one, and the table should hold the fields `UNIQUE` together. A row that holds an
    /// identity only because it is out of date gives it up for the rest of an apply by taking
    /// NULL in one of its fields. Where every field refuses NULL, rows that swap identities
    /// cannot be written one at a time: they wait, reported in [`crate::Applied::held`], until
    /// the application changes its rows.
    pub fn identity(mut self, fields: &[&str]) -> Collection {
        self.identity
            .push(fields.iter().map(|f| (*f).into()).collect());
        self
    }

    /// A field that names a file stored beside the changes, holding an encoded [`FileRef`]
    /// ([`FileRef::encode`]) or NULL. It merges as a plain field merged by clock does, and the
    /// changes carry it as an ordinary blob. Any other value, whether the application wrote it, it
    /// was adopted from rows already there or it came from elsewhere, is kept, sent and shown as
    /// any value is, and names no file; an operation that collects one reports it in
    /// [`crate::FileChanges::not_references`]. A file field is not part of a natural key, whose
    /// entries are kept otherwise than by their winner, nor of a set of fields that change
    /// together, which a write to any of its fields records whole, and does not report conflicts.
    ///
    /// A field marked as naming files must be marked so in every version of the application that
    /// writes it, merged by clock, never part of a key, and never unmarked: a replica that does
    /// not know the field counts what it holds of it as last-writer-wins, and it can be relied on
    /// only while that is what the field is. See [`crate::Replica::refers`].
    ///
    /// What a database can tell it enforces: `install`, `install_step` and `resume` refuse
    /// ([`Error::FileKind`]) a registry that marks a field any registry the database was
    /// installed under declared otherwise, or declares otherwise a field one marked, even after
    /// a registry in between left the field out; a field none declared may be marked. Undetected
    /// are declarations made on other databases, those removed with an `uninstall`, and, on a
    /// database upgraded from layout 3 or 4, those of any registry but the last installed under
    /// the older layout, which recorded only that registry's fields.
    pub fn file(self, name: &str) -> Collection {
        self.file_fetched(name, Fetch::Automatic)
    }

    /// [`Collection::file`], with when a device fetches the files the field names. The mode is
    /// local behaviour: it is not recorded with the fields that name files, so a later registry
    /// may change it, and it changes nothing that is claimed, referred to or retired. A content
    /// named by fields of both modes is fetched automatically.
    pub fn file_fetched(mut self, name: &str, fetch: Fetch) -> Collection {
        self.fields.push(Field {
            name: name.into(),
            kind: Kind::File,
            strategy: Strategy::Lww,
            reports_conflicts: false,
            fetch,
            stamp: None,
        });
        self
    }

    /// A reference that goes null when its target is deleted (`ON DELETE SET NULL`). A NULL
    /// written once the target is gone is not sent, as the deletion has the reference read null
    /// on every replica, or name a row of the target's identity made elsewhere and not deleted,
    /// unless the row was also written otherwise since the last collect, or a
    /// `REPLACE` removed the target without running its delete triggers.
    pub fn reference(self, name: &str, collection: &str) -> Collection {
        self.refer(name, collection, false)
    }

    /// A reference whose row is deleted with its target (`ON DELETE CASCADE`).
    pub fn owner(self, name: &str, collection: &str) -> Collection {
        self.refer(name, collection, true)
    }

    fn refer(mut self, name: &str, collection: &str, owned: bool) -> Collection {
        self.fields.push(Field {
            name: name.into(),
            kind: Kind::Ref {
                collection: collection.into(),
                owned,
            },
            strategy: Strategy::Lww,
            reports_conflicts: false,
            fetch: Fetch::Automatic,
            stamp: None,
        });
        self
    }

    pub(crate) fn key_columns(&self) -> Vec<&str> {
        match &self.key {
            Key::Minted { column } => vec![column.as_str()],
            Key::Natural { fields } => fields.iter().map(String::as_str).collect(),
        }
    }

    /// Whether a row goes when the row this field refers to goes.
    pub(crate) fn owns_through(&self, field: &Field) -> bool {
        matches!(field.kind, Kind::Ref { owned: true, .. })
            || matches!(&self.key, Key::Natural { fields } if fields.contains(&field.name))
    }

    /// Which set of fields changing together holds `field`, if any.
    pub(crate) fn together_of(&self, field: &str) -> Option<usize> {
        self.together
            .iter()
            .position(|set| set.iter().any(|f| f == field))
    }

    /// Whether a local edit to `field` is remembered to be compared with remote edits: it
    /// reports conflicts, or is in a set with a field that does, which reports the set's every
    /// field ([`crate::SetConflict`]).
    pub(crate) fn remembers_edits(&self, field: &str) -> bool {
        let reports = |name: &str| {
            self.fields
                .iter()
                .any(|f| f.name == name && f.reports_conflicts)
        };
        reports(field)
            || self
                .together_of(field)
                .is_some_and(|s| self.together[s].iter().any(|f| reports(f)))
    }
}

/// The synced tables. A reference may name any minted collection; ownership may not go round in
/// a circle, and a collection may not own its own rows.
#[derive(Debug, Clone)]
pub struct Registry {
    collections: Vec<Collection>,
    /// Fields no longer used, as (collection, field); see [`Registry::retire`].
    retired: BTreeSet<(String, String)>,
    /// The collections that ask for the work deletions took; see
    /// [`Collection::field_reporting_conflicts`].
    reports_lost: BTreeSet<String>,
}

fn is_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl Registry {
    pub fn new(mut collections: Vec<Collection>) -> Result<Registry> {
        let bad = |message: String| Err(Error::Registry(message));
        let mut reports_lost = BTreeSet::new();
        for c in &mut collections {
            // Declared any other way it is refused below, as reserved.
            let asks = |f: &Field| {
                f.name == DELETED
                    && f.reports_conflicts
                    && f.stamp.is_none()
                    && f.strategy == Strategy::Lww
                    && matches!(f.kind, Kind::Plain)
            };
            if let Some(at) = c.fields.iter().position(asks) {
                c.fields.remove(at);
                reports_lost.insert(c.name.clone());
            }
        }
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut minted: BTreeSet<&str> = BTreeSet::new();
        for c in &collections {
            let mut names = vec![c.name.as_str(), c.table.as_str()];
            names.extend(c.key_columns());
            names.extend(c.fields.iter().map(|f| f.name.as_str()));
            for (table, column) in &c.local_dependents {
                names.push(table);
                names.push(column);
            }
            names.extend(c.local_defaults.iter().map(|(column, _)| column.as_str()));
            if let Some(name) = names.iter().find(|n| !is_identifier(n)) {
                return bad(format!(
                    "`{name}` in `{}` is not a plain identifier",
                    c.name
                ));
            }
            let tables = std::iter::once(c.table.as_str())
                .chain(c.local_dependents.iter().map(|(t, _)| t.as_str()));
            if let Some(table) = tables
                .into_iter()
                .find(|t| t.to_ascii_lowercase().starts_with("fongo_"))
            {
                return bad(format!(
                    "table `{table}` of `{}`: names beginning `fongo_` are reserved to the sync kernel",
                    c.name
                ));
            }
            // Capture triggers carry the collection's name, and SQLite compares names without case.
            if !seen.insert(c.name.to_ascii_lowercase()) {
                return bad(format!(
                    "collection `{}` is declared twice, letter case aside",
                    c.name
                ));
            }
            let mut fields: BTreeSet<&str> = BTreeSet::new();
            for f in &c.fields {
                if !fields.insert(&f.name) {
                    return bad(format!("`{}.{}` is declared twice", c.name, f.name));
                }
                if f.name == DELETED {
                    return bad(format!("`{}.{}` is reserved", c.name, f.name));
                }
            }
            if let Some((column, _)) = c.local_defaults.iter().find(|(column, _)| {
                fields.contains(column.as_str()) || c.key_columns().contains(&column.as_str())
            }) {
                return bad(format!(
                    "`{}.{column}` is synced, so cannot have a local default",
                    c.name
                ));
            }
            match &c.key {
                Key::Minted { column } => {
                    if fields.contains(column.as_str()) {
                        return bad(format!(
                            "`{}.{column}` is the minted key, not a field",
                            c.name
                        ));
                    }
                    minted.insert(&c.name);
                }
                Key::Natural { fields: key } => {
                    if key.is_empty() {
                        return bad(format!("`{}` has an empty key", c.name));
                    }
                    if let Some(missing) = key.iter().find(|k| !fields.contains(k.as_str())) {
                        return bad(format!("key field `{}.{missing}` is not declared", c.name));
                    }
                }
            }
            let mut grouped: BTreeSet<&str> = BTreeSet::new();
            for set in &c.together {
                if set.is_empty() {
                    return bad(format!("`{}` has an empty set of fields", c.name));
                }
                for name in set {
                    let Some(field) = c.fields.iter().find(|f| f.name == *name) else {
                        return bad(format!("`{}.{name}` is not declared", c.name));
                    };
                    if field.strategy != Strategy::Lww
                        || c.key_columns().contains(&name.as_str())
                        || c.owns_through(field)
                    {
                        return bad(format!(
                            "`{}.{name}` cannot change together with others",
                            c.name
                        ));
                    }
                    if !grouped.insert(name) {
                        return bad(format!("`{}.{name}` is in two sets", c.name));
                    }
                }
            }
            for f in c.fields.iter().filter(|f| matches!(f.kind, Kind::File)) {
                if f.strategy != Strategy::Lww
                    || f.reports_conflicts
                    || c.key_columns().contains(&f.name.as_str())
                    || c.together_of(&f.name).is_some()
                {
                    return bad(format!(
                        "`{}.{}` names files, so it is merged by clock, reports no conflicts, and is neither a key field nor in a set",
                        c.name, f.name
                    ));
                }
            }
            if let Some(refused) = c.fields.iter().find_map(|f| stamp_refused(c, f)) {
                return bad(refused);
            }
            for identity in &c.identity {
                if !matches!(c.key, Key::Minted { .. }) {
                    return bad(format!(
                        "`{}` has an identity but is not a minted collection",
                        c.name
                    ));
                }
                if identity.is_empty() {
                    return bad(format!("`{}` has an empty identity", c.name));
                }
                if let Some(missing) = identity.iter().find(|k| !fields.contains(k.as_str())) {
                    return bad(format!(
                        "identity field `{}.{missing}` is not declared",
                        c.name
                    ));
                }
                // A value a row gave up comes back as its entity's greatest, and joins the row to
                // whichever row holds that value next.
                if let Some(greatest) = c
                    .fields
                    .iter()
                    .find(|f| f.strategy == Strategy::Max && identity.contains(&f.name))
                {
                    return bad(format!(
                        "identity field `{}.{}` merges by greatest value; an identity field merges by clock",
                        c.name, greatest.name
                    ));
                }
            }
        }
        for c in &collections {
            for f in &c.fields {
                if let Kind::Ref { collection, .. } = &f.kind
                    && !minted.contains(collection.as_str())
                {
                    return bad(format!(
                        "`{}.{}` refers to `{collection}`, which is not a minted collection",
                        c.name, f.name
                    ));
                }
                // Two replicas could each make one row the owner of the other.
                if matches!(&f.kind, Kind::Ref { collection, owned: true } if *collection == c.name)
                {
                    return bad(format!("`{}.{}` makes a row own its kind", c.name, f.name));
                }
            }
        }
        let owners: Vec<BTreeSet<usize>> = collections
            .iter()
            .map(|c| {
                c.fields
                    .iter()
                    .filter(|f| c.owns_through(f))
                    .filter_map(|f| match &f.kind {
                        Kind::Ref { collection, .. } => {
                            collections.iter().position(|o| o.name == *collection)
                        }
                        Kind::Plain | Kind::File => None,
                    })
                    .collect()
            })
            .collect();
        let mut placed = vec![false; collections.len()];
        for _ in 0..collections.len() {
            let ready = (0..collections.len())
                .find(|&i| !placed[i] && owners[i].iter().all(|&o| placed[o]));
            let Some(ready) = ready else {
                let stuck = (0..collections.len()).find(|&i| !placed[i]);
                return bad(format!(
                    "`{}` is owned, through others, by itself",
                    stuck.map_or("", |i| collections[i].name.as_str())
                ));
            };
            placed[ready] = true;
        }
        let registry = Registry {
            collections,
            retired: BTreeSet::new(),
            reports_lost,
        };
        registry.model_schema().check().map_err(Error::Registry)?;
        Ok(registry)
    }

    /// Declares that `collection.field`, which a registry this database was installed under
    /// declared, is no longer used: its column may be dropped or renamed. A registry lacking a
    /// field the database knows is otherwise refused, as one of an older version of the
    /// application ([`Error::NewerRegistry`]). A retired field is neither captured nor shown, and
    /// what other devices write to it is kept as for any field this registry does not declare.
    /// `collection` must be declared, and `field` must not be one of its fields or key columns.
    ///
    /// Declaring a retired field again later is adding a field: what its column holds then is
    /// taken as the oldest write, so what the application wrote to that column while the field
    /// was retired gives way to every write of the field made elsewhere, and is lost where there
    /// is one.
    pub fn retire(mut self, collection: &str, field: &str) -> Result<Registry> {
        let Some(c) = self.collections.iter().find(|c| c.name == collection) else {
            return Err(Error::Registry(format!(
                "`{collection}.{field}` is retired, but `{collection}` is not declared"
            )));
        };
        if c.fields.iter().any(|f| f.name == field) || c.key_columns().contains(&field) {
            return Err(Error::Registry(format!(
                "`{collection}.{field}` is both declared and retired"
            )));
        }
        self.retired.insert((collection.into(), field.into()));
        Ok(self)
    }

    /// Whether `collection` asks for the work deletions took, or any does with `None`; see
    /// [`Collection::field_reporting_conflicts`].
    pub(crate) fn reports_lost(&self, collection: Option<&str>) -> bool {
        match collection {
            Some(name) => self.reports_lost.contains(name),
            None => !self.reports_lost.is_empty(),
        }
    }

    /// Whether `collection.field` is retired; see [`Registry::retire`].
    pub(crate) fn retired(&self, collection: &str, field: &str) -> bool {
        self.retired
            .contains(&(collection.to_string(), field.to_string()))
    }

    /// The reference model's schema for these collections, which says what replicas using this
    /// registry must converge to. A field in a natural key that refers to another collection owns
    /// the row, since the row's identity goes with its target.
    pub fn model_schema(&self) -> model::Schema {
        let collections = self
            .collections
            .iter()
            .map(|c| model::Collection {
                name: c.name.clone(),
                identity: match &c.key {
                    Key::Minted { .. } => model::Identity::Minted,
                    Key::Natural { fields } => model::Identity::Natural(fields.clone()),
                },
                fields: c
                    .fields
                    .iter()
                    .map(|f| model::Field {
                        name: f.name.clone(),
                        kind: match &f.kind {
                            Kind::Plain | Kind::File => model::FieldKind::Plain,
                            Kind::Ref { collection, .. } if c.owns_through(f) => {
                                model::FieldKind::Owner(collection.clone())
                            }
                            Kind::Ref { collection, .. } => {
                                model::FieldKind::Reference(collection.clone())
                            }
                        },
                        strategy: f.strategy,
                    })
                    .collect(),
                identity_keys: c.identity.clone(),
                together: c.together.clone(),
            })
            .collect();
        model::Schema::new(collections)
    }

    pub fn collections(&self) -> &[Collection] {
        &self.collections
    }

    pub(crate) fn index(&self, name: &str) -> Option<usize> {
        self.collections.iter().position(|c| c.name == name)
    }

    /// Whether `collection.field` is declared as naming files.
    pub fn is_file(&self, collection: &str, field: &str) -> bool {
        self.collections.iter().any(|c| {
            c.name == collection
                && c.fields
                    .iter()
                    .any(|f| f.name == field && matches!(f.kind, Kind::File))
        })
    }

    /// Every field declared as naming files, as (collection, field), in registry order.
    pub fn file_fields(&self) -> Vec<(&str, &str)> {
        self.collections
            .iter()
            .flat_map(|c| {
                c.fields
                    .iter()
                    .filter(|f| matches!(f.kind, Kind::File))
                    .map(|f| (c.name.as_str(), f.name.as_str()))
            })
            .collect()
    }
}

impl Registry {
    /// Every field declared as naming files with its fetch mode, as (collection, field, mode), in
    /// registry order: what a device compares to tell that a mode changed.
    pub fn fetch_modes(&self) -> Vec<(&str, &str, Fetch)> {
        self.collections
            .iter()
            .flat_map(|c| {
                c.fields
                    .iter()
                    .filter(|f| matches!(f.kind, Kind::File))
                    .map(|f| (c.name.as_str(), f.name.as_str(), f.fetch))
            })
            .collect()
    }

    /// The fields declared as naming files and fetched automatically, as (collection, field).
    pub(crate) fn automatic_fields(&self) -> Vec<(&str, &str)> {
        self.fetch_modes()
            .into_iter()
            .filter(|(_, _, m)| *m == Fetch::Automatic)
            .map(|(c, f, _)| (c, f))
            .collect()
    }

    /// Whether `collection.field` is declared as naming files fetched automatically.
    pub(crate) fn is_automatic(&self, collection: &str, field: &str) -> bool {
        self.fetch_modes()
            .iter()
            .any(|&(c, f, m)| c == collection && f == field && m == Fetch::Automatic)
    }
}

/// The file a value names, if it is an encoded [`FileRef`].
pub(crate) fn file_of(value: &Value) -> Option<FileRef> {
    match value {
        Value::Blob(bytes) => FileRef::decode(bytes).ok(),
        _ => None,
    }
}

impl Registry {
    /// A text [`Registry::decode`] rebuilds this registry from, kept with the rows a first
    /// install in steps records, so they are adopted under the registry they were recorded
    /// with.
    pub(crate) fn encode(&self) -> String {
        let mut lines = Vec::new();
        for c in &self.collections {
            lines.push(match &c.key {
                Key::Minted { column } => format!("C\t{}\t{}\tM\t{column}", c.name, c.table),
                Key::Natural { fields } => {
                    format!("C\t{}\t{}\tN\t{}", c.name, c.table, fields.join(","))
                }
            });
            for f in &c.fields {
                let (kind, target, owned) = match &f.kind {
                    Kind::Plain => ("P", "", false),
                    Kind::File => ("B", "", false),
                    Kind::Ref { collection, owned } => ("R", collection.as_str(), *owned),
                };
                let strategy = match f.strategy {
                    Strategy::Lww => "Lww",
                    Strategy::Max => "Max",
                };
                lines.push(format!(
                    "F\t{}\t{kind}\t{target}\t{}\t{strategy}\t{}",
                    f.name,
                    u8::from(owned),
                    u8::from(f.reports_conflicts)
                ));
            }
            for set in &c.identity {
                lines.push(format!("I\t{}", set.join(",")));
            }
            for set in &c.together {
                lines.push(format!("T\t{}", set.join(",")));
            }
            for (table, column) in &c.local_dependents {
                lines.push(format!("D\t{table}\t{column}"));
            }
        }
        lines.join("\n")
    }

    /// The registry [`Registry::encode`] wrote, with the local defaults `current` gives its
    /// collections: no SQL is read back from the database. Its names are checked as any
    /// registry's are.
    pub(crate) fn decode(text: &str, current: &Registry) -> Result<Registry> {
        let bad = || Error::Corrupt("a recorded registry does not parse".into());
        let list = |s: &str| -> Vec<String> {
            s.split(',')
                .filter(|p| !p.is_empty())
                .map(str::to_string)
                .collect()
        };
        let mut collections: Vec<Collection> = Vec::new();
        for line in text.lines() {
            let parts: Vec<&str> = line.split('\t').collect();
            if parts[0] == "C" {
                let key = match (parts.get(3), parts.get(4)) {
                    (Some(&"M"), Some(column)) => Key::Minted {
                        column: (*column).to_string(),
                    },
                    (Some(&"N"), Some(fields)) => Key::Natural {
                        fields: list(fields),
                    },
                    _ => return Err(bad()),
                };
                collections.push(Collection {
                    name: parts.get(1).ok_or_else(bad)?.to_string(),
                    table: parts.get(2).ok_or_else(bad)?.to_string(),
                    key,
                    fields: Vec::new(),
                    identity: Vec::new(),
                    local_dependents: Vec::new(),
                    local_defaults: Vec::new(),
                    together: Vec::new(),
                });
                continue;
            }
            let c = collections.last_mut().ok_or_else(bad)?;
            match parts.as_slice() {
                ["F", name, kind, target, owned, strategy, reports] => c.fields.push(Field {
                    name: (*name).to_string(),
                    kind: match *kind {
                        "P" => Kind::Plain,
                        "B" => Kind::File,
                        "R" => Kind::Ref {
                            collection: (*target).to_string(),
                            owned: *owned == "1",
                        },
                        _ => return Err(bad()),
                    },
                    strategy: match *strategy {
                        "Lww" => Strategy::Lww,
                        "Max" => Strategy::Max,
                        _ => return Err(bad()),
                    },
                    reports_conflicts: *reports == "1",
                    fetch: Fetch::Automatic,
                    stamp: None,
                }),
                ["I", set] => c.identity.push(list(set)),
                ["T", set] => c.together.push(list(set)),
                ["D", table, column] => c
                    .local_dependents
                    .push(((*table).to_string(), (*column).to_string())),
                _ => return Err(bad()),
            }
        }
        for c in &mut collections {
            if let Some(now) = current.collections.iter().find(|n| n.name == c.name) {
                c.local_defaults.clone_from(&now.local_defaults);
            }
        }
        // How a field's writes are dated is not recorded: the current registry's stamps date what
        // the recorded one adopts, each where the recorded registry admits it.
        for c in &mut collections {
            let Some(now) = current.collections.iter().find(|n| n.name == c.name) else {
                continue;
            };
            for f in &mut c.fields {
                f.stamp = now
                    .fields
                    .iter()
                    .find(|n| n.name == f.name)
                    .and_then(|n| n.stamp.clone());
            }
            let refused: Vec<usize> = (0..c.fields.len())
                .filter(|&i| stamp_refused(c, &c.fields[i]).is_some())
                .collect();
            for i in refused {
                c.fields[i].stamp = None;
            }
        }
        // What is asked for is the current registry's too.
        let mut registry = Registry::new(collections)?;
        registry.reports_lost.clone_from(&current.reports_lost);
        Ok(registry)
    }
}

/// Why field `f` of collection `c` may not be dated by the stamp it names, where it names one.
fn stamp_refused(c: &Collection, f: &Field) -> Option<String> {
    let stamp = f.stamp.as_ref()?;
    let by = c.fields.iter().find(|s| s.name == *stamp);
    if !by.is_some_and(|s| {
        matches!(s.kind, Kind::Plain)
            && s.strategy == Strategy::Max
            && s.stamp.is_none()
            && !c.key_columns().contains(&s.name.as_str())
    }) {
        return Some(format!(
            "`{}.{}` is stamped by `{stamp}`, which is not a plain field of `{}` merged by greatest value and outside its key: a stamp is an integer field of the same collection",
            c.name, f.name, c.name
        ));
    }
    if !matches!(f.kind, Kind::Plain)
        || f.strategy != Strategy::Lww
        || f.reports_conflicts
        || c.key_columns().contains(&f.name.as_str())
        || c.together_of(&f.name).is_some()
        || c.identity.iter().flatten().any(|i| *i == f.name)
    {
        return Some(format!(
            "`{}.{}` is stamped, so it is a plain field merged by clock that reports no conflicts, outside the key, the identities and the sets",
            c.name, f.name
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reference_names_a_minted_collection_declared_anywhere() {
        let books = Collection::minted("books", "books", "id").reference("author_id", "authors");
        let authors = Collection::minted("authors", "authors", "id").reference("best", "books");
        assert!(Registry::new(vec![books.clone(), authors.clone()]).is_ok());
        let tags = Collection::natural("tags", "tags", &["tag"]).field("tag");
        let wrong = Collection::minted("books", "books", "id").reference("tag", "tags");
        assert!(Registry::new(vec![tags, wrong]).is_err());
    }

    #[test]
    fn owners_come_first_and_may_not_go_round() {
        let notes = Collection::minted("notes", "notes", "id").owner("book_id", "books");
        let books = Collection::minted("books", "books", "id").owner("shelf_id", "shelves");
        let shelves = Collection::minted("shelves", "shelves", "id").field("name");
        assert!(Registry::new(vec![notes.clone(), books, shelves]).is_ok());
        let circle = Collection::minted("books", "books", "id").owner("note_id", "notes");
        assert!(Registry::new(vec![notes, circle]).is_err());
        let own_kind = Collection::minted("books", "books", "id").owner("parent", "books");
        assert!(Registry::new(vec![own_kind]).is_err());
        let referring = Collection::minted("books", "books", "id").reference("sequel", "books");
        assert!(Registry::new(vec![referring]).is_ok());
    }

    #[test]
    fn two_collections_named_alike_but_for_letter_case_are_refused() {
        let items = Collection::minted("items", "items", "id").field("title");
        let others = Collection::minted("Items", "others", "id").field("title");
        assert!(matches!(
            Registry::new(vec![items, others]),
            Err(Error::Registry(_))
        ));
    }

    #[test]
    fn names_that_could_break_out_of_sql_are_refused() {
        let c = Collection::minted("books", "books\"; DROP TABLE x; --", "id");
        assert!(Registry::new(vec![c]).is_err());
    }

    #[test]
    fn a_natural_key_names_declared_fields() {
        let c = Collection::natural("settings", "settings", &["key"]).field("value");
        assert!(Registry::new(vec![c]).is_err());
        let c = Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value");
        assert!(Registry::new(vec![c]).is_ok());
    }

    #[test]
    fn fields_that_change_together_are_declared_merged_by_clock_and_in_one_set() {
        let books = || {
            Collection::minted("books", "books", "id")
                .field("status")
                .field("finished")
                .field_with("pages", Strategy::Max)
        };
        assert!(Registry::new(vec![books().together(&["status", "finished"])]).is_ok());
        assert!(Registry::new(vec![books().together(&["status", "started"])]).is_err());
        assert!(Registry::new(vec![books().together(&["status", "pages"])]).is_err());
        let owned = Collection::minted("notes", "notes", "id")
            .owner("book_id", "books")
            .reference("next", "notes")
            .field("body");
        let registry = |set: &[&str]| Registry::new(vec![books(), owned.clone().together(set)]);
        assert!(registry(&["body", "next"]).is_err());
        assert!(registry(&["body", "book_id"]).is_err());
        let twice = books()
            .together(&["status", "finished"])
            .together(&["finished"]);
        assert!(Registry::new(vec![twice]).is_err());
        assert!(Registry::new(vec![books().together(&[])]).is_err());
    }

    #[test]
    fn the_model_schema_keeps_keys_owners_and_sets() {
        let registry = Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("isbn")
                .field_with("pages", Strategy::Max)
                .reference("sequel", "books")
                .field("status")
                .field("finished")
                .together(&["status", "finished"])
                .identity(&["isbn"]),
            Collection::natural("tags", "tags", &["book_id", "tag"])
                .reference("book_id", "books")
                .field("tag"),
            Collection::minted("notes", "notes", "id").owner("book_id", "books"),
        ])
        .unwrap();
        let schema = registry.model_schema();
        assert_eq!(schema.check(), Ok(()));
        let expected = model::Schema::new(vec![
            model::Collection::minted("books")
                .plain("isbn", Strategy::Lww)
                .plain("pages", Strategy::Max)
                .reference("sequel", "books")
                .plain("status", Strategy::Lww)
                .plain("finished", Strategy::Lww)
                .identity_key(&["isbn"])
                .together(&["status", "finished"]),
            model::Collection::natural("tags", &["book_id", "tag"])
                .owner("book_id", "books")
                .plain("tag", Strategy::Lww),
            model::Collection::minted("notes").owner("book_id", "books"),
        ]);
        assert_eq!(schema, expected);
    }

    #[test]
    fn a_file_field_reads_back_from_its_text() {
        let registry = Registry::new(vec![
            Collection::minted("books", "books", "id")
                .field("title")
                .file("cover"),
        ])
        .unwrap();
        let text = registry.encode();
        let back = Registry::decode(&text, &registry).unwrap();
        assert_eq!(back.encode(), text);
        assert!(back.is_file("books", "cover") && !back.is_file("books", "title"));
        assert_eq!(back.file_fields(), [("books", "cover")]);
    }

    /// A recorded registry takes each of the current one's stamps it admits, field by field: one
    /// it cannot take, as where it merges the stamp by clock, leaves the others.
    #[test]
    fn a_recorded_registry_takes_each_stamp_it_admits() {
        let choices = |name: &str, at: Strategy| {
            Collection::natural(name, name, &["provider"])
                .field("provider")
                .field_with("at", at)
        };
        let recorded = Registry::new(vec![
            choices("choices", Strategy::Lww).field("enabled"),
            choices("others", Strategy::Max).field("enabled"),
        ])
        .unwrap();
        let current = Registry::new(vec![
            choices("choices", Strategy::Max).field_stamped("enabled", "at"),
            choices("others", Strategy::Max).field_stamped("enabled", "at"),
        ])
        .unwrap();
        let back = Registry::decode(&recorded.encode(), &current).unwrap();
        let stamp = |collection: &str| {
            back.collections()
                .iter()
                .find(|c| c.name == collection)
                .and_then(|c| c.fields.iter().find(|f| f.name == "enabled"))
                .and_then(|f| f.stamp.clone())
        };
        assert_eq!(stamp("choices"), None);
        assert_eq!(stamp("others").as_deref(), Some("at"));
    }

    #[test]
    fn a_local_default_is_for_a_column_that_is_not_synced() {
        let books = || Collection::minted("books", "books", "id").field("title");
        let default = || LocalDefault::Value(Value::Int(0));
        assert!(Registry::new(vec![books().local_default("seen", default())]).is_ok());
        assert!(Registry::new(vec![books().local_default("title", default())]).is_err());
        assert!(Registry::new(vec![books().local_default("id", default())]).is_err());
    }

    #[test]
    fn an_identity_names_declared_fields_of_a_minted_collection() {
        let books = || Collection::minted("books", "books", "id").field("isbn");
        assert!(Registry::new(vec![books().identity(&["isbn"])]).is_ok());
        assert!(Registry::new(vec![books().identity(&["issn"])]).is_err());
        assert!(Registry::new(vec![books().identity(&[])]).is_err());
        let settings = Collection::natural("settings", "settings", &["key"])
            .field("key")
            .field("value")
            .identity(&["value"]);
        assert!(Registry::new(vec![settings]).is_err());
    }
}
