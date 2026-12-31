#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    /// SQLite refused a statement; `code` is its extended result code. Where it was a write of a
    /// synced row, `message` ends with the table and the row's sync ID, which
    /// [`crate::Replica::key_for_gid`] finds the row by. Where it moved the rows that name a row
    /// a merge gives up, it ends with their table and the table and sync ID of the row given up.
    #[error("sqlite: {message} (code {code})")]
    Sqlite { code: i32, message: String },
    /// The registry cannot be used: it does not hold together, the tables cannot carry it, the
    /// database stores text in another encoding than UTF-8 (refused at install and resume), the
    /// connection binds to a statement fewer variables than the kernel's own statements or a
    /// write of a row of a collection bind (`SQLITE_LIMIT_VARIABLE_NUMBER`, refused at install
    /// and resume), or it gives a collection another key, or a field another kind, than a
    /// registry this database was installed under. The operation refused before changing
    /// anything.
    #[error("registry: {0}")]
    Registry(String),
    /// A trigger of the application's has the name of a capture trigger the kernel makes for a
    /// collection of the registry, `fongo_<collection>_ai`, `_au` or `_ad`, or
    /// `fongo_<collection>$moved_au` or `$leaving_ad`, in any case. An install or
    /// resume refused it before changing anything; renaming the trigger lets it run.
    #[error("the trigger `{name}` has a name reserved to the sync kernel's capture triggers")]
    Reserved { name: String },
    /// The registry declares `collection.field` as naming files where a registry this database
    /// was installed under declared it as a field that names none, or the reverse
    /// (`names_files` says which the registry asks for). A version that wrote references to a
    /// plain field sent them with no claim on their files, so a field never becomes one that
    /// names files, nor stops being one: use a new field. Every operation that reads the registry,
    /// `install`, `install_step`, `resume`, `suspend`, `collect`, `collect_step`, `apply`,
    /// `resend`, `purge_step` and `declare_same` among them, refuses before changing anything; see [`crate::Collection::file`] for what is recorded.
    #[error(
        "`{collection}.{field}` was declared otherwise by a registry this database was installed under; a field never becomes or stops being one that names files, so use a new field"
    )]
    FileKind {
        collection: String,
        field: String,
        names_files: bool,
    },
    /// The registry lacks `collection.field`, which a registry this database was installed under
    /// declared for a collection this one declares too: the database was used by a newer version
    /// of the application, and this registry would neither capture nor show what that version
    /// wrote there, so the edits made to it meanwhile would be lost. Every operation that reads
    /// the registry refuses as it refuses [`Error::FileKind`], before changing anything; the newer
    /// version opens the database as it left it. A field is never left out of a registry: one an
    /// application no longer uses is retired with [`crate::Registry::retire`].
    ///
    /// The same error refuses a registry that lacks a whole collection whose rows name rows of a
    /// collection it has, by a field declared as a reference to it or through a foreign key with
    /// an `ON DELETE` or `ON UPDATE` action, as long as the collection's table is there: what a
    /// program with this registry did to the rows named would remove or change the others unseen,
    /// their unsent edits with them. An application that no longer has such a collection drops its
    /// table too, in a migration between a [`crate::Replica::suspend`], which alone is not refused
    /// so, and the resume. Any other collection a registry leaves out is not refused: its changes,
    /// and the edits made to it that wait to be collected, are kept for a registry that has it, and
    /// a later install of that registry finds the collection's capture lost and refuses with
    /// [`Error::Suspended`] until [`crate::Replica::resume`] compares its table with what the
    /// kernel last saw.
    #[error(
        "this database was used by a newer version of the application, which has `{collection}.{field}`; this registry lacks it"
    )]
    NewerRegistry { collection: String, field: String },
    #[error("sync state is corrupt: {0}")]
    Corrupt(String),
    /// The database holds none of the kernel's tables: it was never installed, or was
    /// uninstalled. [`crate::Replica::install`] lays them down.
    #[error("the sync kernel is not installed in this database; install it first")]
    NotInstalled,
    /// Capture is suspended ([`crate::Replica::suspend`]): rows written meanwhile are known only
    /// once [`crate::Replica::resume`] compares the tables with what the kernel last saw, so
    /// nothing that would collect, merge or put the triggers back runs until then.
    #[error("change capture is suspended; resume it first")]
    Suspended,
    /// The kernel's tables are of a layout later than any this build knows, laid down by a newer
    /// build. Nothing is read or changed; only a build that knows `found` can use them.
    #[error(
        "the sync kernel's tables are of layout {found}, newer than layout {known}, the latest this build knows"
    )]
    NewerLayout { found: i64, known: i64 },
    /// The kernel's tables are of an earlier layout that [`crate::Replica::install`] upgrades in
    /// place. Nothing else runs on them until it has.
    #[error(
        "the sync kernel's tables are of layout {found}, older than layout {known}; install to upgrade them first"
    )]
    OlderLayout { found: i64, known: i64 },
    /// The kernel's tables are of a layout this build neither uses nor upgrades, or record none.
    /// [`crate::Replica::uninstall`] removes them.
    #[error(
        "the sync kernel's tables are of layout {found:?}, which this build cannot upgrade to layout {known}; uninstall them first"
    )]
    UnknownLayout { found: Option<i64>, known: i64 },
    /// A natural key of `collection` holds, or may hold, a real, and the SQLite linked (`release`)
    /// writes a real in JSON as other text than the kernel keys a row by, which is SQLite
    /// 3.54.1's: the key the capture triggers write for such a row would not name it, or name
    /// another. An install refuses a registry that keys a collection by a column of `REAL`
    /// affinity, and every call refuses where it meets a real in a natural key, before changing
    /// anything. A SQLite that writes reals as 3.54.1 does (3.54.1 and 3.55.0 were checked to)
    /// opens the database as it was left.
    #[error(
        "`{collection}` is keyed by reals, and SQLite {release}, linked here, writes a real as other text than the sync kernel keys a row by; link SQLite 3.54.1 or later"
    )]
    RealKeys { collection: String, release: String },
    /// The connection stores texts, blobs and rows of at most `allowed` bytes
    /// (`SQLITE_LIMIT_LENGTH`), fewer than the `needed` SQLite stores unless told otherwise: a value
    /// another device wrote might not fit. Every call that writes refuses such a connection, before
    /// changing anything; those that only read do not. The application raises the limit on every
    /// connection it gives the kernel, and calls again; nothing kept in the database is lost
    /// meanwhile. `needed` is 1,000,000,000, or the most the SQLite linked was compiled to store
    /// where that is less.
    ///
    /// The kernel sees no other connection. One of the application's own that writes to a synced
    /// table must not have the limit lowered either: reading or measuring a value longer than it, or
    /// updating its row, fails there with `SQLITE_TOOBIG`, while reading the row's other columns
    /// works, and deleting or replacing the row succeeds and is sent.
    #[error(
        "this connection stores at most {allowed} bytes in a value, and the sync kernel needs {needed} to keep every device's values whole; raise SQLITE_LIMIT_LENGTH on every connection given to it"
    )]
    LengthLimit { needed: i64, allowed: i64 },
    /// [`crate::Replica::declare_same`] refused to make two rows one; nothing was written.
    #[error("two rows cannot be declared the same: {0}")]
    Refused(#[from] Refusal),
}

/// Why [`crate::Replica::declare_same`] refused. What concerns the rows is checked after the rows
/// written since the last collect are collected, so a row the application has just written
/// counts as written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Refusal {
    /// The collection is keyed by its fields: two keys made one would both answer for the one
    /// record, and a row later inserted at either key would vanish into it.
    #[error(
        "{collection} is keyed by its fields; only rows of a minted collection can be made one"
    )]
    Natural { collection: String },
    /// No row of the collection has this key.
    #[error("no row has the key {key}")]
    Missing { key: String },
    /// The row waits: its entity is held back ([`crate::Applied::held`]), or it is a row a
    /// merge gave up that another table still holds. Settle it first.
    #[error("the row {key} is held back")]
    Held { key: String },
    /// The row has a write held back for its size ([`crate::TooLarge`]): declaring it would
    /// leave that write with nowhere to go. The application shortens the value first.
    #[error("the row {key} has a write too large to send")]
    TooLarge { key: String },
    /// The row is held back because it cannot be sent as it is written ([`crate::Unsendable`]):
    /// declaring it would leave that write with nowhere to go. The application rewrites the
    /// value first.
    #[error("the row {key} cannot be sent as it is written")]
    Unsendable { key: String },
    /// The row stands for nothing shown: it could not be collected, or its entity is not live.
    #[error("the row {key} stands for no record shown")]
    NotShown { key: String },
    /// For some identity, each of the two rows shows a value in every one of its fields, none of
    /// them null, and the two differ in at least one field: they name two different things.
    #[error("the two rows differ on the identity {fields:?}")]
    Identity { fields: Vec<String> },
}

pub type Result<T> = std::result::Result<T, Error>;
