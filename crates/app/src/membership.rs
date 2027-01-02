//! Creating, joining and leaving a library, with the device's credentials stored before the
//! server is asked, so that a create or join whose answer was lost is repeated by calling again,
//! registering nothing twice.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use fongo_sync_client::protocol::{ContentHash, DeviceId, FileRef, LibraryId};
use fongo_sync_client::sqlite::{Error as KernelError, Installed, Replica};
use fongo_sync_client::{
    Credentials, DeviceList, Error as ClientError, FileStore, PartialToken, Registered, Removal,
    Request, Response, Standing, StoreError, Transport, TransportError, WrapListing,
};
use sqlx::Connection;
use sqlx::sqlite::SqliteConnection;

use crate::hosted::{Link, LinkSeen};
use crate::library::{BoxError, Hooks, Library, Problem, Step};
use crate::notices::{self, NoticesError, Told};
use crate::round::{SyncError, SyncLock};

/// How a device came to its library, kept with its credentials so that an attempt whose answer
/// was lost is repeated only by one of its kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Purpose {
    Create,
    Join,
}

/// What the server's answer to a create or join said of the device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Registration {
    /// Stored before the server is asked, and kept until change capture is installed: while
    /// sync is off, calling again registers the same credentials again, which registers nothing
    /// twice.
    Pending,
    /// Listed with the wrap key and membership proof the credentials make.
    Member,
    /// Listed with another wrap key or membership proof, or without one: the device syncs, but
    /// cannot count on being sent a new library secret ([`fongo_sync_client::Registered`]).
    Otherwise,
}

/// A device's place in a library, which a [`CredentialStore`] keeps.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Identity {
    pub credentials: Credentials,
    /// The server, in the application's words, such as its address: a create or join stored for
    /// another server is not repeated.
    pub server: String,
    pub purpose: Purpose,
    pub registration: Registration,
    /// A create went out with these credentials, or may have: the library they name may exist.
    /// A move stores its credentials, then marks them so, and stores them again, just before it
    /// asks the server to create the library, and unmarks them only where it marked them and the
    /// transport says that create never left ([`fongo_sync_client::TransportError::is_unsent`]).
    /// Credentials a move stored for a create keep it from going elsewhere while so marked
    /// ([`MembershipError::RemakeUnfinished`]), and are dropped while not.
    pub create_sent: bool,
    /// The library's link to a subscription on a hosted site, if any ([`Library::start_link`]).
    pub link: Option<Link>,
}

impl Identity {
    pub fn new(credentials: Credentials, server: impl Into<String>, purpose: Purpose) -> Identity {
        Identity {
            credentials,
            server: server.into(),
            purpose,
            registration: Registration::Pending,
            create_sent: false,
            link: None,
        }
    }

    pub(crate) fn same(&self, other: &Identity) -> bool {
        *self.credentials.to_bytes() == *other.credentials.to_bytes()
            && self.server == other.server
            && self.purpose == other.purpose
            && self.registration == other.registration
            && self.create_sent == other.create_sent
            && self.link == other.link
    }
}

/// An [`Identity`] as a status shows it, without its secrets.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Peeked {
    pub library: LibraryId,
    pub server: String,
    pub purpose: Purpose,
    pub registration: Registration,
    pub link: Option<LinkSeen>,
}

impl Peeked {
    pub fn new(
        library: LibraryId,
        server: impl Into<String>,
        purpose: Purpose,
        registration: Registration,
        link: Option<LinkSeen>,
    ) -> Peeked {
        Peeked {
            library,
            server: server.into(),
            purpose,
            registration,
            link,
        }
    }

    pub fn of(identity: &Identity) -> Peeked {
        Peeked::new(
            identity.credentials.library_id(),
            identity.server.clone(),
            identity.purpose,
            identity.registration,
            identity.link.as_ref().map(LinkSeen::of),
        )
    }
}

/// Where the application keeps the device's [`Identity`], its secrets among it: the platform's
/// keychain, or a file only the application reads. Implement it with `async fn`; the futures must
/// be `Send`. The library's create, join, leave and moves call it under the library's
/// [`SyncLock`](crate::SyncLock), so that no two processes store at once, the later over the
/// other's identity: anything else that stores or removes the identity holds the lock too.
///
/// Beside the device's own identity it keeps the identity of the library a move goes to
/// ([`Library::remake`], [`Library::follow`]) until the move commits. The two are kept apart: a
/// change to one never changes the other, nor removes anything the other's secrets are in, such as
/// a keychain item both name once the device's own identity is the one the move stored.
pub trait CredentialStore: Send + Sync {
    /// The identity stored, if any.
    fn load(&self) -> impl Future<Output = Result<Option<Identity>, BoxError>> + Send;
    /// Stores `identity` in place of any, durably: once it returns, a load after a crash gives
    /// it.
    fn store(&self, identity: &Identity) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Removes the identity stored; where none is, does nothing.
    fn remove(&self) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Removes an identity that failed to load during [`Library::leave_and_discard`].
    /// The library calls the returned function under the sync lock if the
    /// confirmation read errors or uninstall fails. On success
    /// [`Self::remove_next`] can finish any deferred cleanup. By default this
    /// calls [`Self::remove`] and cannot undo it.
    fn remove_unloaded(
        &self,
    ) -> impl Future<Output = Result<impl FnOnce() -> Result<(), BoxError> + Send, BoxError>> + Send
    {
        async {
            self.remove().await?;
            Ok(|| Ok(()))
        }
    }

    /// The identity of the library a move goes to, if any is stored. One that cannot be read as an
    /// identity at all, as one the store would not have written, is none; one whose secrets cannot
    /// be read now, as in a keychain that is locked, is an error.
    fn load_next(&self) -> impl Future<Output = Result<Option<Identity>, BoxError>> + Send;
    /// Stores `identity` as the one a move goes to, in place of any, durably.
    fn store_next(&self, identity: &Identity) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Removes the identity a move goes to; where none is, does nothing.
    fn remove_next(&self) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Makes the identity a move goes to the device's own, in place of it, and keeps none for a
    /// move. A load after a stop part-way gives one of the two. By default it stores the one and
    /// then removes the other, so that a stop between the two leaves both of one library, which the
    /// next move or [`Library::finish_move`] removes as left over.
    fn switch_to_next(&self) -> impl Future<Output = Result<(), BoxError>> + Send {
        async {
            let next = self
                .load_next()
                .await?
                .ok_or("no identity is stored for a move")?;
            self.store(&next).await?;
            self.remove_next().await
        }
    }

    /// The identity stored, without its secrets, so that a store whose secrets are behind a
    /// prompt, as in a keychain, can answer a status without one. By default
    /// [`CredentialStore::load`]'s.
    fn peek(&self) -> impl Future<Output = Result<Option<Peeked>, BoxError>> + Send {
        async { Ok(self.load().await?.as_ref().map(Peeked::of)) }
    }

    /// The identity of the library a move goes to, as [`CredentialStore::peek`] gives the
    /// device's own. By default [`CredentialStore::load_next`]'s.
    fn peek_next(&self) -> impl Future<Output = Result<Option<Peeked>, BoxError>> + Send {
        async { Ok(self.load_next().await?.as_ref().map(Peeked::of)) }
    }

    /// Whether the identity stored keeps its secrets where the store would rather not, as in a
    /// file because the keychain refused them. A create or join that stores such an identity
    /// tells it ([`Told::SecretsInFile`]). False by default.
    fn secrets_in_file(&self) -> impl Future<Output = bool> + Send {
        async { false }
    }
}

/// Why a create, join or leave failed. Each leaves the credentials stored as they were when it
/// failed, which calling again picks up, unless it says otherwise.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MembershipError {
    /// The library syncs already, or holds kernel tables of some layout: leave it first.
    #[error("this library syncs already")]
    AlreadySyncs,
    /// Another operation holds a conflicting sync or attachment lock.
    #[error("another operation is using this library")]
    Busy,
    /// The recovery code is not one: nothing was stored or asked.
    #[error("that is not a recovery code")]
    RecoveryCode(#[source] ClientError),
    /// The credential store failed.
    #[error("the device's credentials could not be stored or read")]
    Store(#[source] BoxError),
    /// The credential store gave back other than what it was given: nothing was asked of the
    /// server.
    #[error("the device's credentials were not stored as given")]
    NotStored,
    /// The server creates a library only with an entitlement, and none was given
    /// ([`Library::prepare_create`]).
    #[error("this server needs a subscription to create a library")]
    EntitlementNeeded,
    /// The server could not confirm the entitlement given: call again with the same one or
    /// another.
    #[error("the subscription could not be confirmed")]
    EntitlementRefused(#[source] ClientError),
    /// The server says the device was removed before its registration was answered. Its
    /// credentials are removed from the store, since registering a removed key again would
    /// restore it: calling again registers a new device.
    #[error("this device was removed from the library before it joined")]
    RemovedBeforeRegistering,
    /// The server refused in a way that calling again with the same credentials cannot change:
    /// the library was deleted, is not there, or under this id is not the one these credentials
    /// were made for, as where its devices do not list this one. The stored attempt is removed, so
    /// calling again starts afresh: a create or remake makes a new library.
    #[error("the server refused this device's registration for good")]
    Refused(#[source] ClientError),
    /// The server refused for now, as for a library whose subscription lapsed, or no answer came:
    /// call again, which registers nothing twice. A local client error such as
    /// [`ClientError::NewerClientTables`] may require an app update first.
    #[error(transparent)]
    Client(ClientError),
    /// The store holds the identity of a library this device was registered in, though sync is
    /// off here, as when a leave's store kept what it was told to remove. Nothing was asked:
    /// leave first, which removes it, so that a create or join does not register this device's
    /// rows in that library again.
    #[error("this device still holds the credentials of a library it synced with")]
    LeftOver,
    /// The store still holds an identity after it was removed: the device's own after a leave, or
    /// the one a move stored, which the next leave, create, join or move removes again. After
    /// [`Library::leave_and_discard`] of a library that syncs nothing more was done, so that it syncs
    /// as before; after [`Library::leave`] sync is off, and leaving again removes the identity.
    #[error("the device's credentials could not be removed")]
    NotRemoved,
    /// A move, the devices or a device's removal was asked of a library that does not sync.
    #[error("sync is off for this library")]
    Off,
    /// A move, the devices or a device's removal was asked, and the store holds no identity of the
    /// library this one syncs with.
    #[error("the device's credentials for this library are not stored")]
    NoIdentity,
    /// A leave, a move or this device's own removal would lose something for good, or put it out of
    /// this device's reach. The device syncs as before, and nothing was changed, here or on the
    /// server, but where a move found it only as the database was to move, the old library's log
    /// having been read on since the look, or the application having dropped a file from its store:
    /// the new library is registered by then, and its credentials stay stored beside the device's
    /// own, so that the move called again goes to it rather than make another. [`Library::leave`] says what
    /// each count holds, and [`Library::remake`] how a move's differ: rows with `changes`,
    /// `files`, and at least `unread` envelopes, as one page of the log is looked at, or `None`
    /// where the server could not say. `notices` are those a leave would forget unseen; a move and a
    /// device's removal keep them, so it is 0 there. Sync, upload and fetch, show the notices and
    /// mark them seen ([`Library::mark_seen`]), then call again; or, once the user was told and
    /// chose it, use the call whose name ends in `_and_discard`.
    #[error(
        "this would lose what only this device or the server holds: {changes} changed rows, \
         {files} files, {} envelopes not read and {notices} notices not seen",
        unread.map_or("an unknown number of".into(), |n| n.to_string())
    )]
    WouldLose {
        changes: u64,
        files: u64,
        unread: Option<u64>,
        notices: u64,
    },
    /// Whether a leave or a move would lose anything could not be told, as where the server could
    /// not be reached. Nothing was changed, here or on the server, but where the store could not
    /// answer as a move was to commit, which leaves the new library registered as
    /// [`MembershipError::WouldLose`] says. Call again, or, once the user
    /// was told and chose it, use the call whose name ends in `_and_discard`.
    #[error("what would be lost could not be checked")]
    NotChecked(#[source] ClientError),
    /// The remote library changed or a queued sync observed a new local replica.
    /// The requested operation did not run.
    #[error("the linked library or local replica changed meanwhile")]
    LibraryChanged,
    /// The library already syncs with the library the move goes to: nothing was done.
    #[error("this library already syncs with that library")]
    AlreadyOn,
    /// The server still serves the library this one syncs with, and lists this device: making it
    /// anew would move this device away from the devices that sync with it. Nothing was stored or
    /// asked; remake with `force` to make it anew all the same.
    #[error("the server still serves the library this device syncs with")]
    StillServed,
    /// The server of the library this one syncs with could not be asked whether it still serves
    /// it: nothing was stored or asked. Call again, or remake with `force`.
    #[error("the server could not be asked whether it still serves this library")]
    NotAsked(#[source] ClientError),
    /// A library this device made anew may exist, with credentials a move stored and sent a
    /// create with ([`Identity::create_sent`]), and the move asked would not go there: nothing was
    /// done. Make the library anew again on the same server, which finishes it, or leave, which
    /// drops it.
    #[error("a library this device made anew is unfinished")]
    RemakeUnfinished,
    /// The database moved to a library whose credentials are not stored registered, as when they
    /// were lost: nothing was changed. Follow the library it moved to with its recovery code, or
    /// make it anew again with [`Library::remake_and_discard`]. From [`Library::finish_move`], also
    /// that the database has not moved: call [`Library::remake`] or [`Library::follow`] again.
    #[error("the move cannot be finished with the credentials stored")]
    MoveUnfinished,
    /// The client could not prepare or commit the move. A newer client layout
    /// requires an app update. If registration already succeeded, the stored
    /// destination can be reused on retry.
    #[error("the library could not be moved")]
    Move(#[source] ClientError),
    /// The application rejected the schema before registration. A stored
    /// attempt or hosted approval remains available to a compatible build.
    #[error("the application's schema check prevented registration")]
    Schema(#[source] BoxError),
    /// The server registered the device, but the first step of change capture failed: sync is
    /// off, with the identity still stored as an attempt; calling again registers the same
    /// credentials, which registers nothing twice, and installs.
    #[error("sync could not begin on this library")]
    Install(#[source] Problem),
    /// The kernel's tables, or, from [`Library::leave`], those of the notices, are of a layout this
    /// build does not know: nothing was changed.
    #[error("this library was synced by a newer version of the application; update to leave it")]
    NewerKernel { found: i64 },
    #[error("the library's sync or attachment lock could not be taken")]
    Lock(#[source] std::io::Error),
    #[error("the library's database could not be opened")]
    Database(#[source] sqlx::Error),
    #[error(transparent)]
    Kernel(KernelError),
    /// The hosted site did not answer, or answered what this version does not read: call again
    /// later.
    #[error("the hosted site could not be reached")]
    SiteUnavailable,
    /// The hosted site asks to wait `retry_after` seconds before calling again.
    #[error("the hosted site is busy")]
    SiteBusy { retry_after: u64 },
    /// The hosted site refused, with `code` its own name for why, or `status N` where it gave
    /// none.
    #[error("the hosted site refused: {code}")]
    SiteRefused { code: String },
    /// The hosted site no longer accepts the device's grant: the link was undone there. The grant
    /// is forgotten; link the library again.
    #[error("the hosted site no longer accepts this device's link")]
    LinkRevoked,
    /// The hosted site no longer knows the link, or the identity it was started for is gone:
    /// start it again.
    #[error("the link to the hosted site was lost")]
    LinkLost,
    /// A link to a hosted site is under way, which this would replace: poll it, or abandon it.
    #[error("a link to a hosted site is under way")]
    LinkUnderWay,
    /// No link to a hosted site is under way, and the device holds no grant for its library.
    #[error("this library is not linked to a hosted site")]
    NotLinked,
    /// The site given is not the one the link is at.
    #[error("the link is to another site")]
    OtherSite,
    /// The device's name for a site is empty, longer than 64 characters, or holds a control or
    /// invisible character.
    #[error("a device's name for the site is 1 to 64 visible characters")]
    Label,
}

/// What a leave or a move does about what it would lose.
pub(crate) enum Losses<'a, T, F> {
    /// Refuses, having asked the server `from` reaches of the library given up, and `files`.
    Refuse {
        from: &'a T,
        files: &'a F,
    },
    Discard,
}

/// What a leave's look for losses, which found none, learnt of the server and the store.
struct Look<'a, F> {
    /// The envelopes not read, or `None` where no server could be asked.
    unread: Option<u64>,
    /// Whether the server holds what this device received, so that dropping it here is no loss.
    holds: bool,
    files: Looked<'a, F>,
}

/// The application's store as a look for losses opens it, to be asked again where the database is
/// given up ([`Looked::gone`]): requests are made between the two, and take any time.
pub(crate) struct Looked<'a, F> {
    files: &'a F,
    found: AtomicBool,
}

impl<'a, F: FileStore> Looked<'a, F> {
    pub(crate) fn new(files: &'a F) -> Looked<'a, F> {
        Looked {
            files,
            found: AtomicBool::new(false),
        }
    }

    /// How many files a row names that the store does not hold, asked in the transaction that
    /// gives the database up, after a look that found nothing to lose.
    ///
    /// Such a look found each file a row named, or opened none of them, as of a library the
    /// server says it deleted, which has no file to give up. So where it found none, none is
    /// looked for.
    pub(crate) async fn gone(
        &self,
        conn: &mut SqliteConnection,
        replica: &Replica,
    ) -> Result<u64, ClientError> {
        if !self.found.load(Ordering::Relaxed) {
            return Ok(0);
        }
        // One content may be named at two sizes, and held at one.
        let mut held: HashMap<ContentHash, bool> = HashMap::new();
        let mut from = None;
        loop {
            let page = replica.files(conn, from.as_ref(), FILES_PAGE).await?;
            for named in &page.files {
                let here = self.files.open(&named.file).await;
                *held.entry(named.file.hash).or_default() |=
                    here.map_err(ClientError::Store)?.is_some();
            }
            from = page.next;
            if from.is_none() {
                return Ok(held.values().filter(|here| !**here).count() as u64);
            }
        }
    }
}

/// References [`Looked::gone`] reads at a time.
const FILES_PAGE: usize = 1_000;

impl<F: FileStore> FileStore for Looked<'_, F> {
    type Reader = F::Reader;
    type Partial = F::Partial;

    async fn open(&self, file: &FileRef) -> Result<Option<F::Reader>, StoreError> {
        let opened = self.files.open(file).await?;
        if opened.is_some() {
            self.found.store(true, Ordering::Relaxed);
        }
        Ok(opened)
    }

    async fn partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<F::Partial, StoreError> {
        self.files.partial(file, token).await
    }

    async fn reopen_partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<Option<F::Partial>, StoreError> {
        self.files.reopen_partial(file, token).await
    }

    async fn accept(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        self.files.accept(file, token).await
    }

    async fn discard(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        self.files.discard(file, token).await
    }
}

/// The transport of a call that asks no server, of which there is none.
enum Nowhere {}

impl Transport for Nowhere {
    async fn send(&self, _: Request) -> Result<Response, TransportError> {
        match *self {}
    }
}

/// Why a look for what would be lost gave no leave to go ahead.
pub(crate) fn losing(error: ClientError) -> MembershipError {
    match error {
        ClientError::WouldLose {
            changes,
            files,
            unread,
        } => MembershipError::WouldLose {
            changes,
            files,
            unread,
            notices: 0,
        },
        error => MembershipError::NotChecked(error),
    }
}

/// [`losing`] for a leave, which would forget `notices` unseen besides.
fn leaving(error: ClientError, notices: u64) -> MembershipError {
    match losing(error) {
        MembershipError::WouldLose {
            changes,
            files,
            unread,
            ..
        } => MembershipError::WouldLose {
            changes,
            files,
            unread,
            notices,
        },
        // Found all the same, as changes and files are.
        MembershipError::NotChecked(_) if notices > 0 => MembershipError::WouldLose {
            changes: 0,
            files: 0,
            unread: None,
            notices,
        },
        error => error,
    }
}

/// The notices a leave would forget unseen ([`notices::untold`]).
async fn unseen_notices(conn: &mut SqliteConnection) -> Result<u64, MembershipError> {
    notices::untold(conn).await.map_err(of_notices)
}

/// Why the notices could not be counted or forgotten.
fn of_notices(error: NoticesError) -> MembershipError {
    match error {
        NoticesError::Newer { found } => MembershipError::NewerKernel { found },
        NoticesError::Database(error) => MembershipError::Database(error),
        NoticesError::RevisionExhausted => {
            unreachable!("neither counting nor forgetting takes a revision")
        }
    }
}

/// What the device asks the server.
#[derive(Clone, Copy)]
pub(crate) enum Ask<'a> {
    Create { entitlement: Option<&'a str> },
    Join,
}

impl<H: Hooks> Library<H> {
    /// The id of the library that [`Library::create`] for `server` makes, chosen now where none
    /// was, for a server whose entitlements are each issued for one library: get the token for
    /// this id, then call `create` with it.
    ///
    /// The credentials of the library to create are stored first, as `create` stores them, and
    /// `create` uses them, so calling again answers the same id: after a restart, however long
    /// the token took, and after a create refused for want of an entitlement or whose answer was
    /// lost. Another id is chosen once those credentials are gone: after a
    /// [`Library::leave`], which also gives up a create prepared, a create or join for another
    /// server or library, or a refusal for good ([`MembershipError::Refused`],
    /// [`MembershipError::RemovedBeforeRegistering`]).
    ///
    /// Asks the server nothing. Fails where `create` would before it asks, and takes the turn and
    /// the sync lock as it does, not while the application gets the token.
    pub async fn prepare_create<S: CredentialStore>(
        &self,
        server: &str,
        store: &S,
    ) -> Result<LibraryId, MembershipError> {
        if self.link_under_way() {
            return Err(MembershipError::LinkUnderWay);
        }
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let identity = self
            .attempt(&mut conn, server, store, Purpose::Create, None, false)
            .await?;
        Ok(identity.credentials.library_id())
    }

    /// Creates a library on the server `transport` reaches, called `server` in the store, with
    /// this one's rows, and stores this device's [`Identity`] in `store`; show the user its
    /// [`Credentials::recovery_code`], the only way back in if every device is lost.
    ///
    /// The credentials are stored before the server is asked, as an attempt: where a create for
    /// `server` was stored and sync is still off, as when its answer was lost, it is repeated with
    /// the same credentials, which registers nothing twice. The identity is stored as registered
    /// once capture is installed; one stored so while sync is off is left over from a library
    /// this device synced with, and refused ([`MembershipError::LeftOver`]). Where it cannot be
    /// stored so, which is logged, it stays an attempt: should the tables then be lost without a
    /// leave, a call that would repeat it (a create for the same server, or a join of the same
    /// library there) registers in its library again, as after a failed install, rather than
    /// refuse it. Where the server creates libraries only with an entitlement, `entitlement` is
    /// the token its operator issued, sent with this request alone and never stored; where the
    /// token is for one library, [`Library::prepare_create`] says which.
    ///
    /// Once the server has registered the device, change capture is installed with the smallest
    /// first step, which records the rows here; later steps adopt them, each a transaction of its
    /// own, through [`Library::settle`] or each sync's rounds. From the first step on the library
    /// syncs; start its schedule anew ([`crate::Scheduler::anew`]). Takes the turn and the sync
    /// lock as [`Library::sync`] does.
    /// [`Hooks::check_schema`] runs before storing the attempt or asking
    /// the server ([`MembershipError::Schema`]) and again under the install
    /// lock ([`MembershipError::Install`] with [`Problem::Hook`]).
    pub async fn create<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        server: &str,
        store: &S,
        entitlement: Option<&str>,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Identity, MembershipError> {
        if self.link_under_way() {
            return Err(MembershipError::LinkUnderWay);
        }
        self.register(
            transport,
            server,
            store,
            Ask::Create { entitlement },
            None,
            &now,
        )
        .await
    }

    /// Joins this library to the one `recovery_code` names, on the server `transport` reaches,
    /// called `server` in the store, and stores this device's [`Identity`] in `store`. The rows
    /// here are kept, and sent by the first sync, which also brings in the library's. As
    /// [`Library::create`]: the credentials are stored before the server is asked, a join for the
    /// same library and server stored while sync is still off is repeated with the same
    /// credentials, and capture is installed in steps once the server has registered the device.
    ///
    /// This is not how a removed device comes back, whose library still syncs
    /// ([`MembershipError::AlreadySyncs`]): it registers its stored [`Identity::credentials`] again
    /// with [`fongo_sync_client::join_library_with`], keeping its identity and what it had not
    /// sent, and then [`crate::Scheduler::resume`]s. Offer that only behind the recovery code or
    /// the operating system's own lock: see `fongo-sync-client` on removal.
    pub async fn join<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        server: &str,
        store: &S,
        recovery_code: &str,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Identity, MembershipError> {
        let fresh =
            Credentials::for_recovery_code(recovery_code).map_err(MembershipError::RecoveryCode)?;
        if self.link_under_way() {
            return Err(MembershipError::LinkUnderWay);
        }
        self.register(transport, server, store, Ask::Join, Some(fresh), &now)
            .await
    }

    /// Stops syncing on this device and keeps every application row, where nothing is lost by it.
    ///
    /// First looks for what would be, asking the library's server, which `transport` reaches, as the
    /// identity in `store`, and `files`, the store [`Library::upload`] takes, or `&()` for an
    /// application that keeps no files. Where there is anything, returns
    /// [`MembershipError::WouldLose`] with the counts, and nothing is changed, here or on the
    /// server: the device syncs as before. Sync, upload and fetch, then call again; or tell the user
    /// what the counts say and, if they choose to give it up,
    /// [`leave_and_discard`](Library::leave_and_discard).
    ///
    /// - `changes`: rows edited, added or deleted here that were not sent, those held back whole
    ///   among them, and rows received that still wait to be written here. The rows here would stay
    ///   as they are, but no other device would learn of them, and joining again does not send them
    ///   as the changes they were. Values kept as this device's own, such as what a migration wrote
    ///   ([`Resume::Baseline`](fongo_sync_client::sqlite::Resume::Baseline)), are not sent and not
    ///   counted. Rows and fields a newer version of the application sent that this one cannot write are kept
    ///   for its update. They are no loss while the server holds the library, but count where it
    ///   deleted it, may delete it since the library is not entitled any more
    ///   ([`fongo_sync_client::library_status`]), or cannot be asked, since this may be the last
    ///   copy: have the user renew the subscription or update the
    ///   application, which then writes them, or choose to give them up with
    ///   [`leave_and_discard`](Library::leave_and_discard). A server that offers no files cannot say
    ///   whether the library is entitled, so there they always count, though all is well with it:
    ///   only an update or `leave_and_discard` lets such a device go.
    /// - `files`: files this device would lose or keep from the others: each that a row names unless
    ///   `files` holds it and the server has it complete, those queued for upload, and those sent
    ///   whose claim the server does not have yet. A file let go of ([`Library::may_drop`]) or never
    ///   fetched counts whatever other devices there are, since nothing says that they are still in
    ///   use: [`Library::fetch`] it first. A deleted row names its files until
    ///   [`Library::purge`] clears them.
    /// - `unread`: envelopes in the library's log this device has not read, one at which its sync is
    ///   stopped included, for want of an update or of a device the server lists. An envelope it
    ///   refused is passed over ([`refused`](fongo_sync_client::SyncReport::refused)). That is at
    ///   least how many there are: one page of the log is looked at.
    /// - `notices`: notices not marked seen of what is told nowhere else, which a leave forgets: a
    ///   conflict, an envelope refused or one of the application's own ([`Library::tell`]). Show them
    ///   ([`Library::unseen_notices_page`]) and mark them seen. One only a newer version of the
    ///   application can read counts too, until that version marks it or it is given up.
    ///
    /// Where that cannot be told, nothing is changed either: [`MembershipError::NotChecked`] where
    /// the server could not be asked, no longer answers this device, as once it was removed, or
    /// serves another log than this device read, where the store cannot serve a file now, or while
    /// capture is suspended; `unread` is `None` in place of that error where changes, files or
    /// notices were found all the same. [`MembershipError::Store`] where the credentials to ask with
    /// cannot be read, and [`MembershipError::NewerKernel`] where a newer version of the application
    /// laid the notices down. Where the server says that it deleted the library,
    /// only what is here can be lost, `changes` and the uploads that wait; one that has no such
    /// library may only be another server.
    /// [`fongo_sync_client::check_leave`] says what is asked.
    ///
    /// The look is of that moment. What is written here after it is found in the transaction that
    /// uninstalls, which holds SQLite's write lock, and the leave refused with those rows in
    /// `changes`, or with what was told since in `notices`. There `files` is asked once more for each
    /// file a row names, after the last request, and the leave refused with those dropped since in
    /// `files`, or with [`MembershipError::NotChecked`] where the store cannot answer. Another
    /// process's transfers and syncs are kept out by their locks. What can still be missed is an
    /// envelope another device appends after the look, which stays on the server for the devices that
    /// remain and the recovery code, and a file the application drops from its store, other than by
    /// [`Library::evict`], once that transaction has found it there: drop none until this returns,
    /// and after it only one of which there is another copy.
    ///
    /// As that transaction holds the write lock, [`FileStore::open`] of `files` must not wait there
    /// for this database, as to write to it, nor for this library, as to tell a notice.
    ///
    /// Then removes change capture and the kernel and client tables, and only then the identity from
    /// `store`, checking that it is gone. If interrupted between the two, or where the store fails or
    /// keeps the identity ([`MembershipError::NotRemoved`]), sync is off with the identity left over
    /// ([`MembershipError::LeftOver`]): call it again. A library that
    /// does not sync has only `notices` to lose: nothing is asked, `unread` is `None`, and with none
    /// unseen stored identities and notices are removed.
    ///
    /// A notice of those `notices` counts that is told once the look for them is over, while `store`
    /// removes the identity, is not forgotten: this returns `Ok` and [`Library::notices`] still
    /// lists it, unseen. Show it then; a later leave is refused for it until it is marked seen.
    ///
    /// Where sync is installed and `store` holds no identity, as when
    /// [`leave_and_discard`](Library::leave_and_discard) was interrupted, or only the database came
    /// back from a backup, no server can be asked. Then `changes` are looked for, and of `files`
    /// what can be told here: those a row names that `files` lacks, those queued for upload and
    /// those sent whose claim the server does not have yet
    /// ([`fongo_sync_client::check_leave_offline`]). Where there are any,
    /// [`MembershipError::WouldLose`] with `unread` `None`, and otherwise this finishes the leave.
    /// What only the server holds is out of this device's reach by then but for the recovery code,
    /// with which it can join again only once it left.
    ///
    /// The files a row names stay with the application's store. Have the user save the recovery
    /// code before the last device leaves ([`Credentials::recovery_code`]): only it reads the
    /// library again.
    pub async fn leave<T: Transport, S: CredentialStore, F: FileStore>(
        &self,
        transport: &T,
        store: &S,
        files: &F,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<(), MembershipError> {
        let losses = Losses::Refuse {
            from: transport,
            files,
        };
        self.leave_with(store, losses, &now).await
    }

    /// [`Library::leave`] without looking at what is lost: what was not sent is lost to the
    /// library for good, edits and deletions alike, queued uploads are dropped, and what this device
    /// has not read or fetched stays on the server, out of its reach. Notices not seen are
    /// forgotten. Only for a user who was told so and chose it, as after [`MembershipError::WouldLose`] or [`MembershipError::NotChecked`],
    /// or to finish a leave that was interrupted. Asks the server nothing, so it works offline.
    ///
    /// First removes the identity from `store`, even if it cannot be decoded, and checks that it
    /// is gone. A storage error returns [`MembershipError::Store`] and an identity
    /// still present returns [`MembershipError::NotRemoved`], both before uninstalling.
    /// If removal itself fails while the kernel is installed, the library tries
    /// to restore the loaded identity only if a fresh read confirms it is gone.
    ///
    /// Next removes change capture and the kernel and client tables, then any
    /// identity saved for a move, then the notices ([`Library::notices`]) and the
    /// last round's findings. If interrupted, call it again to finish. Leaving
    /// a library that does not sync still removes stored identities and notices.
    ///
    /// Checks for a newer kernel layout ([`MembershipError::NewerKernel`]) and,
    /// while installed, a newer client layout ([`MembershipError::Client`] with
    /// [`ClientError::NewerClientTables`]) before removal and again at uninstall.
    /// While the kernel is installed, a read error confirming removal
    /// or a failed uninstall makes the library try to restore the identity it
    /// loaded before leaving. If loading failed, it checks for database contention
    /// before removal and uses [`CredentialStore::remove_unloaded`] so stores
    /// such as [`crate::IdentityFile`] can restore a keychain reference.
    ///
    /// A later create or join makes this device a new one, which adopts the rows here as a join
    /// does: joining the same library again duplicates, on every device, each row that has no
    /// identity of its own. No server is told, and the server goes on listing the device until
    /// one removes it ([`Library::remove_device`]). Forget the device's schedule too
    /// ([`crate::Scheduler::forget`]). Takes the turn and the sync lock as [`Library::sync`]
    /// does.
    pub async fn leave_and_discard<S: CredentialStore>(
        &self,
        store: &S,
    ) -> Result<(), MembershipError> {
        self.leave_with(store, Losses::<Nowhere, ()>::Discard, &|| 0)
            .await
    }

    async fn leave_with<T: Transport, S: CredentialStore, F: FileStore>(
        &self,
        store: &S,
        losses: Losses<'_, T, F>,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<(), MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let _transfers = self.exclude_transfers()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let absent = self.check_leave_layouts(&mut conn).await? == Installed::Absent;
        let loaded = store.load().await;
        let refuses = matches!(losses, Losses::Refuse { .. });
        let unseen = match refuses {
            true => unseen_notices(&mut conn).await?,
            false => 0,
        };
        // Nothing of a library that does not sync is looked for, but its notices are forgotten too.
        if absent && unseen > 0 {
            return Err(MembershipError::WouldLose {
                changes: 0,
                files: 0,
                unread: None,
                notices: unseen,
            });
        }
        if let Losses::Refuse { from, files } = losses
            && !absent
        {
            let replica = self.replica();
            let files = Looked::new(files);
            let look = match loaded.map_err(MembershipError::Store)? {
                Some(Identity { credentials, .. }) => {
                    let holds = fongo_sync_client::check_leave(
                        &mut conn,
                        replica,
                        from,
                        &credentials,
                        &files,
                        now,
                    )
                    .await
                    .map_err(|error| leaving(error, unseen))?;
                    Look {
                        unread: Some(0),
                        holds,
                        files,
                    }
                }
                // Nothing of the library can be asked for, now or later, so what is here is all
                // there is to give up.
                None => {
                    fongo_sync_client::check_leave_offline(&mut conn, replica, &files)
                        .await
                        .map_err(|error| leaving(error, unseen))?;
                    Look {
                        unread: None,
                        holds: false,
                        files,
                    }
                }
            };
            // The credentials go only once this found, in the transaction that uninstalls, that
            // nothing was written since and no file dropped: a refusal then never depends on putting
            // them back. Where this stops between the two, they are left over, which the next leave
            // removes.
            self.uninstall_for_leave(&mut conn, Some(look)).await?;
            self.forget_synced_as();
            store.remove().await.map_err(MembershipError::Store)?;
            if (store.load().await.map_err(MembershipError::Store)?).is_some() {
                return Err(MembershipError::NotRemoved);
            }
            return self.forget_left(&mut conn, store, refuses).await;
        }
        let (identity, restore) = if loaded.is_err() && !absent {
            // A locked keychain leaves no identity to restore. Check for
            // writers and, in rollback journal mode, readers that would
            // block COMMIT. Release the lock before calling the store,
            // which can wait for user input or use SQLite itself.
            let mut tx = conn
                .begin_with("BEGIN EXCLUSIVE")
                .await
                .map_err(KernelError::from)
                .map_err(MembershipError::Kernel)?;
            self.check_leave_layouts(&mut tx).await?;
            tx.rollback()
                .await
                .map_err(KernelError::from)
                .map_err(MembershipError::Kernel)?;
            let restore = store
                .remove_unloaded()
                .await
                .map_err(MembershipError::Store)?;
            (None, Some(restore))
        } else {
            let identity = loaded.ok().flatten();
            if let Err(error) = store.remove().await {
                // Removal can fail after unlinking, for instance while syncing
                // the directory. Only undo a removal we can confirm.
                if !absent
                    && let Some(saved) = &identity
                    && matches!(store.load().await, Ok(None))
                {
                    keep(store, saved).await?;
                }
                return Err(MembershipError::Store(error));
            }
            (identity, None)
        };
        let result = match store.load().await {
            // Never replace an identity the store still holds.
            Ok(Some(_)) => return Err(MembershipError::NotRemoved),
            Err(e) => Err(MembershipError::Store(e)),
            Ok(None) if absent => Ok(()),
            // Include both transaction boundaries in the restoration path.
            Ok(None) => {
                self.uninstall_for_leave(&mut conn, None::<Look<'_, ()>>)
                    .await
            }
        };
        if !absent && result.is_err() {
            if let Some(restore) = restore {
                restore().map_err(MembershipError::Store)?;
            } else if let Some(identity) = &identity {
                keep(store, identity).await?;
            }
        }
        result?;
        self.forget_left(&mut conn, store, refuses).await
    }

    /// Forgets what is kept beside the identity and the kernel's tables, both gone, of a library
    /// left. With `keep_untold`, a notice told since the leave found none unseen stays: the notice
    /// turn is not held while the store works, which may wait for the user or itself tell one.
    async fn forget_left<S: CredentialStore>(
        &self,
        conn: &mut SqliteConnection,
        store: &S,
        keep_untold: bool,
    ) -> Result<(), MembershipError> {
        self.forget_synced_as();
        drop_next(store).await?;
        let _notices = self.notice_turn.lock().await;
        notices::forget(conn, keep_untold)
            .await
            .map_err(of_notices)?;
        let _ = self.refresh_unseen(conn).await;
        Ok(())
    }

    /// Lists the devices of the library this one syncs with, removed ones included, asking as the
    /// device's identity in `store`, whose server `transport` reaches: what a settings page shows,
    /// and the ids [`Library::remove_device`] takes. A device has no name here; an application
    /// that shows names keeps them in its synced data by [`DeviceInfo::id`], and
    /// [`DeviceInfo::member`] says what to make of a device it does not know. It changes nothing.
    ///
    /// Once this device was removed it is refused, as its syncs are
    /// ([`Standing::DeviceRemoved`] of the [`MembershipError::Client`]); see
    /// [`fongo_sync_client::list_devices`]. [`MembershipError::Off`] where the library does not
    /// sync, and [`ClientError::MovedAway`] where a move stopped before its switch, as a sync
    /// fails then, until [`Library::sync_stored`] or [`Library::finish_move`] finishes it. Takes
    /// the turn and the sync lock as [`Library::sync`] does while it reads the credentials, so that
    /// they are of the library the device is on, and gives both back before it asks the server:
    /// [`MembershipError::Busy`] where another process syncs as it starts.
    ///
    /// [`DeviceInfo::id`]: fongo_sync_client::DeviceInfo::id
    /// [`DeviceInfo::member`]: fongo_sync_client::DeviceInfo::member
    pub async fn list_devices<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        store: &S,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<DeviceList, MembershipError> {
        // The turn and the lock keep the store and the database to one library while both are
        // read. The list itself touches neither, so a server slow to answer holds up no sync.
        let identity = {
            let _turn = self.turn.lock().await;
            let _lock = self.membership_lock()?;
            self.syncing_as(store).await?
        };
        fongo_sync_client::list_devices(transport, &identity.credentials, now)
            .await
            .map_err(MembershipError::Client)
    }

    /// The identity stored, of the library this one syncs with. Its caller holds the sync lock.
    /// Where a move committed and stopped before its switch, the store holds the identity of the
    /// library the database left: this fails as a sync with those credentials does, and leaves the
    /// move to be finished by the caller, whose device ids, transport and schedule are of the old
    /// library.
    async fn syncing_as<S: CredentialStore>(&self, store: &S) -> Result<Identity, MembershipError> {
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        if !self.installed(&mut conn).await? {
            return Err(MembershipError::Off);
        }
        let identity = store
            .load()
            .await
            .map_err(MembershipError::Store)?
            .ok_or(MembershipError::NoIdentity)?;
        // Asking for no files only checks, as every transfer does, that the database did not move.
        let library = identity.credentials.library_id();
        fongo_sync_client::recoverable_downloads(&mut conn, library, 0, None, 0)
            .await
            .map_err(MembershipError::Client)?;
        Ok(identity)
    }

    /// Removes `device`, not this one but another, such as a lost phone, from the library this one
    /// syncs with, as the device's identity in `store`, whose server `transport` reaches. The ids are those
    /// [`Library::list_devices`] gives. From then on the server refuses the removed
    /// device: its next sync fails so, which stops its schedule
    /// ([`Stop::DeviceRemoved`](crate::Stop::DeviceRemoved)), and what it had not sent does not
    /// arrive. [`fongo_sync_client::remove_device`] says what else to tell the user, what a removal
    /// does not protect from, and how each [`Removal`] and refusal ([`MembershipError::Client`])
    /// reads. Call again after a lost answer: removing a removed device changes nothing.
    ///
    /// Naming this device fails with [`ClientError::ThisDevice`], having asked nothing: it removes
    /// itself with [`Library::remove_this_device`]. [`MembershipError::Off`] where
    /// the library does not sync, and [`ClientError::MovedAway`] where a move stopped before its switch, as for
    /// [`Library::list_devices`]: a device of the library left is not removed from there. Takes
    /// the turn and the sync lock as [`Library::sync`] does.
    pub async fn remove_device<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        store: &S,
        device: DeviceId,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Removal, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let credentials = self.syncing_as(store).await?.credentials;
        fongo_sync_client::remove_device(transport, &credentials, device, now)
            .await
            .map_err(MembershipError::Client)
    }

    /// Removes this device from the library it syncs with, as [`Library::remove_device`] removes
    /// another. It keeps its rows, its identity and its record of the library, but can neither send
    /// nor fetch from then on, so it is refused as [`Library::leave`] is where that would lose
    /// something ([`MembershipError::WouldLose`]), with `files` as there; where that cannot be told,
    /// the error is the [`MembershipError::Client`] that says why. Nothing was removed then.
    ///
    /// To go for good a device removes itself first and then leaves, since a leave drops the
    /// credentials it asks with. The server no longer answers it by then, so [`Library::leave`]
    /// returns [`MembershipError::WouldLose`] where something was written here since, where this
    /// device keeps rows or fields this version cannot write, as this may be the last copy, or where
    /// there are notices not seen, and otherwise [`MembershipError::NotChecked`] with
    /// [`Standing::DeviceRemoved`]: then [`Library::leave_and_discard`] gives up nothing this call
    /// did not look for, but what others sent since. This call does not count the notices, which it
    /// keeps, nor those rows and fields while the server says that the library is entitled. Where
    /// it is not, or the server offers no files and so cannot say, it is refused for them as a leave
    /// is: update the application, or use [`Library::remove_this_device_and_discard`], which keeps
    /// them here too. The files
    /// it uploaded that nothing it sent names stay on the server, whether it removes itself or only leaves, until the server has a grace period for them
    /// ([`fongo_sync_client::remove_this_device`]). Call again after a lost answer. Takes the turn
    /// and the sync lock as [`Library::sync`] does, and keeps transfers out while it looks.
    pub async fn remove_this_device<T: Transport, S: CredentialStore, F: FileStore>(
        &self,
        transport: &T,
        store: &S,
        files: &F,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Removal, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let _transfers = self.exclude_transfers()?;
        let credentials = self.syncing_as(store).await?.credentials;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        let replica = self.replica();
        fongo_sync_client::remove_this_device(
            &mut conn,
            replica,
            transport,
            &credentials,
            files,
            now,
        )
        .await
        .map_err(|error| match losing(error) {
            MembershipError::NotChecked(error) => MembershipError::Client(error),
            lost => lost,
        })
    }

    /// [`Library::remove_this_device`] without looking at what is lost: what this device has not
    /// sent reaches the others only if it rejoins with its stored credentials. Only for a user who
    /// was told so and chose it.
    pub async fn remove_this_device_and_discard<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        store: &S,
        now: impl Fn() -> u64 + Sync,
    ) -> Result<Removal, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let credentials = self.syncing_as(store).await?.credentials;
        fongo_sync_client::remove_this_device_and_discard(transport, &credentials, now)
            .await
            .map_err(MembershipError::Client)
    }

    async fn check_leave_layouts(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Installed, MembershipError> {
        let installed = self
            .replica()
            .installed_state(conn)
            .await
            .map_err(MembershipError::Kernel)?;
        match installed {
            Installed::Newer(found) => return Err(MembershipError::NewerKernel { found }),
            Installed::Absent => (),
            _ => fongo_sync_client::check_client_layout(conn)
                .await
                .map_err(MembershipError::Client)?,
        }
        Ok(installed)
    }

    /// Uninstalls; after `look`, only where the rows it counted, such as those written since and
    /// before this took the write lock, are none still, every notice was seen, and the store holds
    /// every file it held then.
    async fn uninstall_for_leave<F: FileStore>(
        &self,
        conn: &mut SqliteConnection,
        look: Option<Look<'_, F>>,
    ) -> Result<(), MembershipError> {
        let _notices = self.notice_turn.lock().await;
        // Wait for writers and readers on SQLx's worker. Taking the lock
        // inside the kernel can block the task that would release it.
        let mut tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(KernelError::from)
            .map_err(MembershipError::Kernel)?;
        // The store ran outside the database lock. Recheck both layouts
        // before uninstall drops all fongo_client_ tables.
        if self.check_leave_layouts(&mut tx).await? != Installed::Absent {
            if let Some(Look {
                unread,
                holds,
                files,
            }) = look
            {
                let changes = match holds {
                    true => self.replica().pending_rows(&mut tx).await,
                    false => self.replica().kept_rows(&mut tx).await,
                }
                .map_err(|error| MembershipError::NotChecked(error.into()))?;
                let notices = unseen_notices(&mut tx).await?;
                // Last, as the application may drop one at any time.
                let files = files
                    .gone(&mut tx, self.replica())
                    .await
                    .map_err(|error| leaving(error, notices))?;
                if changes > 0 || files > 0 || notices > 0 {
                    return Err(MembershipError::WouldLose {
                        changes,
                        files,
                        unread,
                        notices,
                    });
                }
            }
            self.replica()
                .uninstall(&mut tx)
                .await
                .map_err(MembershipError::Kernel)?;
        }
        tx.commit()
            .await
            .map_err(KernelError::from)
            .map_err(MembershipError::Kernel)
    }

    /// Release the snapshot before any store or network calls. Installation
    /// checks the schema again in its own write transaction.
    pub(crate) async fn check_registration_schema(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<(), MembershipError> {
        let mut read = conn.begin().await.map_err(MembershipError::Database)?;
        let result = self.hooks().check_schema(&mut read).await;
        read.rollback().await.map_err(MembershipError::Database)?;
        result.map_err(MembershipError::Schema)
    }

    async fn register<T: Transport, S: CredentialStore>(
        &self,
        transport: &T,
        server: &str,
        store: &S,
        ask: Ask<'_>,
        fresh: Option<Credentials>,
        now: &(impl Fn() -> u64 + Sync),
    ) -> Result<Identity, MembershipError> {
        let _turn = self.turn.lock().await;
        let _lock = self.membership_lock()?;
        let mut conn = self.connect().await.map_err(MembershipError::Database)?;
        self.register_held(&mut conn, transport, server, store, ask, fresh, now, false)
            .await
    }

    /// Stores the credentials of a create or join, which are those of the attempt already stored
    /// where it is the same one, before the server is asked anything. Under the turn and the sync
    /// lock the caller holds; `linking` as [`Library::register_held`].
    async fn attempt<S: CredentialStore>(
        &self,
        conn: &mut SqliteConnection,
        server: &str,
        store: &S,
        purpose: Purpose,
        fresh: Option<Credentials>,
        linking: bool,
    ) -> Result<Identity, MembershipError> {
        if self.installed(conn).await? {
            return Err(MembershipError::AlreadySyncs);
        }
        self.check_registration_schema(conn).await?;
        drop_next(store).await?;
        let stored = store.load().await.map_err(MembershipError::Store)?;
        if stored
            .as_ref()
            .is_some_and(|stored| stored.registration != Registration::Pending)
        {
            return Err(MembershipError::LeftOver);
        }
        if !linking
            && stored
                .as_ref()
                .and_then(|stored| stored.link.as_ref())
                .is_some_and(|link| link.grant.is_some())
        {
            return Err(MembershipError::LinkUnderWay);
        }
        let stored = stored.filter(|stored| {
            stored.purpose == purpose
                && stored.server == server
                && fresh
                    .as_ref()
                    .is_none_or(|fresh| stored.credentials.recovery_code() == fresh.recovery_code())
        });
        let identity = match (stored, fresh) {
            (Some(stored), _) => stored,
            (None, Some(fresh)) => Identity::new(fresh, server, purpose),
            (None, None) => Identity::new(
                Credentials::for_new_library().map_err(MembershipError::Client)?,
                server,
                purpose,
            ),
        };
        keep(store, &identity).await?;
        Ok(identity)
    }

    /// [`Library::register`] under the turn and the sync lock the caller holds; `linking` for a
    /// link's own create, which a grant stored does not refuse.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn register_held<T: Transport, S: CredentialStore>(
        &self,
        conn: &mut SqliteConnection,
        transport: &T,
        server: &str,
        store: &S,
        ask: Ask<'_>,
        fresh: Option<Credentials>,
        now: &(impl Fn() -> u64 + Sync),
        linking: bool,
    ) -> Result<Identity, MembershipError> {
        let purpose = match ask {
            Ask::Create { .. } => Purpose::Create,
            Ask::Join => Purpose::Join,
        };
        let mut identity = self
            .attempt(conn, server, store, purpose, fresh, linking)
            .await?;
        let max = fongo_sync_client::max_envelope(transport)
            .await
            .map_err(MembershipError::Client)?;
        let answer = ask_server(transport, &identity.credentials, ask, now).await;
        let registration = match registration_of(answer) {
            Ok(registration) => registration,
            Err(e) if e.standing() == Some(Standing::DeviceRemoved) => {
                store.remove().await.map_err(MembershipError::Store)?;
                return Err(MembershipError::RemovedBeforeRegistering);
            }
            Err(e) if refused_for_good(&e) => {
                store.remove().await.map_err(MembershipError::Store)?;
                return Err(MembershipError::Refused(e));
            }
            Err(e) if e.standing() == Some(Standing::NotEntitled) => {
                return Err(match ask {
                    Ask::Create { entitlement: None } => MembershipError::EntitlementNeeded,
                    _ => MembershipError::EntitlementRefused(e),
                });
            }
            Err(e) => return Err(MembershipError::Client(e)),
        };
        self.step(conn, Step::Install { max })
            .await
            .map_err(MembershipError::Install)?;
        identity.registration = registration;
        if let Err(error) = keep(store, &identity).await {
            tracing::warn!(%error, "the device's registration could not be stored");
        }
        if store.secrets_in_file().await {
            self.tell_quietly(conn, &Told::SecretsInFile).await;
        }
        Ok(identity)
    }

    pub(crate) fn membership_lock(&self) -> Result<Option<SyncLock>, MembershipError> {
        self.sync_lock().map_err(|error| match error {
            SyncError::Lock(e) => MembershipError::Lock(e),
            _ => MembershipError::Busy,
        })
    }
}

/// Whether a refusal stands however often the same credentials repeat it: the library was
/// deleted, whose id is never created again, is not there, or under this id is not the one they
/// were made for. A lapsed library is not one, since a renewal restores it, nor an id the client
/// could not confirm as this device's earlier create
/// ([`fongo_sync_client::protocol::api::ErrorCode::LibraryExists`]): either may be the library
/// this device's lost create made.
pub(crate) fn refused_for_good(error: &ClientError) -> bool {
    matches!(
        error.standing(),
        Some(Standing::LibraryDeleted | Standing::NoSuchLibrary | Standing::NotAMember)
    )
}

/// Asks the server to register `credentials` as `ask` says.
pub(crate) async fn ask_server<T: Transport>(
    transport: &T,
    credentials: &Credentials,
    ask: Ask<'_>,
    now: &(impl Fn() -> u64 + Sync),
) -> Result<Registered, ClientError> {
    match ask {
        Ask::Create { entitlement: None } => {
            fongo_sync_client::create_library_with(transport, credentials, now).await
        }
        Ask::Create {
            entitlement: Some(token),
        } => {
            fongo_sync_client::create_library_with_entitlement(transport, credentials, token, now)
                .await
        }
        Ask::Join => fongo_sync_client::join_library_with(transport, credentials, now).await,
    }
}

/// What a registration's answer says of the device, where it registered it.
pub(crate) fn registration_of(
    answer: Result<Registered, ClientError>,
) -> Result<Registration, ClientError> {
    match answer {
        Ok(Registered {
            wrap: WrapListing::Kept,
            proof_kept: true,
            ..
        }) => Ok(Registration::Member),
        Ok(_) | Err(ClientError::RegisteredOtherwise { .. }) => Ok(Registration::Otherwise),
        Err(e) => Err(e),
    }
}

/// Stores `identity` and reads it back.
pub(crate) async fn keep<S: CredentialStore>(
    store: &S,
    identity: &Identity,
) -> Result<(), MembershipError> {
    store
        .store(identity)
        .await
        .map_err(MembershipError::Store)?;
    match store.load().await.map_err(MembershipError::Store)? {
        Some(stored) if stored.same(identity) => Ok(()),
        _ => Err(MembershipError::NotStored),
    }
}

/// Stores `identity` as the one a move goes to, and reads it back.
pub(crate) async fn keep_next<S: CredentialStore>(
    store: &S,
    identity: &Identity,
) -> Result<(), MembershipError> {
    store
        .store_next(identity)
        .await
        .map_err(MembershipError::Store)?;
    match store.load_next().await.map_err(MembershipError::Store)? {
        Some(stored) if stored.same(identity) => Ok(()),
        _ => Err(MembershipError::NotStored),
    }
}

/// Removes the identity a move stored, and reads to be sure it is gone.
pub(crate) async fn drop_next<S: CredentialStore>(store: &S) -> Result<(), MembershipError> {
    store.remove_next().await.map_err(MembershipError::Store)?;
    match store.load_next().await.map_err(MembershipError::Store)? {
        None => Ok(()),
        Some(_) => Err(MembershipError::NotRemoved),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Config, IdentityFile, KeychainError, MemoryKeychain};
    use fongo_sync_client::sqlite::Registry;
    use fongo_sync_testkit::TestServer;
    use sqlx::sqlite::SqliteConnectOptions;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn a_writer_after_the_leave_check_does_not_orphan_a_locked_keychain_item() {
        let dir = std::env::temp_dir().join(format!("fongo-late-writer-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let options = SqliteConnectOptions::new()
            .filename(dir.join("library.db"))
            .create_if_missing(true)
            .busy_timeout(Duration::ZERO);
        let mut config = Config::new(options, Registry::new(vec![]).unwrap());
        config.state_dir = Some(dir.clone());
        let library = Library::open(config, (), &()).await.unwrap().library;
        let server = TestServer::new();
        let keychain = Arc::new(MemoryKeychain::new());
        let store = IdentityFile::new(&dir).with_keychain(keychain.clone());
        let created = library
            .create(&server, "https://sync.example.org", &store, None, || {
                server.time()
            })
            .await
            .unwrap();
        let mut conn = library.connect().await.unwrap();
        keychain.fail(Some(KeychainError::Unavailable));
        // Pause between removal and uninstall, after the initial lock check.
        let guard = library.notice_turn.lock().await;
        let mut leave = Box::pin(library.leave_and_discard(&store));
        tokio::select! {
            result = &mut leave => panic!("unexpected early leave result {result:?}"),
            waited = tokio::time::timeout(Duration::from_secs(5), async {
                while store.path().exists() { tokio::task::yield_now().await; }
            }) => waited.unwrap(),
        }
        let writer = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
        drop(guard);
        let result = leave.await;
        writer.rollback().await.unwrap();
        keychain.fail(None);
        assert!(
            matches!(result, Err(MembershipError::Kernel(_))),
            "{result:?}"
        );
        assert!(store.path().exists(), "lost keychain reference");
        assert!(!store.keychain_items_left().unwrap());
        let saved = store.load().await.unwrap().unwrap();
        assert_eq!(
            saved.credentials.device_id(),
            created.credentials.device_id()
        );
        library
            .sync(&server, &saved.credentials, || server.time(), &mut ())
            .await
            .unwrap();
        conn.close().await.unwrap();
        drop(library);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
