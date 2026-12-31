//! Where the application keeps files' bytes: the store [`crate::upload`] reads from and
//! [`crate::download`] writes to.

use std::convert::Infallible;
use std::fmt;
use std::future::Future;

use fongo_sync_protocol::FileRef;

/// The application's storage of files, by reference.
///
/// The client keeps no record of which files are held: every run asks [`FileStore::open`]. It
/// checks every byte it reads against the reference before sending anything that completes an
/// upload, and every byte of a download against the reference before [`FileStore::accept`], so a
/// store's answers about content are never trusted.
///
/// A download is assembled in a partial file named by the content and a [`PartialToken`] the
/// client makes. No two runs of the client ever write through one token, whatever the timing of
/// their connections or processes: a run that takes up a download another run may still be
/// working on starts a partial file of its own under a new token. What the store must guarantee:
///
/// - A partial file is written only through the handles [`FileStore::partial`] gave for its
///   token, and two tokens name two files. A write is complete when its call returns, so that a
///   read through another handle sees it, and durable once [`PartialFile::sync`] returns. An
///   async file handle that buffers writes does not give this by default: flush before returning.
/// - [`FileStore::accept`] takes exactly the partial file its token names, as it was last
///   written, and nothing else; a partial file is never shown as the file.
///
/// What it need not do: keep anything of a partial file that was not synced, refuse writes
/// through two handles at once, or know anything of the client's runs, leases or queues. A crash
/// can leave a partial file that no queue row names; the application may delete partial files
/// while no transfer runs. The
/// client re-reads and checks the whole partial file before it is accepted, and calls `accept`
/// for a token only once its queue row says that token's file was checked whole and nothing will
/// write it again.
///
/// Implement it with `async fn`; the futures must be `Send`.
pub trait FileStore: Send + Sync {
    type Reader: FileReader + Send;
    type Partial: PartialFile + Send;

    /// The bytes of `file`, if this device holds them.
    fn open(
        &self,
        file: &FileRef,
    ) -> impl Future<Output = Result<Option<Self::Reader>, StoreError>> + Send;

    /// The partial file `token` names for `file`: created empty, or the one written through this
    /// token before, reopened. It must survive restarts at a place derived from `file` and
    /// `token`, and must never be shown as the file.
    fn partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> impl Future<Output = Result<Self::Partial, StoreError>> + Send;

    /// Opens a partial file only to read it during recovery. Return `None` if
    /// it has gone away, including when another run already accepted it.
    /// Filesystem stores should open without creating and map only a missing
    /// file to `None`. The client never writes through this handle.
    ///
    /// The default calls [`Self::partial`] for compatibility. If that creates
    /// an empty file for an already accepted token, a concurrent repeat of
    /// [`Self::accept`] must still leave the stored file intact.
    fn reopen_partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> impl Future<Output = Result<Option<Self::Partial>, StoreError>> + Send {
        async move { self.partial(file, token).await.map(Some) }
    }

    /// Makes the partial file `token` names the stored `file`. Atomic and durable on return, such
    /// as a rename after a sync: afterwards [`FileStore::open`] gives these bytes. The run that
    /// calls this holds no handle to the partial file, and nothing writes it any more; another
    /// run may still hold one open to read it through.
    ///
    /// Called again for a token whose file was already taken, also at the same time, it succeeds
    /// while `file` is held; where the partial file is gone and `file` is not held, it fails.
    fn accept(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Drops the partial file `token` names for `file`, if any. It never touches a stored file.
    /// Where it fails, or answers [`StoreError::not_now`], for a partial file no queue row names
    /// any more, what became of the file stands and the partial file is left behind, as a crash
    /// can leave one.
    fn discard(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// A file's bytes, read in order.
pub trait FileReader {
    /// Reads into `buf` from where the last read stopped, returning how many bytes it read; 0 at
    /// the end. Short reads are allowed. A count above `buf.len()` is a store error.
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = Result<usize, StoreError>> + Send;
}

/// A download being assembled.
pub trait PartialFile {
    /// How many bytes the partial file holds.
    fn length(&mut self) -> impl Future<Output = Result<u64, StoreError>> + Send;

    /// Reads into `buf` from `at`, returning how many bytes it read; 0 at the end.
    /// Short reads are allowed. A count above `buf.len()` is a store error.
    fn read_at(
        &mut self,
        at: u64,
        buf: &mut [u8],
    ) -> impl Future<Output = Result<usize, StoreError>> + Send;

    fn write_at(
        &mut self,
        at: u64,
        bytes: &[u8],
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    fn truncate(&mut self, len: u64) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Makes what was written durable before it returns. The client records progress only after
    /// it.
    fn sync(&mut self) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// The store of an application that keeps no files: it holds none, and takes none.
impl FileStore for () {
    type Reader = Infallible;
    type Partial = Infallible;

    async fn open(&self, _: &FileRef) -> Result<Option<Infallible>, StoreError> {
        Ok(None)
    }

    async fn partial(&self, _: &FileRef, _: &PartialToken) -> Result<Infallible, StoreError> {
        Err(StoreError::new(NO_FILES))
    }

    async fn accept(&self, _: &FileRef, _: &PartialToken) -> Result<(), StoreError> {
        Err(StoreError::new(NO_FILES))
    }

    async fn discard(&self, _: &FileRef, _: &PartialToken) -> Result<(), StoreError> {
        Ok(())
    }
}

const NO_FILES: &str = "this application keeps no files";

impl FileReader for Infallible {
    async fn read(&mut self, _: &mut [u8]) -> Result<usize, StoreError> {
        match *self {}
    }
}

impl PartialFile for Infallible {
    async fn length(&mut self) -> Result<u64, StoreError> {
        match *self {}
    }

    async fn read_at(&mut self, _: u64, _: &mut [u8]) -> Result<usize, StoreError> {
        match *self {}
    }

    async fn write_at(&mut self, _: u64, _: &[u8]) -> Result<(), StoreError> {
        match *self {}
    }

    async fn truncate(&mut self, _: u64) -> Result<(), StoreError> {
        match *self {}
    }

    async fn sync(&mut self) -> Result<(), StoreError> {
        match *self {}
    }
}

/// The name of one partial file of a content, random, made by the client. Its hex form suits a
/// file name.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartialToken(pub(crate) [u8; 16]);

impl PartialToken {
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl fmt::Debug for PartialToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartialToken({})", self.to_hex())
    }
}

/// A failure of the application's store, carried as [`crate::Error::Store`]; or, made with
/// [`StoreError::not_now`], the store's answer that it cannot serve a file now, or with
/// [`StoreError::full`], that it has no room.
pub struct StoreError {
    error: Box<dyn std::error::Error + Send + Sync>,
    kind: Kind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Failed,
    NotNow,
    Full,
}

impl StoreError {
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StoreError {
        StoreError {
            error: error.into(),
            kind: Kind::Failed,
        }
    }

    /// The store cannot serve this file now, as when the folder that holds it is away, from any
    /// of its operations or those of a reader or partial file it gave. A transfer run leaves the
    /// file's queue row due as it was, with no try counted and no refusal, lets go of its hold
    /// on it, keeping a download's progress and partial file, and goes on with the next file,
    /// which it takes in its place: such a file does not count against the run's `max_files`.
    /// A later run asks again. The one exception is [`FileStore::discard`] of a partial file no
    /// queue row names any more: what became of the file is decided by then, and stands.
    ///
    /// Such a file still costs every run that passes it two short write transactions, taking
    /// and letting go of its hold.
    pub fn not_now(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StoreError {
        StoreError {
            error: error.into(),
            kind: Kind::NotNow,
        }
    }

    /// Whether this is [`StoreError::not_now`]'s answer.
    pub fn is_not_now(&self) -> bool {
        self.kind == Kind::NotNow
    }

    /// The store has no room to write to, as on a full disk or past a quota. The next file would
    /// be fetched only to be refused as this one was, so a transfer run ends with this error, and
    /// leaves the file due with no try counted and no refusal, keeping its progress and partial
    /// file. A later run goes on from there.
    pub fn full(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StoreError {
        StoreError {
            error: error.into(),
            kind: Kind::Full,
        }
    }

    /// Whether this is [`StoreError::full`]'s answer, for an application to tell its user of.
    pub fn is_full(&self) -> bool {
        self.kind == Kind::Full
    }

    pub fn into_inner(self) -> Box<dyn std::error::Error + Send + Sync> {
        self.error
    }
}

impl fmt::Debug for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreError")
            .field("error", &self.error)
            .field("kind", &self.kind)
            .finish()
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.error)
    }
}
