//! Where the application keeps files' bytes: the store [`crate::upload`] reads from.

use std::fmt;
use std::future::Future;

use fongo_sync_protocol::FileRef;

/// The application's storage of files, by reference.
///
/// The client keeps no record of which files are held: every run asks [`FileStore::open`]. It
/// checks every byte it reads against the reference before sending anything that completes an
/// upload, so a store's answers about content are never trusted.
///
/// Implement it with `async fn`; the futures must be `Send`.
pub trait FileStore: Send + Sync {
    type Reader: FileReader + Send;

    /// The bytes of `file`, if this device holds them.
    fn open(
        &self,
        file: &FileRef,
    ) -> impl Future<Output = Result<Option<Self::Reader>, StoreError>> + Send;
}

/// A file's bytes, read in order.
pub trait FileReader {
    /// Reads into `buf` from where the last read stopped, returning how many bytes it read; 0 at
    /// the end.
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = Result<usize, StoreError>> + Send;
}

/// A failure of the application's store, carried as [`crate::Error::Store`].
pub struct StoreError(Box<dyn std::error::Error + Send + Sync>);

impl StoreError {
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StoreError {
        StoreError(error.into())
    }

    pub fn into_inner(self) -> Box<dyn std::error::Error + Send + Sync> {
        self.0
    }
}

impl fmt::Debug for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("StoreError").field(&self.0).finish()
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.0)
    }
}
