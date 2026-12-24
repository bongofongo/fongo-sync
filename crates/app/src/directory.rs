//! A local Unix attachment store.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fongo_sync_client::protocol::{FileHasher, FileRef};
use fongo_sync_client::{FileReader, FileStore, PartialFile, PartialToken, StoreError};
use rustix::fs::{AtFlags, Mode, OFlags, linkat, openat, renameat, unlinkat};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const IMPORT: &str = ".import-";
const MARKER: &str = ".fongo-directory-id";

/// A persistent label for one local attachment store. Save it outside the
/// store in device-local settings. A copy of the directory carries the same label.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DirectoryId(pub [u8; 16]);

/// A [`FileStore`] for a private local Unix directory. Each published file
/// has a stable name derived from its full reference. Partial files have
/// separate names including the download token. [`FileStore::open`] treats
/// a published file of the wrong length as missing so it can be fetched
/// again. Use [`Self::with_verification`] to check the content hash as well.
///
/// Use an existing directory reserved for one library, accessible only to
/// trusted code. Its location must stay fixed and its filesystem must support
/// atomic rename, file and directory locks, and syncing directories. Files are plaintext. Requires Tokio.
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// use fongo_sync_app::DirectoryStore;
/// use fongo_sync_client::{FileReader, FileStore};
///
/// let dir = tempfile::tempdir()?;
/// let store = DirectoryStore::new(dir.path()).await?;
/// let id = store.ensure_id().await?;
/// // Keep id in local settings for the next launch.
/// let store = DirectoryStore::reopen(dir.path(), id).await?;
/// let file = store.import(std::io::Cursor::new(b"cover")).await?;
/// let mut reader = store.open(&file).await?.unwrap();
/// let mut first = [0];
/// assert_eq!(reader.read(&mut first).await?, 1);
/// assert_eq!(first, [b'c']);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # }).unwrap();
/// ```
#[derive(Clone)]
pub struct DirectoryStore {
    root: Arc<Root>,
    verify: bool,
}

struct Root {
    path: PathBuf,
    dir: File,
    dev: u64,
    ino: u64,
}

impl Root {
    fn check(&self) -> Result<(), StoreError> {
        let current = fs::metadata(&self.path).map_err(StoreError::not_now)?;
        if (current.dev(), current.ino()) != (self.dev, self.ino) {
            return Err(StoreError::not_now("attachment directory was replaced"));
        }
        Ok(())
    }
}

/// A sequential reader returned by [`DirectoryStore::open`].
pub struct DirectoryReader(tokio::fs::File);

/// A partial download in a [`DirectoryStore`].
pub struct DirectoryPartial {
    file: tokio::fs::File,
    store: DirectoryStore,
}

fn name(file: &FileRef) -> String {
    file.encode().iter().map(|b| format!("{b:02x}")).collect()
}

fn open_file(dir: &File, name: &str, flags: OFlags) -> io::Result<File> {
    open_with_metadata(dir, name, flags).map(|(file, _)| file)
}

fn open_with_metadata(dir: &File, name: &str, flags: OFlags) -> io::Result<(File, fs::Metadata)> {
    let fd = openat(
        dir,
        name,
        flags | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::RUSR | Mode::WUSR,
    )?;
    // A FIFO can stall open itself, before we can check the handle.
    // Never let a directory be renamed into place as a finished download.
    let file = File::from(fd);
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "expected a regular file in the attachment store",
        ));
    }
    Ok((file, metadata))
}

// A repeated accept or discard may have opened the old partial before
// its publication. Lock that inode, then check the name still identifies
// it. Never rename or unlink a replacement created by a later reopen.
fn locked_partial(dir: &File, path: &str) -> io::Result<Option<File>> {
    let open = || open_with_metadata(dir, path, OFlags::RDONLY);
    let (file, held) = match open() {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    file.lock()?;
    let (_, current) = match open() {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    Ok(((held.dev(), held.ino()) == (current.dev(), current.ino())).then_some(file))
}

fn discard_partial(dir: &File, path: &str) -> io::Result<bool> {
    let Some(_guard) = locked_partial(dir, path)? else {
        return Ok(false);
    };
    unlinkat(dir, path, AtFlags::empty())?;
    Ok(true)
}

// Open independently. Duplicating the store handle would share its lock
// across clones and keep the lock alive after the writer finished.
fn lock_handle(dir: &File) -> io::Result<File> {
    Ok(openat(
        dir,
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into())
}

fn stage(dir: &File) -> io::Result<(String, File, File)> {
    // Hold from before creation until publication or cleanup, even when
    // the calling future is cancelled while its blocking reader is running.
    let guard = lock_handle(dir)?;
    guard.lock_shared()?;
    loop {
        let path = crate::temporary::next_name(IMPORT);
        match open_file(dir, &path, OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY) {
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            result => return Ok((path, result?, guard)),
        }
    }
}

fn read_id(dir: &File) -> io::Result<Option<DirectoryId>> {
    let (mut marker, metadata) = match open_with_metadata(dir, MARKER, OFlags::RDONLY) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    if metadata.len() != 16 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid attachment directory ID",
        ));
    }
    let mut id = [0; 16];
    marker.read_exact(&mut id)?;
    Ok(Some(DirectoryId(id)))
}

#[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
fn remove_matching(
    dir: &File,
    matches: impl Fn(&str) -> bool,
    remove: impl Fn(&File, &str) -> io::Result<bool>,
) -> io::Result<usize> {
    use rustix::fs::{Dir, FileType, statat};
    let mut removed = 0;
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().to_str() else {
            continue;
        };
        if !matches(name) {
            continue;
        }
        let metadata = match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(rustix::io::Errno::NOENT) => continue,
            result => result?,
        };
        if FileType::from_raw_mode(metadata.st_mode) == FileType::RegularFile && remove(dir, name)?
        {
            removed += 1;
        }
    }
    dir.sync_all()?;
    Ok(removed)
}

#[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
fn partial_name(name: &str) -> bool {
    let Some((reference, token)) = name.strip_suffix(".part").and_then(|s| s.split_once('.'))
    else {
        return false;
    };
    let hex = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    if token.len() != 32 || !hex(token) || !reference.len().is_multiple_of(2) || !hex(reference) {
        return false;
    }
    let bytes: Vec<_> = (0..reference.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&reference[i..i + 2], 16).expect("checked hex"))
        .collect();
    FileRef::decode(&bytes).is_ok()
}

fn copy_and_hash(source: &mut impl Read, out: &mut impl Write) -> io::Result<FileRef> {
    let mut hash = FileHasher::new();
    let mut buf = vec![0; 64 * 1024];
    loop {
        let n = match source.read(&mut buf) {
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            break;
        }
        out.write_all(&buf[..n])?;
        hash.update(&buf[..n]);
    }
    Ok(hash.finish())
}

fn matches_reference(
    mut file: &File,
    meta: &fs::Metadata,
    expected: FileRef,
    verify: bool,
) -> io::Result<bool> {
    if meta.len() != expected.size {
        return Ok(false);
    }
    if verify {
        if copy_and_hash(&mut file, &mut io::sink())? != expected {
            return Ok(false);
        }
        // Return the same descriptor we checked, even across a concurrent rename.
        file.rewind()?;
    }
    Ok(true)
}

impl DirectoryStore {
    /// Checks published files against their content hash on every [`FileStore::open`].
    /// A mismatch returns `Ok(None)` and leaves the old file in place for a
    /// subsequent fetch to replace. Read errors remain storage errors.
    ///
    /// [`FileStore::accept`] also checks the candidate before publication
    /// and any existing copy it relies on when repeating a publication.
    /// This reads the whole file before returning a reader. Enable it on a
    /// clone for a restore pass. Clones inherit this setting, but opening
    /// the directory again starts with length checks only.
    #[must_use]
    pub fn with_verification(mut self) -> Self {
        self.verify = true;
        self
    }

    /// Opens an existing store. A missing directory is never created implicitly.
    /// The store and its clones keep the directory open. While its path is
    /// missing or points elsewhere, lookups return [`StoreError::not_now`].
    pub async fn new(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_root(root.as_ref())
            .await
            .map_err(StoreError::new)
    }

    async fn open_root(root: &Path) -> io::Result<Self> {
        let path = tokio::fs::canonicalize(root).await?;
        let dir = tokio::fs::OpenOptions::new()
            .read(true)
            .custom_flags((OFlags::DIRECTORY | OFlags::NONBLOCK).bits() as i32)
            .open(&path)
            .await?;
        let meta = dir.metadata().await?;
        Ok(Self {
            verify: false,
            root: Arc::new(Root {
                path,
                dir: dir.into_std().await,
                dev: meta.dev(),
                ino: meta.ino(),
            }),
        })
    }

    // All names are relative to the open directory, even if the path is
    // replaced mid-operation. The checks keep an unavailable store from
    // looking empty or reporting a successful publication at the new path.
    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&File) -> io::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            root.check()?;
            let result = work(&root.dir);
            root.check()?;
            result.map_err(store_error)
        })
        .await
        .map_err(StoreError::new)?
    }

    /// Returns the existing directory ID or installs one on first use.
    /// Call only when setting up a known directory. Save the result outside
    /// this directory and use [`Self::reopen`] on later launches.
    ///
    /// Concurrent initializers agree on one ID. Initialization needs hard
    /// links within the store. A malformed marker is never overwritten.
    pub async fn ensure_id(&self) -> Result<DirectoryId, StoreError> {
        self.run(|dir| {
            if let Some(id) = read_id(dir)? {
                // Another initializer may have linked the marker just now.
                dir.sync_all()?;
                return Ok(id);
            }
            let mut bytes = [0; 16];
            getrandom::fill(&mut bytes).map_err(|e| io::Error::other(e.to_string()))?;
            let (path, mut out, _guard) = stage(dir)?;
            let installed = (|| -> io::Result<()> {
                out.write_all(&bytes)?;
                out.sync_all()?;
                // Publish a complete marker without replacing a concurrent winner.
                match linkat(dir, path.as_str(), dir, MARKER, AtFlags::empty()) {
                    Err(rustix::io::Errno::EXIST) => Ok(()),
                    result => result.map_err(io::Error::from),
                }
            })();
            let cleanup = unlinkat(dir, path, AtFlags::empty());
            installed?;
            cleanup?;
            dir.sync_all()?;
            read_id(dir)?.ok_or_else(|| {
                io::Error::new(ErrorKind::NotFound, "attachment directory ID disappeared")
            })
        })
        .await
    }

    /// Opens only a store bearing the saved ID, without creating any files.
    /// A missing directory, missing label or different label returns
    /// [`StoreError::not_now`]. A damaged label is an error.
    pub async fn reopen(root: impl AsRef<Path>, expected: DirectoryId) -> Result<Self, StoreError> {
        let store = Self::open_root(root.as_ref())
            .await
            .map_err(|error| match error.kind() {
                ErrorKind::NotFound | ErrorKind::NotADirectory => StoreError::not_now(error),
                _ => StoreError::new(error),
            })?;
        if store.run(read_id).await? != Some(expected) {
            return Err(StoreError::not_now(
                "attachment directory ID missing or different",
            ));
        }
        Ok(store)
    }

    /// Removes temporary files left by interrupted imports and ID setup.
    /// Returns the count, or `None` without waiting if a writer or another
    /// cleanup holds the directory lock. A failed pass may be retried.
    ///
    /// Use only when every process writing this store supports the directory
    /// lock. Published attachments and partial downloads are left alone.
    #[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
    pub async fn cleanup_imports(&self) -> Result<Option<usize>, StoreError> {
        use std::fs::TryLockError;

        self.run(|dir| {
            let guard = lock_handle(dir)?;
            match guard.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => return Ok(None),
                Err(TryLockError::Error(e)) => return Err(e),
            }
            remove_matching(
                dir,
                |name| crate::temporary::matches(name.as_ref(), IMPORT),
                |dir, name| {
                    unlinkat(dir, name, AtFlags::empty())?;
                    Ok(true)
                },
            )
            .map(Some)
        })
        .await
    }

    #[cfg(not(any(target_os = "espidf", target_os = "horizon", target_os = "redox")))]
    pub(crate) async fn cleanup_partials(
        &self,
        queued: Vec<(FileRef, PartialToken)>,
        guard: (tokio::sync::OwnedRwLockWriteGuard<()>, Option<File>),
    ) -> Result<usize, StoreError> {
        self.run(move |dir| {
            // The blocking scan can outlive a cancelled caller. No new
            // transfer may create a partial using this stale snapshot.
            let _guard = guard;
            let keep: std::collections::HashSet<_> = queued
                .iter()
                .map(|(file, token)| part(file, token))
                .collect();
            remove_matching(
                dir,
                |name| partial_name(name) && !keep.contains(name),
                discard_partial,
            )
        })
        .await
    }

    /// Streams a local file or other blocking reader into the store. Commit
    /// the returned reference to the database after this succeeds. Cancellation
    /// can leave a complete, unreferenced file as the blocking task finishes.
    pub async fn import(&self, source: impl Read + Send + 'static) -> Result<FileRef, StoreError> {
        self.import_guarded(source, ()).await.map(|(file, ())| file)
    }

    // A blocking reader can outlive its caller. Carry transfer access
    // through publication and return it with the file for the SQL save.
    pub(crate) async fn import_guarded<G: Send + 'static>(
        &self,
        mut source: impl Read + Send + 'static,
        guard: G,
    ) -> Result<(FileRef, G), StoreError> {
        self.run(move |dir| {
            let (path, mut out, _guard) = stage(dir)?;
            let result: io::Result<FileRef> = (|| {
                let file = copy_and_hash(&mut source, &mut out)?;
                out.sync_all()?;
                renameat(dir, path.as_str(), dir, name(&file))?;
                Ok(file)
            })();
            if result.is_err() {
                let _ = unlinkat(dir, path.as_str(), AtFlags::empty());
            }
            let file = result?;
            dir.sync_all()?;
            Ok((file, guard))
        })
        .await
    }

    // Keep the original inode alive through the server check. A new import
    // can publish the same content under this name in the meantime.
    pub(crate) async fn pin(&self, file: FileRef) -> Result<Option<File>, StoreError> {
        self.existing(name(&file), Some(file)).await
    }

    // A restored partial can have any length. A completed copy must
    // match the reference before the client can clear its download row.
    async fn existing(
        &self,
        path: String,
        expected: Option<FileRef>,
    ) -> Result<Option<File>, StoreError> {
        let verify = self.verify;
        self.run(move |dir| {
            let (file, meta) = match open_with_metadata(dir, &path, OFlags::RDONLY) {
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                result => result?,
            };
            if let Some(expected) = expected
                && !matches_reference(&file, &meta, expected, verify)?
            {
                return Ok(None);
            }
            Ok(Some(file))
        })
        .await
    }

    // Called on a blocking thread with transfers excluded and the database
    // write lock held. Never wait for an importer that may need the database.
    pub(crate) fn remove_pinned(&self, file: FileRef, original: File) -> Result<bool, StoreError> {
        self.root.check()?;
        let dir = &self.root.dir;
        let guard = lock_handle(dir).map_err(StoreError::new)?;
        match guard.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(std::fs::TryLockError::Error(e)) => return Err(StoreError::new(e)),
        }
        let path = name(&file);
        let current = match open_with_metadata(dir, &path, OFlags::RDONLY) {
            Ok((_, meta)) if meta.len() != file.size => return Ok(false),
            Ok((_, meta)) => meta,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(StoreError::new(e)),
        };
        let before = original.metadata().map_err(StoreError::new)?;
        if (current.dev(), current.ino()) != (before.dev(), before.ino()) {
            return Ok(false);
        }
        unlinkat(dir, path, AtFlags::empty()).map_err(StoreError::new)?;
        dir.sync_all().map_err(StoreError::new)?;
        self.root.check()?;
        Ok(true)
    }
}

// The next file would find no room either, whichever operation met it.
fn store_error(error: io::Error) -> StoreError {
    match error.kind() {
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded => StoreError::full(error),
        _ => StoreError::new(error),
    }
}

fn part(file: &FileRef, token: &PartialToken) -> String {
    format!("{}.{}.part", name(file), token.to_hex())
}

impl FileStore for DirectoryStore {
    type Reader = DirectoryReader;
    type Partial = DirectoryPartial;

    async fn open(&self, file: &FileRef) -> Result<Option<DirectoryReader>, StoreError> {
        Ok(self
            .pin(*file)
            .await?
            .map(|f| DirectoryReader(tokio::fs::File::from_std(f))))
    }

    async fn partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<DirectoryPartial, StoreError> {
        let path = part(file, token);
        let file = self
            .run(move |dir| open_file(dir, &path, OFlags::RDWR | OFlags::CREATE))
            .await?;
        Ok(DirectoryPartial {
            file: tokio::fs::File::from_std(file),
            store: self.clone(),
        })
    }

    async fn reopen_partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<Option<DirectoryPartial>, StoreError> {
        Ok(self
            .existing(part(file, token), None)
            .await?
            .map(|file| DirectoryPartial {
                file: tokio::fs::File::from_std(file),
                store: self.clone(),
            }))
    }

    async fn accept(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        let part = part(file, token);
        let target = name(file);
        let expected = *file;
        let verify = self.verify;
        self.run(move |dir| {
            // A cancelled download may release its transfer guard before
            // this blocking publication finishes. Serialize with eviction.
            let guard = lock_handle(dir)?;
            guard.lock_shared()?;
            if let Some(source) = locked_partial(dir, &part)?
                && matches_reference(&source, &source.metadata()?, expected, verify)?
            {
                source.sync_all()?;
                renameat(dir, part.as_str(), dir, target.as_str())?;
            } else {
                // A wrapper using FileStore's default reopen_partial can
                // recreate an empty partial after another run published.
                let (published, meta) = open_with_metadata(dir, &target, OFlags::RDONLY)?;
                if !matches_reference(&published, &meta, expected, verify)? {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "published file does not match its reference",
                    ));
                }
            }
            dir.sync_all()
        })
        .await
    }

    async fn discard(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        let path = part(file, token);
        self.run(move |dir| discard_partial(dir, &path).map(drop))
            .await
    }
}

impl FileReader for DirectoryReader {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.0.read(buf).await.map_err(StoreError::new)
    }
}

impl PartialFile for DirectoryPartial {
    async fn length(&mut self) -> Result<u64, StoreError> {
        Ok(self.file.metadata().await.map_err(StoreError::new)?.len())
    }

    async fn read_at(&mut self, at: u64, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.file
            .seek(SeekFrom::Start(at))
            .await
            .map_err(StoreError::new)?;
        self.file.read(buf).await.map_err(StoreError::new)
    }

    async fn write_at(&mut self, at: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.file
            .seek(SeekFrom::Start(at))
            .await
            .map_err(store_error)?;
        self.file.write_all(bytes).await.map_err(store_error)?;
        self.file.flush().await.map_err(store_error)
    }

    async fn truncate(&mut self, len: u64) -> Result<(), StoreError> {
        self.file.set_len(len).await.map_err(store_error)
    }

    async fn sync(&mut self) -> Result<(), StoreError> {
        self.file.sync_all().await.map_err(store_error)?;
        self.store.run(File::sync_all).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// From a write, and from work on the directory; any other failure is a file's own.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_full_disk_or_quota_is_answered_as_a_store_with_no_room() {
        let dir = tempfile::tempdir().unwrap();
        let store = DirectoryStore::new(dir.path()).await.unwrap();
        let full = tokio::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .await
            .unwrap();
        let mut partial = DirectoryPartial {
            file: full,
            store: store.clone(),
        };
        let error = partial.write_at(0, b"cover").await.unwrap_err();
        assert!(error.is_full(), "{error:?}");
        for (kind, full) in [
            (ErrorKind::StorageFull, true),
            (ErrorKind::QuotaExceeded, true),
            (ErrorKind::PermissionDenied, false),
        ] {
            let answer = store.run(move |_| Err::<(), _>(kind.into())).await;
            assert_eq!(answer.unwrap_err().is_full(), full, "{kind:?}");
        }
    }
}
