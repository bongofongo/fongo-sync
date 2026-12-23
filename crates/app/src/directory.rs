//! A local Unix attachment store.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use fongo_sync_client::protocol::{FileHasher, FileRef};
use fongo_sync_client::{FileReader, FileStore, PartialFile, PartialToken, StoreError};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// A [`FileStore`] for a private local Unix directory. Each published file
/// has a stable name derived from its full reference. Partial files have
/// separate names including the download token.
///
/// Use an existing directory reserved for one library, accessible only to
/// trusted code. Its location must stay fixed and its filesystem must support
/// atomic rename and syncing directories. Files are plaintext. Requires Tokio.
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// use fongo_sync_app::DirectoryStore;
/// use fongo_sync_client::{FileReader, FileStore};
///
/// let dir = tempfile::tempdir()?;
/// let store = DirectoryStore::new(dir.path()).await?;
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
    root: PathBuf,
}

/// A sequential reader returned by [`DirectoryStore::open`].
pub struct DirectoryReader(tokio::fs::File);

/// A partial download in a [`DirectoryStore`].
pub struct DirectoryPartial {
    file: tokio::fs::File,
    root: PathBuf,
}

fn name(file: &FileRef) -> String {
    file.encode().iter().map(|b| format!("{b:02x}")).collect()
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, StoreError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(StoreError::new)?
        .map_err(StoreError::new)
}

impl DirectoryStore {
    /// Opens an existing store. A missing directory is never created implicitly.
    pub async fn new(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        let root = tokio::fs::canonicalize(root)
            .await
            .map_err(StoreError::new)?;
        if !tokio::fs::metadata(&root)
            .await
            .map_err(StoreError::new)?
            .is_dir()
        {
            return Err(StoreError::new("attachment store must be a directory"));
        }
        Ok(Self { root })
    }

    /// Streams a local file or other blocking reader into the store. Commit
    /// the returned reference to the database after this succeeds. Cancellation
    /// can leave a complete, unreferenced file as the blocking task finishes.
    pub async fn import(
        &self,
        mut source: impl Read + Send + 'static,
    ) -> Result<FileRef, StoreError> {
        let root = self.root.clone();
        blocking(move || {
            let (path, mut out) =
                crate::temporary::create(&root, ".import-", File::options().mode(0o600))?;
            let result: io::Result<FileRef> = (|| {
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
                let file = hash.finish();
                out.sync_all()?;
                fs::rename(&path, root.join(name(&file)))?;
                Ok(file)
            })();
            if result.is_err() {
                let _ = fs::remove_file(&path);
            }
            let file = result?;
            File::open(root)?.sync_all()?;
            Ok(file)
        })
        .await
    }

    fn part(&self, file: &FileRef, token: &PartialToken) -> PathBuf {
        self.root
            .join(format!("{}.{}.part", name(file), token.to_hex()))
    }

    async fn existing(&self, path: PathBuf) -> Result<Option<tokio::fs::File>, StoreError> {
        match tokio::fs::File::open(path).await {
            Ok(file) => Ok(Some(file)),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // An unavailable volume must not look like a missing attachment.
                tokio::fs::metadata(&self.root)
                    .await
                    .map_err(StoreError::not_now)?;
                Ok(None)
            }
            Err(e) => Err(StoreError::new(e)),
        }
    }
}

impl FileStore for DirectoryStore {
    type Reader = DirectoryReader;
    type Partial = DirectoryPartial;

    async fn open(&self, file: &FileRef) -> Result<Option<DirectoryReader>, StoreError> {
        Ok(self
            .existing(self.root.join(name(file)))
            .await?
            .map(DirectoryReader))
    }

    async fn partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<DirectoryPartial, StoreError> {
        let file = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(self.part(file, token))
            .await
            .map_err(StoreError::new)?;
        Ok(DirectoryPartial {
            file,
            root: self.root.clone(),
        })
    }

    async fn reopen_partial(
        &self,
        file: &FileRef,
        token: &PartialToken,
    ) -> Result<Option<DirectoryPartial>, StoreError> {
        Ok(self
            .existing(self.part(file, token))
            .await?
            .map(|file| DirectoryPartial {
                file,
                root: self.root.clone(),
            }))
    }

    async fn accept(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        let root = self.root.clone();
        let part = self.part(file, token);
        let target = root.join(name(file));
        blocking(move || {
            // Another recovery may have published this token between open and rename.
            let publish = File::open(&part)
                .and_then(|f| f.sync_all())
                .and_then(|_| fs::rename(&part, &target));
            match publish {
                Err(e) if e.kind() == ErrorKind::NotFound && target.is_file() => {}
                result => result?,
            }
            File::open(root)?.sync_all()
        })
        .await
    }

    async fn discard(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        match tokio::fs::remove_file(self.part(file, token)).await {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(StoreError::new(e)),
            _ => Ok(()),
        }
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
            .map_err(StoreError::new)?;
        self.file.write_all(bytes).await.map_err(StoreError::new)?;
        self.file.flush().await.map_err(StoreError::new)
    }

    async fn truncate(&mut self, len: u64) -> Result<(), StoreError> {
        self.file.set_len(len).await.map_err(StoreError::new)
    }

    async fn sync(&mut self) -> Result<(), StoreError> {
        self.file.sync_all().await.map_err(StoreError::new)?;
        let root = self.root.clone();
        blocking(move || File::open(root)?.sync_all()).await
    }
}
