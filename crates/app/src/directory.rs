//! A local Unix attachment store.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, SeekFrom, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fongo_sync_client::protocol::{FileHasher, FileRef};
use fongo_sync_client::{FileReader, FileStore, PartialFile, PartialToken, StoreError};
use rustix::fs::{AtFlags, Mode, OFlags, openat, renameat, unlinkat};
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
    root: Arc<Root>,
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
    let fd = openat(
        dir,
        name,
        flags | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::RUSR | Mode::WUSR,
    )?;
    Ok(File::from(fd))
}

impl DirectoryStore {
    /// Opens an existing store. A missing directory is never created implicitly.
    /// The store and its clones keep the directory open. While its path is
    /// missing or points elsewhere, lookups return [`StoreError::not_now`].
    pub async fn new(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = tokio::fs::canonicalize(root)
            .await
            .map_err(StoreError::new)?;
        let dir = tokio::fs::File::open(&path)
            .await
            .map_err(StoreError::new)?;
        let meta = dir.metadata().await.map_err(StoreError::new)?;
        if !meta.is_dir() {
            return Err(StoreError::new("attachment store must be a directory"));
        }
        Ok(Self {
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
            result.map_err(StoreError::new)
        })
        .await
        .map_err(StoreError::new)?
    }

    /// Streams a local file or other blocking reader into the store. Commit
    /// the returned reference to the database after this succeeds. Cancellation
    /// can leave a complete, unreferenced file as the blocking task finishes.
    pub async fn import(
        &self,
        mut source: impl Read + Send + 'static,
    ) -> Result<FileRef, StoreError> {
        self.run(move |dir| {
            let (path, mut out) = loop {
                let path = crate::temporary::next_name(".import-");
                match open_file(dir, &path, OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY) {
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                    result => break (path, result?),
                }
            };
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
                renameat(dir, path.as_str(), dir, name(&file))?;
                Ok(file)
            })();
            if result.is_err() {
                let _ = unlinkat(dir, path.as_str(), AtFlags::empty());
            }
            let file = result?;
            dir.sync_all()?;
            Ok(file)
        })
        .await
    }

    async fn existing(&self, path: String) -> Result<Option<tokio::fs::File>, StoreError> {
        self.run(move |dir| match open_file(dir, &path, OFlags::RDONLY) {
            Ok(file) => Ok(Some(tokio::fs::File::from_std(file))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        })
        .await
    }
}

fn part(file: &FileRef, token: &PartialToken) -> String {
    format!("{}.{}.part", name(file), token.to_hex())
}

impl FileStore for DirectoryStore {
    type Reader = DirectoryReader;
    type Partial = DirectoryPartial;

    async fn open(&self, file: &FileRef) -> Result<Option<DirectoryReader>, StoreError> {
        Ok(self.existing(name(file)).await?.map(DirectoryReader))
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
            .existing(part(file, token))
            .await?
            .map(|file| DirectoryPartial {
                file,
                store: self.clone(),
            }))
    }

    async fn accept(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        let part = part(file, token);
        let target = name(file);
        self.run(move |dir| {
            // Another recovery may publish between opening the partial and renaming it.
            let publish = open_file(dir, &part, OFlags::RDONLY)
                .and_then(|f| f.sync_all())
                .and_then(|_| {
                    renameat(dir, part.as_str(), dir, target.as_str()).map_err(io::Error::from)
                });
            match publish {
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    if !open_file(dir, &target, OFlags::RDONLY)?
                        .metadata()?
                        .is_file()
                    {
                        return Err(e);
                    }
                }
                result => result?,
            }
            dir.sync_all()
        })
        .await
    }

    async fn discard(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        let path = part(file, token);
        self.run(move |dir| match unlinkat(dir, path, AtFlags::empty()) {
            Err(rustix::io::Errno::NOENT) => Ok(()),
            result => result.map_err(io::Error::from),
        })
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
            .map_err(StoreError::new)?;
        self.file.write_all(bytes).await.map_err(StoreError::new)?;
        self.file.flush().await.map_err(StoreError::new)
    }

    async fn truncate(&mut self, len: u64) -> Result<(), StoreError> {
        self.file.set_len(len).await.map_err(StoreError::new)
    }

    async fn sync(&mut self) -> Result<(), StoreError> {
        self.file.sync_all().await.map_err(StoreError::new)?;
        self.store.run(File::sync_all).await
    }
}
