//! Restart with only the device's SQLite database and its files. The downloading
//! process exits without running any destructors, on either side of publication.

use std::fs::{self, File};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, exit};

use fongo_sync_client::protocol::{FileRef, LibraryId};
use fongo_sync_client::{
    FileReader, FileStatus, FileStore, PartialFile, PartialToken, StoreError, download,
    finish_download, recoverable_downloads,
};

use super::{
    FILE_CHUNK_LEN, ONE_CHUNK, Replica, STALL, TWO_CHUNKS, bytes, connect, registry, scene_in,
    support,
};

const CHILD: &str = "FONGO_TEST_DOWNLOAD_DIR";
const SEED: u8 = 42;
const SYNCED: i32 = 71;
const MARKED: i32 = 72;
const PUBLISHED: i32 = 73;
const BEFORE_SECOND: i32 = 74;
const SECOND_SYNCED: i32 = 75;
const READ_ONLY: i32 = 76;

fn size(stop: i32) -> usize {
    match stop {
        BEFORE_SECOND | SECOND_SYNCED => TWO_CHUNKS,
        _ => ONE_CHUNK,
    }
}

/// A single attachment, with one file per token in a private test directory.
/// Blocking I/O is intentional so the child exits at the exact operation.
struct Disk<'a> {
    dir: &'a Path,
    stop: i32,
}

struct Handle {
    file: File,
    dir: PathBuf,
    stop: i32,
}

impl FileReader for Handle {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.file.read(buf).map_err(StoreError::new)
    }
}

impl PartialFile for Handle {
    async fn length(&mut self) -> Result<u64, StoreError> {
        Ok(self.file.metadata().map_err(StoreError::new)?.len())
    }

    async fn read_at(&mut self, at: u64, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.file
            .seek(SeekFrom::Start(at))
            .map_err(StoreError::new)?;
        self.file.read(buf).map_err(StoreError::new)
    }

    async fn write_at(&mut self, at: u64, bytes: &[u8]) -> Result<(), StoreError> {
        if self.stop == BEFORE_SECOND && at == FILE_CHUNK_LEN as u64 {
            exit(BEFORE_SECOND);
        }
        self.file
            .seek(SeekFrom::Start(at))
            .map_err(StoreError::new)?;
        self.file.write_all(bytes).map_err(StoreError::new)
    }

    async fn truncate(&mut self, len: u64) -> Result<(), StoreError> {
        self.file.set_len(len).map_err(StoreError::new)
    }

    async fn sync(&mut self) -> Result<(), StoreError> {
        self.file.sync_all().map_err(StoreError::new)?;
        sync_dir(&self.dir)?;
        if self.stop == SYNCED {
            exit(SYNCED);
        }
        if self.stop == SECOND_SYNCED && self.length().await? == TWO_CHUNKS as u64 {
            exit(SECOND_SYNCED);
        }
        Ok(())
    }
}

fn sync_dir(dir: &Path) -> Result<(), StoreError> {
    File::open(dir)
        .and_then(|f| f.sync_all())
        .map_err(StoreError::new)
}

impl Disk<'_> {
    fn handle(&self, file: File) -> Handle {
        Handle {
            file,
            dir: self.dir.to_owned(),
            stop: self.stop,
        }
    }

    fn parts(&self) -> Vec<PathBuf> {
        fs::read_dir(self.dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "part"))
            .collect()
    }

    fn path(&self, token: &PartialToken) -> PathBuf {
        self.dir.join(format!("{}.part", token.to_hex()))
    }
}

impl FileStore for Disk<'_> {
    type Reader = Handle;
    type Partial = Handle;

    async fn open(&self, _: &FileRef) -> Result<Option<Handle>, StoreError> {
        match File::open(self.dir.join("cover")) {
            Ok(f) => Ok(Some(self.handle(f))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::new(e)),
        }
    }

    async fn partial(&self, _: &FileRef, token: &PartialToken) -> Result<Handle, StoreError> {
        assert_ne!(self.stop, READ_ONLY, "opened a partial for writing");
        File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.path(token))
            .map(|f| self.handle(f))
            .map_err(StoreError::new)
    }

    async fn reopen_partial(
        &self,
        _: &FileRef,
        token: &PartialToken,
    ) -> Result<Option<Handle>, StoreError> {
        match File::open(self.path(token)) {
            Ok(f) => Ok(Some(self.handle(f))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::new(e)),
        }
    }

    async fn accept(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        if self.stop == MARKED {
            exit(MARKED);
        }
        if self.open(file).await?.is_none() {
            fs::rename(self.path(token), self.dir.join("cover")).map_err(StoreError::new)?;
        }
        sync_dir(self.dir)?;
        if self.stop == PUBLISHED {
            exit(PUBLISHED);
        }
        Ok(())
    }

    async fn discard(&self, _: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        match fs::remove_file(self.path(token)) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(StoreError::new(e)),
            _ => Ok(()),
        }
    }
}

#[tokio::test]
async fn recovery_checks_incomplete_files_read_only_and_rechecks_before_writing() {
    for shrink_offline in [true, false] {
        let dir = support::scratch("read-only-prefix");
        let (server, mut b, file, data) = scene_in(&dir, SEED, TWO_CHUNKS).await;
        let disk = Disk { dir: &dir, stop: 0 };
        let run = async |dev: &mut super::Dev| {
            download(
                &mut dev.conn,
                &dev.replica,
                &server,
                &dev.credentials,
                &disk,
                || server.time(),
                1,
            )
            .await
        };
        server.fail_if(|r| r.target.ends_with("/chunks/1"));
        assert!(matches!(
            run(&mut b).await,
            Err(fongo_sync_client::Error::Transport(_))
        ));
        server.behave();
        let part = disk.parts().pop().unwrap();
        if shrink_offline {
            fs::write(&part, b"short").unwrap();
        }
        let status = finish_download(
            &mut b.conn,
            &b.replica,
            b.credentials.library_id(),
            &Disk {
                dir: &dir,
                stop: READ_ONLY,
            },
            || server.time(),
            file,
        )
        .await
        .unwrap();
        assert!(matches!(status, FileStatus::ToDownload { chunks_done, .. }
            if chunks_done == u64::from(!shrink_offline)));
        if !shrink_offline {
            // The prefix can disappear while the server answers the metadata request.
            server.fail_if(move |r| {
                if r.target.contains("/blobs/") && !r.target.contains("/chunks/") {
                    fs::write(&part, b"short").unwrap();
                }
                false
            });
        }
        let before = server.with(|s| s.requests.len());
        assert_eq!(run(&mut b).await.unwrap().done, 1);
        assert_eq!(super::chunk_gets(&server, before), 2);
        assert_eq!(fs::read(dir.join("cover")).unwrap(), data);
    }
}

#[tokio::test]
async fn download_resets_a_missing_prefix_before_metadata_fails() {
    let dir = support::scratch("lost-prefix");
    let (server, mut b, file, data) = scene_in(&dir, SEED, TWO_CHUNKS).await;
    let disk = Disk { dir: &dir, stop: 0 };
    let run = async |dev: &mut super::Dev| {
        download(
            &mut dev.conn,
            &dev.replica,
            &server,
            &dev.credentials,
            &disk,
            || server.time(),
            1,
        )
        .await
    };
    server.fail_if(|r| r.target.ends_with("/chunks/1"));
    assert!(matches!(
        run(&mut b).await,
        Err(fongo_sync_client::Error::Transport(_))
    ));
    server.behave();
    assert!(matches!(
        b.status(&file).await,
        FileStatus::ToDownload { chunks_done: 1, .. }
    ));
    fs::remove_file(&disk.parts()[0]).unwrap();

    server.fail_if(|r| r.target.contains("/blobs/"));
    assert!(matches!(
        run(&mut b).await,
        Err(fongo_sync_client::Error::Transport(_))
    ));
    server.behave();
    assert!(matches!(
        b.status(&file).await,
        FileStatus::ToDownload { chunks_done: 0, .. }
    ));
    assert!(disk.parts().is_empty());

    assert_eq!(run(&mut b).await.unwrap().done, 1);
    assert_eq!(fs::read(dir.join("cover")).unwrap(), data);
}

#[tokio::test]
async fn recover_after_process_exit() {
    if let Some(dir) = std::env::var_os(CHILD) {
        let dir = Path::new(&dir);
        let stop = std::env::var("FONGO_TEST_STOP").unwrap().parse().unwrap();
        let (server, mut b, _, _) = scene_in(dir, SEED, size(stop)).await;
        download(
            &mut b.conn,
            &b.replica,
            &server,
            &b.credentials,
            &Disk { dir, stop },
            || server.time(),
            1,
        )
        .await
        .unwrap();
        panic!("download missed exit point {stop}");
    }

    for (stop, lost) in [
        (SYNCED, false),
        (BEFORE_SECOND, false),
        (SECOND_SYNCED, false),
        (MARKED, false),
        (PUBLISHED, false),
        (SYNCED, true),
        (MARKED, true),
    ] {
        let data = bytes(SEED, size(stop));
        let file = FileRef::of(&data);
        let dir = support::scratch("restart");
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "restart::recover_after_process_exit",
                "--nocapture",
            ])
            .env(CHILD, &dir)
            .env("FONGO_TEST_STOP", stop.to_string())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(stop), "{output:?}");
        let disk = Disk { dir: &dir, stop: 0 };
        assert_eq!(disk.open(&file).await.unwrap().is_some(), stop == PUBLISHED);
        let mut conn = connect(dir.join("b.db").to_str().unwrap()).await;
        let (id, until, marked, done): (Vec<u8>, i64, bool, i64) = sqlx::query_as(
            "SELECT library, lease_until, accepting, chunks_done FROM fongo_client_downloads",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(marked, matches!(stop, MARKED | PUBLISHED));
        if size(stop) == TWO_CHUNKS || marked {
            assert_eq!(done, 1, "stop {stop}");
        }
        let library = LibraryId(id.try_into().unwrap());
        let now = || u64::try_from(until).unwrap() + STALL;
        let replica = Replica::new(registry());
        assert_eq!(
            recoverable_downloads(&mut conn, library, now(), None, 1)
                .await
                .unwrap(),
            [file]
        );
        let original = disk.parts();
        if lost {
            assert_eq!(original.len(), 1);
            fs::remove_file(&original[0]).unwrap();
        }
        let status = finish_download(&mut conn, &replica, library, &disk, now, file)
            .await
            .unwrap();
        if stop == BEFORE_SECOND {
            // Keep the recorded chunk under a new token, even across another reopen.
            assert_eq!(original.len(), 1);
            assert!(
                matches!(status, FileStatus::ToDownload { chunks_done: 1, .. }),
                "{status:?}"
            );
            assert!(!original[0].exists());
            assert!(disk.open(&file).await.unwrap().is_none());
            drop(conn);
            let mut reopened = connect(dir.join("b.db").to_str().unwrap()).await;
            assert_eq!(
                recoverable_downloads(&mut reopened, library, now(), None, 1)
                    .await
                    .unwrap(),
                [file]
            );
            assert_eq!(
                finish_download(&mut reopened, &replica, library, &disk, now, file)
                    .await
                    .unwrap(),
                status
            );
            let parts = disk.parts();
            assert_eq!(parts.len(), 1);
            assert_eq!(fs::read(&parts[0]).unwrap(), &data[..FILE_CHUNK_LEN]);
            continue;
        }
        if lost {
            assert!(
                matches!(status, FileStatus::ToDownload { chunks_done: 0, .. }),
                "{status:?}"
            );
            assert!(disk.open(&file).await.unwrap().is_none());
        } else {
            assert_eq!(status, FileStatus::Idle);
            assert_eq!(fs::read(dir.join("cover")).unwrap(), data);
        }
        assert!(
            recoverable_downloads(&mut conn, library, now(), None, 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(disk.parts().is_empty());
    }
}
