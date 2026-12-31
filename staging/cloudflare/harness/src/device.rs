//! A device as an application has one: a database, a file store and a connection of its own, by way
//! of `fongo-sync-app`. And what the scenarios do with several of them.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::path::PathBuf;
use std::time::Duration;

use fongo_sync_app::{
    BoxError, Config, CredentialStore, DirectoryStore, Hooks, IdentityFile, Library, Migrations,
    SyncError, Synced,
};
use fongo_sync_client::protocol::api::{ReadBatches, Route};
use fongo_sync_client::protocol::{
    DeviceId, FileRef, LibraryId, random_request_nonce, sign_request,
};
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{
    Credentials, FileReader, FileStore, Method, Request, TransferReport, Transport, list_devices,
};
use fongo_sync_http::{HttpTransport, Origin};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{Connection, Row};

use crate::count::{Counted, SharedLog, locked};
use crate::{Clock, Failure, TOKEN_SECS, token};

/// Passes over the devices after which they should long have had nothing left to do.
const PASSES: usize = 6;
/// Longer than the millisecond that edits are dated to.
const MOMENT: Duration = Duration::from_millis(20);

/// Fails with the message unless the condition holds.
macro_rules! ensure {
    ($holds:expr, $($message:tt)+) => {
        if !$holds {
            return Err(format!($($message)+).into());
        }
    };
}
pub(crate) use ensure;

/// The application's tables, as its first version makes them.
pub struct Tables;

impl Migrations for Tables {
    async fn pending(&self, db: &mut SqliteConnection) -> Result<bool, BoxError> {
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(db)
            .await?;
        Ok(version == 0)
    }

    async fn run(&self, db: &mut SqliteConnection) -> Result<(), BoxError> {
        for sql in [
            "CREATE TABLE folders (id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT, \
             folder INTEGER REFERENCES folders (id) ON DELETE SET NULL, file BLOB)",
            "PRAGMA user_version = 1",
        ] {
            sqlx::query(sql).execute(&mut *db).await?;
        }
        Ok(())
    }
}

impl Hooks for Tables {}

fn registry() -> Result<Registry, Failure> {
    Ok(Registry::new(vec![
        Collection::minted("folders", "folders", "id").field("name"),
        Collection::minted("notes", "notes", "id")
            .field("title")
            .field_reporting_conflicts("body")
            .reference("folder", "folders")
            .file("file"),
    ])?)
}

/// A note's body, the name of its folder, and its file.
type Note = (String, Option<String>, Option<Vec<u8>>);

/// A device's rows in an order and form that do not depend on its local ids.
#[derive(Debug, PartialEq, Eq)]
pub struct Rows {
    pub folders: Vec<String>,
    /// By title.
    pub notes: BTreeMap<String, Note>,
}

/// What a library's server holds of it: its log and its account of the files, byte for byte, and
/// its devices, each with whether it was removed.
#[derive(PartialEq, Eq)]
pub struct OnServer {
    log: Vec<u8>,
    status: Vec<u8>,
    pub devices: Vec<(DeviceId, bool)>,
}

/// Where the devices of a run live, and the server they sync through.
pub struct Place {
    pub dir: PathBuf,
    pub origin: Origin,
    pub key: [u8; 32],
    pub clock: Clock,
    pub log: SharedLog,
}

pub struct Device {
    pub name: &'static str,
    /// Where its database, identity and schedule are.
    pub dir: PathBuf,
    pub library: Library<Tables>,
    pub identity: IdentityFile,
    pub files: DirectoryStore,
    pub server: Counted<HttpTransport>,
    /// The server as the identity names it.
    pub address: String,
    key: [u8; 32],
    clock: Clock,
}

impl Device {
    pub async fn open(name: &'static str, place: &Place) -> Result<Device, Failure> {
        let dir = place.dir.join(name);
        let files = dir.join("files");
        std::fs::create_dir_all(&files)?;
        let database = SqliteConnectOptions::new()
            .filename(dir.join("app.db"))
            .create_if_missing(true);
        let mut config = Config::new(database, registry()?);
        config.state_dir = Some(dir.clone());
        let opened = Library::open(config, Tables, &Tables).await?;
        if let Some(problem) = opened.problem {
            return Err(problem.into());
        }
        Ok(Device {
            name,
            dir: dir.clone(),
            library: opened.library,
            identity: IdentityFile::new(&dir),
            files: DirectoryStore::new(&files).await?,
            // Not shared, so that each device opens a connection as it would elsewhere.
            server: Counted {
                device: name,
                inner: HttpTransport::new(place.origin.clone())?,
                log: place.log.clone(),
            },
            address: place.origin.as_str().to_owned(),
            key: place.key,
            clock: place.clock,
        })
    }

    /// Creates a library with a token that `expires` in unix seconds, and gives its id.
    pub async fn create_until(&self, expires: u64) -> Result<LibraryId, Failure> {
        // The token is for the library's id, which is the stored attempt's.
        let library = self
            .library
            .prepare_create(&self.address, &self.identity)
            .await?;
        let entitlement = token(&self.key, library, expires);
        let now = || self.clock.now();
        let (server, address) = (&self.server, &self.address);
        let made = self
            .library
            .create(server, address, &self.identity, Some(&entitlement), now)
            .await?;
        ensure!(
            made.credentials.library_id() == library,
            "the library was created under another id than the token's"
        );
        Ok(library)
    }

    /// Creates a library, and gives its id.
    pub async fn create(&self) -> Result<LibraryId, Failure> {
        self.create_until(self.clock.now() + TOKEN_SECS).await
    }

    /// Joins the library of `other`.
    pub async fn join(&self, other: &Device) -> Result<(), Failure> {
        let code = other.credentials().await?.recovery_code();
        let now = || self.clock.now();
        self.library
            .join(&self.server, &self.address, &self.identity, &code, now)
            .await?;
        Ok(())
    }

    pub async fn credentials(&self) -> Result<Credentials, Failure> {
        let identity = self.identity.load().await?.ok_or("no identity is stored")?;
        Ok(identity.credentials)
    }

    pub fn now(&self) -> u64 {
        self.clock.now()
    }

    /// A token that lets this device create `library`, good for an hour.
    pub fn token(&self, library: LibraryId) -> String {
        token(&self.key, library, self.clock.now() + TOKEN_SECS)
    }

    /// Asks the server for one thing, signed with `credentials`, and gives the answer's body.
    pub async fn ask_as(
        &self,
        credentials: &Credentials,
        method: Method,
        target: String,
        body: Vec<u8>,
    ) -> Result<Vec<u8>, Failure> {
        let (key, nonce) = (credentials.device(), random_request_nonce()?);
        let auth = sign_request(key, method.as_str(), &target, &body, self.now(), nonce);
        let headers = auth.headers().into();
        let request = Request {
            method,
            target,
            headers,
            body,
        };
        let answer = self.server.send(request).await?;
        ensure!(
            answer.status == 200,
            "the server answered {}",
            answer.status
        );
        Ok(answer.body)
    }

    /// What the server holds of the library of `credentials`, as far as a device can see it. The
    /// log has to fit in one page.
    pub async fn on_server(&self, credentials: &Credentials) -> Result<OnServer, Failure> {
        let library = credentials.library_id();
        let read = ReadBatches {
            after: 0,
            limit: None,
            have: None,
        };
        let log = self
            .ask_as(credentials, Method::Get, read.target(library), Vec::new())
            .await?;
        let status = Route::Status(library).path();
        let status = self
            .ask_as(credentials, Method::Get, status, Vec::new())
            .await?;
        let listed = list_devices(&self.server, credentials, || self.now()).await?;
        let devices = listed.devices.iter().map(|d| (d.id, d.removed)).collect();
        Ok(OnServer {
            log,
            status,
            devices,
        })
    }

    /// Rebuilds this device from the server, as `fongo_sync_client::resend_all` tells an
    /// application it can: the next sync reads the log from its start into empty tables.
    pub async fn rebuild(&self) -> Result<(), Failure> {
        let mut db = self.library.connect().await?;
        let replica = self.library.replica();
        replica.uninstall(&mut db).await?;
        for sql in ["DELETE FROM notes", "DELETE FROM folders"] {
            sqlx::query(sql).execute(&mut db).await?;
        }
        replica.install(&mut db).await?;
        db.close().await?;
        Ok(())
    }

    pub async fn sync(&self) -> Result<Synced, SyncError> {
        self.sync_over(&self.server).await
    }

    pub async fn sync_over(&self, server: &impl Transport) -> Result<Synced, SyncError> {
        let now = || self.clock.now();
        self.library
            .sync_stored(server, &self.identity, now, &mut ())
            .await
    }

    pub async fn edit(&self, sql: &'static str, values: &[&str]) -> Result<(), Failure> {
        let mut db = self.library.connect().await?;
        let mut query = sqlx::query(sql);
        for value in values {
            query = query.bind(*value);
        }
        let changed = query.execute(&mut db).await?.rows_affected();
        db.close().await?;
        ensure!(changed > 0, "{}: `{sql}` changed no row", self.name);
        Ok(())
    }

    /// Dates the edits made so far, as a sync would, and waits until a later one is dated later.
    pub async fn date_edits(&self) -> Result<(), Failure> {
        self.library.settle().await?;
        tokio::time::sleep(MOMENT).await;
        Ok(())
    }

    pub async fn rows(&self) -> Result<Rows, Failure> {
        let mut db = self.library.connect().await?;
        let folders = sqlx::query_scalar("SELECT name FROM folders ORDER BY name")
            .fetch_all(&mut db)
            .await?;
        let found = sqlx::query(
            "SELECT title, body, folders.name, file FROM notes \
             LEFT JOIN folders ON folders.id = notes.folder",
        )
        .fetch_all(&mut db)
        .await?;
        db.close().await?;
        let mut notes = BTreeMap::new();
        for row in &found {
            let note = (row.try_get(1)?, row.try_get(2)?, row.try_get(3)?);
            let title: String = row.try_get(0)?;
            ensure!(
                notes.insert(title.clone(), note).is_none(),
                "{}: `{title}` is there twice",
                self.name
            );
        }
        Ok(Rows { folders, notes })
    }

    pub async fn body(&self, title: &str) -> Result<String, Failure> {
        let rows = self.rows().await?;
        let note = rows.notes.get(title);
        Ok(note
            .ok_or_else(|| format!("{}: no `{title}`", self.name))?
            .0
            .clone())
    }

    /// Imports `content` as the file of the note `title`, and gives its reference.
    pub async fn attach(&self, title: &str, content: Vec<u8>) -> Result<FileRef, Failure> {
        let import = async |db: &mut SqliteConnection, file: FileRef| {
            sqlx::query("UPDATE notes SET file = ? WHERE title = ?")
                .bind(file.encode())
                .bind(title)
                .execute(db)
                .await
                .map(drop)
        };
        let (file, ()) = self
            .library
            .import_attachment(&self.files, Cursor::new(content), import)
            .await?;
        Ok(file)
    }

    /// Uploads what is due over `server`, and fails unless that is one file and all of it went.
    pub async fn upload(&self, server: &impl Transport) -> Result<TransferReport, Failure> {
        let report = self.upload_due(server).await?;
        ensure!(
            report.done == 1,
            "{}: the upload ended as {report:?}",
            self.name
        );
        Ok(report)
    }

    /// Uploads what is due over `server`, and fails unless nothing is left of it.
    pub async fn upload_due(&self, server: &impl Transport) -> Result<TransferReport, Failure> {
        let (credentials, now) = (self.credentials().await?, || self.clock.now());
        let report = self
            .library
            .upload(server, &credentials, &self.files, now, 10)
            .await?;
        ensure!(
            (report.parked, report.waiting) == (0, 0),
            "{}: the upload ended as {report:?}",
            self.name
        );
        Ok(report)
    }

    /// Downloads what is due over `server`, and fails unless that is one file and all of it came.
    pub async fn download(&self, server: &impl Transport) -> Result<TransferReport, Failure> {
        let report = self.download_due(server).await?;
        ensure!(
            report.done == 1,
            "{}: the download ended as {report:?}",
            self.name
        );
        Ok(report)
    }

    /// Downloads what is due over `server`, and fails unless nothing is left of it. The files that
    /// it counts may be held already.
    pub async fn download_due(&self, server: &impl Transport) -> Result<TransferReport, Failure> {
        let (credentials, now) = (self.credentials().await?, || self.clock.now());
        let report = self
            .library
            .download(server, &credentials, &self.files, now, 10)
            .await?;
        ensure!(
            (report.parked, report.waiting) == (0, 0),
            "{}: the download ended as {report:?}",
            self.name
        );
        Ok(report)
    }

    /// The bytes this device holds of `file`, if it does.
    pub async fn held(&self, file: &FileRef) -> Result<Option<Vec<u8>>, Failure> {
        let Some(mut reader) = self.files.open(file).await? else {
            return Ok(None);
        };
        let (mut held, mut buffer) = (Vec::new(), vec![0; 1 << 16]);
        loop {
            let n = reader.read(&mut buffer).await?;
            if n == 0 {
                return Ok(Some(held));
            }
            held.extend_from_slice(&buffer[..n]);
        }
    }

    /// Fails unless this device holds `file` with these bytes.
    pub async fn holds(&self, file: &FileRef, content: &[u8]) -> Result<(), Failure> {
        let held = self.held(file).await?.ok_or("the file is not held")?;
        ensure!(
            held == content,
            "{}: the {} bytes held are not those uploaded",
            self.name,
            held.len()
        );
        Ok(())
    }
}

pub fn same_rows(devices: &[&Device], rows: &[Rows]) -> Result<(), Failure> {
    for (device, held) in devices.iter().zip(rows).skip(1) {
        ensure!(
            *held == rows[0],
            "{} and {} hold different rows",
            devices[0].name,
            device.name
        );
    }
    Ok(())
}

/// Syncs the devices in turn until a pass over them receives nothing and only reads, and then
/// compares what they hold. Returns the number of syncs, the last pass included.
pub async fn settle(devices: &[&Device]) -> Result<usize, Failure> {
    for pass in 1..=PASSES {
        let writes = locked(&devices[0].server.log).writes();
        let mut received = 0;
        for device in devices {
            received += device.sync().await?.received();
        }
        if received == 0 && locked(&devices[0].server.log).writes() == writes {
            let mut rows = Vec::new();
            for device in devices {
                rows.push(device.rows().await?);
            }
            same_rows(devices, &rows)?;
            return Ok(pass * devices.len());
        }
    }
    Err(format!("the devices still had something to do after {PASSES} passes").into())
}

/// Syncs a device that has nothing to do, and fails if it did anything but read.
pub async fn idle(device: &Device) -> Result<String, Failure> {
    let writes = locked(&device.server.log).writes();
    let synced = device.sync().await?;
    ensure!(
        (synced.received(), synced.sent()) == (0, 0)
            && locked(&device.server.log).writes() == writes,
        "{} had nothing to do and did not only read",
        device.name
    );
    Ok("only reads".to_owned())
}

/// Edits a device makes one after another, chosen by numbers of its own.
pub struct Writer {
    pub numbers: Numbers,
    pub edits: u64,
}

impl Writer {
    pub fn new(seed: u64) -> Writer {
        let numbers = Numbers(seed);
        Writer { numbers, edits: 0 }
    }

    /// One of `ids`, unless there are none.
    fn pick(&mut self, ids: &[i64]) -> Option<i64> {
        let n = self.numbers.next() as usize;
        ids.get(n % ids.len().max(1)).copied()
    }

    /// Adds, changes, moves or deletes one of the rows `device` holds now, whoever added it.
    pub async fn edit(&mut self, device: &Device) -> Result<(), Failure> {
        self.edits += 1;
        // No two devices add notes or folders of one name.
        let name = format!("{} {:04}", device.name, self.edits);
        let text = self.numbers.text(20);
        let mut db = device.library.connect().await?;
        let folders: Vec<i64> = sqlx::query_scalar("SELECT id FROM folders ORDER BY name")
            .fetch_all(&mut db)
            .await?;
        let notes: Vec<i64> = sqlx::query_scalar("SELECT id FROM notes ORDER BY title")
            .fetch_all(&mut db)
            .await?;
        let (folder, note) = (self.pick(&folders), self.pick(&notes));
        let query = match self.numbers.next() % 20 {
            0..=7 => sqlx::query("INSERT INTO notes (title, body, folder) VALUES (?, ?, ?)")
                .bind(name)
                .bind(text)
                .bind(folder),
            8..=13 => sqlx::query("UPDATE notes SET body = ? WHERE id = ?")
                .bind(text)
                .bind(note),
            14..=15 => sqlx::query("UPDATE notes SET folder = ? WHERE id = ?")
                .bind(folder)
                .bind(note),
            16 => sqlx::query("DELETE FROM notes WHERE id = ?").bind(note),
            17 => sqlx::query("UPDATE folders SET name = ? WHERE id = ?")
                .bind(name)
                .bind(folder),
            18 => sqlx::query("INSERT INTO folders (name) VALUES (?)").bind(name),
            _ => sqlx::query("DELETE FROM folders WHERE id = ?").bind(folder),
        };
        query.execute(&mut db).await?;
        db.close().await?;
        Ok(())
    }
}

/// Pseudorandom numbers from a fixed seed (SplitMix64), so that two runs send the same content.
pub struct Numbers(pub u64);

impl Numbers {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        let words = (0..len.div_ceil(8)).flat_map(|_| self.next().to_le_bytes());
        words.take(len).collect()
    }

    pub fn text(&mut self, words: usize) -> String {
        const WORDS: [&str; 16] = [
            "lorem", "ipsum", "dolor", "sit", "amet", "sed", "tempor", "magna", "aliqua", "enim",
            "minim", "veniam", "quis", "nostrud", "laboris", "nisi",
        ];
        let words: Vec<_> = (0..words)
            .map(|_| WORDS[(self.next() % WORDS.len() as u64) as usize])
            .collect();
        words.join(" ")
    }
}
