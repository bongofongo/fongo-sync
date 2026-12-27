//! Devices of one library syncing through the server, each with a database, a file store and a
//! connection of its own, by way of `fongo-sync-app` as an application would. Counts what each
//! phase asks of the server, and stops at the first thing that is not as it should be.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::path::Path;
use std::time::{Duration, Instant};

use fongo_sync_app::{
    BoxError, Config, CredentialStore, DirectoryStore, Hooks, Identity, IdentityFile, Library,
    Migrations, Purpose, SyncError, Synced,
};
use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::sqlite::{Collection, Registry};
use fongo_sync_client::{Credentials, FileReader, FileStore, Removal, Standing, remove_device};
use fongo_sync_http::{HttpTransport, Origin};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{Connection, Row};

use crate::count::{Counted, SharedLog, Tally, locked};
use crate::{Clock, Failure, TOKEN_SECS, token};

const FOLDERS: usize = 10;
const NOTES: usize = 190;
/// Two chunks: one full, one of 2 MiB.
const FILE_LEN: usize = 6 << 20;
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

/// The application's tables, as its first version makes them.
struct Tables;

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
struct Rows {
    folders: Vec<String>,
    /// By title.
    notes: BTreeMap<String, Note>,
}

struct Device {
    name: &'static str,
    library: Library<Tables>,
    identity: IdentityFile,
    files: DirectoryStore,
    server: Counted<HttpTransport>,
    /// The server as the identity names it.
    address: String,
    clock: Clock,
}

impl Device {
    async fn open(
        name: &'static str,
        dir: &Path,
        origin: &Origin,
        log: &SharedLog,
        clock: Clock,
    ) -> Result<Device, Failure> {
        let dir = dir.join(name);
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
            library: opened.library,
            identity: IdentityFile::new(&dir),
            files: DirectoryStore::new(&files).await?,
            // Not shared, so that each device opens a connection as it would elsewhere.
            server: Counted {
                device: name,
                inner: HttpTransport::new(origin.clone())?,
                log: log.clone(),
            },
            address: origin.as_str().to_owned(),
            clock,
        })
    }

    async fn credentials(&self) -> Result<Credentials, Failure> {
        let identity = self.identity.load().await?.ok_or("no identity is stored")?;
        Ok(identity.credentials)
    }

    async fn sync(&self) -> Result<Synced, SyncError> {
        let now = || self.clock.now();
        self.library
            .sync_stored(&self.server, &self.identity, now, &mut ())
            .await
    }

    async fn edit(&self, sql: &'static str, values: &[&str]) -> Result<(), Failure> {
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
    async fn date_edits(&self) -> Result<(), Failure> {
        self.library.settle().await?;
        tokio::time::sleep(MOMENT).await;
        Ok(())
    }

    async fn rows(&self) -> Result<Rows, Failure> {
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

    async fn body(&self, title: &str) -> Result<String, Failure> {
        let rows = self.rows().await?;
        let note = rows.notes.get(title);
        Ok(note
            .ok_or_else(|| format!("{}: no `{title}`", self.name))?
            .0
            .clone())
    }

    /// Downloads what is due, and fails unless that is one file with these bytes.
    async fn download(&self, file: &FileRef, wanted: &[u8; 32]) -> Result<(), Failure> {
        let credentials = self.credentials().await?;
        let now = || self.clock.now();
        let report = self
            .library
            .download(&self.server, &credentials, &self.files, now, 10)
            .await?;
        ensure!(
            (report.done, report.parked, report.waiting) == (1, 0, 0),
            "{}: the download ended as {report:?}",
            self.name
        );
        let mut reader = self.files.open(file).await?.ok_or("the file is not held")?;
        let (mut hash, mut len, mut buffer) = (Sha256::new(), 0, vec![0; 1 << 16]);
        loop {
            let n = reader.read(&mut buffer).await?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
            len += n;
        }
        let hash: [u8; 32] = hash.finalize().into();
        ensure!(
            len == FILE_LEN && hash == *wanted,
            "{}: the {len} bytes downloaded are not those uploaded",
            self.name
        );
        Ok(())
    }
}

fn same_rows(devices: &[&Device], rows: &[Rows]) -> Result<(), Failure> {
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
async fn settle(devices: &[&Device]) -> Result<usize, Failure> {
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
async fn idle(device: &Device) -> Result<String, Failure> {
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

/// Pseudorandom numbers from a fixed seed (SplitMix64), so that two runs send the same content.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        let words = (0..len.div_ceil(8)).flat_map(|_| self.next().to_le_bytes());
        words.take(len).collect()
    }

    fn text(&mut self, words: usize) -> String {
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

async fn fill(device: &Device, numbers: &mut Numbers) -> Result<(), Failure> {
    let mut db = device.library.connect().await?;
    let mut tx = db.begin().await?;
    for i in 1..=FOLDERS {
        sqlx::query("INSERT INTO folders (id, name) VALUES (?, ?)")
            .bind(i as i64)
            .bind(format!("folder {i:02}"))
            .execute(&mut *tx)
            .await?;
    }
    for i in 1..=NOTES {
        sqlx::query("INSERT INTO notes (title, body, folder) VALUES (?, ?, ?)")
            .bind(format!("note {i:03}"))
            .bind(numbers.text(30))
            .bind((i % FOLDERS + 1) as i64)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    db.close().await?;
    Ok(())
}

/// The phases so far, each with what it counted.
struct Phases {
    log: SharedLog,
    done: Vec<(String, Tally, Duration)>,
}

impl Phases {
    /// Runs one phase and prints what it asked of the server, also where it fails.
    async fn run(
        &mut self,
        name: &str,
        work: impl AsyncFnOnce() -> Result<String, Failure>,
    ) -> Result<(), Failure> {
        locked(&self.log).take();
        let begun = Instant::now();
        let result = work().await;
        let took = begun.elapsed();
        let routes = locked(&self.log).take();
        let note = result.as_deref().unwrap_or("FAILED");
        println!("\n{name}: {note} ({:.1} s)", took.as_secs_f64());
        let mut total = Tally::default();
        for (route, tally) in &routes {
            let statuses: Vec<_> = tally
                .statuses
                .iter()
                .map(|(class, n)| format!("{n} x {class}"))
                .collect();
            println!(
                "  {route}: {}; {} bytes up, {} down, {:.2} s",
                statuses.join(", "),
                tally.up,
                tally.down,
                tally.waited.as_secs_f64()
            );
            total.add(tally);
        }
        self.done.push((name.to_owned(), total, took));
        result.map(drop)
    }

    fn table(&self) {
        println!("\n| Phase | Requests | Bytes up | Bytes down | Seconds | of them waiting |");
        println!("|---|---:|---:|---:|---:|---:|");
        let (mut all, mut time) = (Tally::default(), Duration::ZERO);
        let row = |name: &str, tally: &Tally, took: Duration| {
            println!(
                "| {name} | {} | {} | {} | {:.1} | {:.1} |",
                tally.requests,
                tally.up,
                tally.down,
                took.as_secs_f64(),
                tally.waited.as_secs_f64()
            );
        };
        for (name, tally, took) in &self.done {
            row(name, tally, *took);
            all.add(tally);
            time += *took;
        }
        row("all", &all, time);
    }
}

async fn scenario(
    phases: &mut Phases,
    dir: &Path,
    origin: &Origin,
    key: &[u8; 32],
    clock: Clock,
) -> Result<(), Failure> {
    let log = phases.log.clone();
    let mut numbers = Numbers(1);
    let open = async |name| Device::open(name, dir, origin, &log, clock).await;
    let a = open("A").await?;
    let b = open("B").await?;
    let now = || clock.now();

    phases
        .run("a. A creates the library", async || {
            // The token is for the library's id, so the credentials that hold the id are made and
            // stored first. The create finds them there as an attempt of its own to repeat.
            let credentials = Credentials::for_new_library()?;
            let entitlement = token(key, credentials.library_id(), clock.now() + TOKEN_SECS);
            let attempt = Identity::new(credentials, &a.address, Purpose::Create);
            a.identity.store(&attempt).await?;
            let made = a
                .library
                .create(&a.server, &a.address, &a.identity, Some(&entitlement), now)
                .await?;
            ensure!(
                made.credentials.library_id() == attempt.credentials.library_id(),
                "the library was created under another id than the token's"
            );
            Ok(format!(
                "library {}",
                made.credentials.library_id().to_hex()
            ))
        })
        .await?;

    fill(&a, &mut numbers).await?;
    phases
        .run("a. A sends 200 rows", async || {
            let sent = a.sync().await?.sent();
            Ok(format!("{sent} changes sent"))
        })
        .await?;

    let code = a.credentials().await?.recovery_code();
    phases
        .run("b. B joins and receives them", async || {
            b.library
                .join(&b.server, &b.address, &b.identity, &code, now)
                .await?;
            let received = b.sync().await?.received();
            let rows = [a.rows().await?, b.rows().await?];
            same_rows(&[&a, &b], &rows)?;
            let held = (rows[1].folders.len(), rows[1].notes.len());
            ensure!(held == (FOLDERS, NOTES), "B holds {held:?} rows");
            Ok(format!(
                "{received} changes received, the same rows on both"
            ))
        })
        .await?;

    phases
        .run("b. B idle, the 200 rows last in the log", async || {
            idle(&b).await
        })
        .await?;

    // Note 011: different fields. Notes 012 and 013: the same field, edited last on B and on A.
    let body = "UPDATE notes SET body = ? WHERE title = ?";
    a.edit(body, &["011 by A", "note 011"]).await?;
    a.edit(body, &["012 by A", "note 012"]).await?;
    a.date_edits().await?;
    let title = "UPDATE notes SET title = ? WHERE title = ?";
    b.edit(title, &["note 011 renamed", "note 011"]).await?;
    b.edit(body, &["012 by B", "note 012"]).await?;
    b.edit(body, &["013 by B", "note 013"]).await?;
    b.date_edits().await?;
    a.edit(body, &["013 by A", "note 013"]).await?;
    a.date_edits().await?;
    phases
        .run("c. concurrent edits on A and B", async || {
            a.sync().await?;
            let second = b.sync().await?;
            // B's envelope lands later, so B is the one told, of the edit it won and the one it
            // lost.
            let mut told: Vec<_> = second
                .rounds
                .iter()
                .flat_map(|round| &round.report.applied.conflicts)
                .map(|c| (c.field.as_str(), c.remote_won))
                .collect();
            told.sort_unstable();
            ensure!(
                told == [("body", false), ("body", true)],
                "B was told of the conflicts {told:?}"
            );
            let syncs = 2 + settle(&[&a, &b]).await?;
            for device in [&a, &b] {
                for (title, wanted) in [
                    ("note 011 renamed", "011 by A"),
                    ("note 012", "012 by B"),
                    ("note 013", "013 by A"),
                ] {
                    let held = device.body(title).await?;
                    ensure!(held == wanted, "{}: `{title}` holds `{held}`", device.name);
                }
            }
            Ok(format!("{syncs} syncs, both edits or the later one kept"))
        })
        .await?;

    let content = numbers.bytes(FILE_LEN);
    let hash: [u8; 32] = Sha256::digest(&content).into();
    let (file, ()) = a
        .library
        .import_attachment(&a.files, Cursor::new(content), async |db, file| {
            sqlx::query("UPDATE notes SET file = ? WHERE title = 'note 001'")
                .bind(file.encode())
                .execute(db)
                .await
                .map(drop)
        })
        .await?;
    phases
        .run("d. A sends a file's reference", async || {
            let sent = a.sync().await?.sent();
            Ok(format!("{sent} change sent"))
        })
        .await?;
    phases
        .run("d. A uploads its 6 MiB", async || {
            let credentials = a.credentials().await?;
            let report = a
                .library
                .upload(&a.server, &credentials, &a.files, now, 10)
                .await?;
            ensure!(
                (report.done, report.parked, report.waiting) == (1, 0, 0),
                "the upload ended as {report:?}"
            );
            Ok("uploaded".to_owned())
        })
        .await?;
    phases
        .run("d. B syncs and downloads it", async || {
            b.sync().await?;
            b.download(&file, &hash).await?;
            Ok("the same bytes".to_owned())
        })
        .await?;

    let deleted: Vec<String> = (101..=120).map(|i| format!("note {i:03}")).collect();
    b.edit(
        "DELETE FROM notes WHERE title BETWEEN ? AND ?",
        &[&deleted[0], &deleted[deleted.len() - 1]],
    )
    .await?;
    b.edit("DELETE FROM folders WHERE name = ?", &["folder 10"])
        .await?;
    phases
        .run("e. B deletes 20 notes and a folder", async || {
            let syncs = settle(&[&b, &a]).await?;
            let held = a.rows().await?;
            ensure!(
                !deleted.iter().any(|title| held.notes.contains_key(title))
                    && !held.folders.iter().any(|name| name == "folder 10"),
                "A still holds what B deleted"
            );
            let left = (held.folders.len(), held.notes.len());
            ensure!(
                left == (FOLDERS - 1, NOTES - deleted.len()),
                "A holds {left:?} rows after the deletions"
            );
            Ok(format!("{syncs} syncs, gone on A"))
        })
        .await?;

    phases.run("f. A idle", async || idle(&a).await).await?;
    phases.run("f. B idle", async || idle(&b).await).await?;

    let c = open("C").await?;
    phases
        .run("g. C joins and receives all rows", async || {
            c.library
                .join(&c.server, &c.address, &c.identity, &code, now)
                .await?;
            let received = c.sync().await?.received();
            same_rows(&[&a, &c], &[a.rows().await?, c.rows().await?])?;
            Ok(format!("{received} changes received, the same rows as A"))
        })
        .await?;
    phases
        .run("g. C downloads the file", async || {
            c.download(&file, &hash).await?;
            Ok("the same bytes".to_owned())
        })
        .await?;

    phases
        .run("h. A removes C", async || {
            let removed = c.credentials().await?.device_id();
            let credentials = a.credentials().await?;
            let removal = remove_device(&a.server, &credentials, removed, now).await?;
            let Removal::Removed(list) = removal else {
                return Err(format!("the removal ended as {removal:?}").into());
            };
            let listed = list.devices.iter().filter(|d| !d.removed).count();
            ensure!(listed == 2, "{listed} devices are listed as not removed");
            Ok("two devices left".to_owned())
        })
        .await?;
    phases
        .run("h. C syncs and is refused", async || match c.sync().await {
            Err(SyncError::Client(error)) if error.standing() == Some(Standing::DeviceRemoved) => {
                Ok("refused as removed".to_owned())
            }
            Err(error) => Err(error.into()),
            Ok(_) => Err("a removed device could still sync".into()),
        })
        .await
}

/// Runs the scenario. Whether all of it was as it should be.
pub async fn run(origin: &Origin, key: &[u8; 32], clock: Clock) -> Result<bool, Failure> {
    let dir = tempfile::tempdir()?;
    let mut phases = Phases {
        log: SharedLog::default(),
        done: Vec::new(),
    };
    let result = scenario(&mut phases, dir.path(), origin, key, clock).await;
    phases.table();
    dir.close()?;
    let Err(error) = result else {
        println!("\nall phases passed");
        return Ok(true);
    };
    println!("\nFAILED: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        println!("  because: {cause}");
        source = cause.source();
    }
    println!("the last requests, the newest last:");
    for exchange in locked(&phases.log).last() {
        println!("  {exchange}");
    }
    Ok(false)
}
