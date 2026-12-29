//! Several devices that edit one library at random for as long as they are told to: the same rows,
//! rows that others refer to, and files, with some syncs broken off. Then all of them, and one that
//! joins at the end, have to hold the same rows and every file those name.

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use fongo_sync_app::{SyncError, Synced};
use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::sqlite::Conflict;
use fongo_sync_client::sqlite::core::{DELETED, Gid, Value};
use fongo_sync_client::{Error, FileStatus, Method, Request, Response, Transport, TransportError};
use sqlx::{Connection, SqliteConnection};

use crate::count::{APPEND, APPEND_CLAIMING, locked};
use crate::device::{Device, Numbers, Place, Rows, ensure};
use crate::phases::Phases;
use crate::{Failure, local_now};

/// The last is for the device that joins at the end; the server lists eight.
const NAMES: [&str; 8] = ["A", "B", "C", "D", "E", "F", "G", "Z"];
/// Where a failed run's databases are copied to.
const KEEP: &str = "FONGO_SOAK_KEEP";
/// The longest a device waits between two rounds, and the shortest.
const REST_MS: u64 = 12_000;
const LEAST_MS: u64 = 2_000;
/// The devices stop editing after so many requests, so that a run with its end stays under 8,000.
const MOST_REQUESTS: u64 = 6_800;
/// Passes over the devices after which they should long have had nothing left to do.
const PASSES: usize = 8;
/// The notes, by title, that half of the edits go to, so that devices meet in them.
const HOT: usize = 4;
const FOLDERS_DELETED: &str = "folders deleted, with notes in them or not";
/// What an edit wrote that left a note in no folder.
const NO_FOLDER: &str = "no folder";
/// Files a transfer takes at most.
const FILES: usize = 20;

pub struct Plan {
    devices: usize,
    lasts: Duration,
    seed: u64,
    keep: Option<PathBuf>,
}

impl Plan {
    /// `[<minutes> [<devices> [<seed>]]]`
    pub fn read(args: &[&str]) -> Result<Plan, Failure> {
        let number = |n: usize, otherwise: u64| args.get(n).map_or(Ok(otherwise), |a| a.parse());
        let (minutes, devices) = (number(0, 30)?, number(1, 4)? as usize);
        ensure!(
            args.len() <= 3 && (2..NAMES.len()).contains(&devices),
            "a soak takes minutes, 2 to {} devices, and a seed",
            NAMES.len() - 1
        );
        Ok(Plan {
            devices,
            lasts: Duration::from_secs(minutes * 60),
            seed: number(2, local_now())?,
            keep: std::env::var_os(KEEP).map(PathBuf::from),
        })
    }
}

/// How a sync goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Whole,
    /// It is dropped after so long, wherever it is by then.
    Dropped(Duration),
    /// The server takes its first append, and the answer is lost.
    Unanswered,
}

/// A transport that loses the answer to the first append.
struct Losing<'a, T> {
    inner: &'a T,
    lost: AtomicBool,
}

impl<T: Transport> Transport for Losing<'_, T> {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let append = request.method == Method::Post
            && (request.target.ends_with("/batches") || request.target.ends_with("/claiming"));
        let answer = self.inner.send(request).await?;
        if append && !self.lost.swap(true, Ordering::Relaxed) {
            return Err(TransportError::new("the answer was lost on purpose"));
        }
        Ok(answer)
    }
}

/// An edit, kept so that a row reported lost to a deletion can be traced to the edits that met.
#[derive(Debug, Clone)]
struct Work {
    at: Instant,
    device: &'static str,
    what: &'static str,
    /// The note's title, which never changes, or the folder's id, unless it was new.
    row: Option<String>,
    did: Deed,
}

#[derive(Debug, Clone)]
enum Deed {
    /// The field it wrote, and what. No two edits of a body, a name or a file write the same.
    Wrote(&'static str, String),
    /// It deleted the row, whose fields held this for the device that did.
    Deleted(Vec<(&'static str, String)>),
}

/// A conflict over a row's `$deleted`: work that a deletion took.
#[derive(Debug)]
struct Lost {
    device: &'static str,
    /// As in [`Work`].
    row: String,
    /// The folder's last name.
    name: Option<String>,
    conflict: Conflict,
}

impl Lost {
    fn is(&self, work: &Work) -> bool {
        match (&work.row, &work.did) {
            (Some(row), _) => *row == self.row,
            (None, Deed::Wrote(_, name)) => self.name.as_ref() == Some(name),
            (None, Deed::Deleted(_)) => false,
        }
    }

    /// The edit and the deletion that met, one of them by the device that tells of it: a deletion
    /// by one device and, by another, an edit it had not seen. That is one made after the edit
    /// whose value the deleted row showed, since the later of two wins.
    fn explained(&self, works: &[Work]) -> Option<String> {
        let here = |work: &Work| work.device == self.device;
        let of_row = || works.iter().filter(|work| self.is(work));
        let mut met = Vec::new();
        for deletion in of_row() {
            let Deed::Deleted(held) = &deletion.did else {
                continue;
            };
            // It was made elsewhere where it won over the edit made here.
            if here(deletion) == self.conflict.remote_won {
                continue;
            }
            for (field, shown) in held {
                let writes = |work: &&Work| matches!(&work.did, Deed::Wrote(f, _) if f == field);
                let wrote = |work: &&Work| matches!(&work.did, Deed::Wrote(_, w) if w == shown);
                let before = |work: &&Work| work.at <= deletion.at;
                let edits = || of_row().filter(writes);
                // A folder's first name is found by itself, since the folder was new and had no id.
                let of_it = |work: &&Work| work.row.is_none() || self.is(work);
                let shown = works.iter().filter(of_it).filter(writes).filter(wrote);
                let Some(shown) = shown.filter(before).map(|w| w.at).max() else {
                    continue;
                };
                let unseen = edits().filter(|w| w.at > shown && w.device != deletion.device);
                let unseen = unseen.filter(|w| here(w) == self.conflict.remote_won);
                met.extend(unseen.map(|edit| {
                    let (a, b) = (edit.at, deletion.at);
                    (a.max(b).duration_since(a.min(b)), edit, deletion)
                }));
            }
        }
        let (apart, edit, deletion) = met.into_iter().min_by_key(|(apart, ..)| *apart)?;
        Some(format!(
            "{} by {}, {} by {}, {:.1} s apart",
            edit.what,
            edit.device,
            deletion.what,
            deletion.device,
            apart.as_secs_f64()
        ))
    }
}

/// Counts what was reported lost to deletions, and names each that no two edits explain.
fn tell_lost(lost: &[Lost], works: &[Work]) {
    let rows: BTreeSet<_> = lost.iter().map(|l| (l.device, &l.row)).collect();
    let mine = lost.iter().filter(|l| l.conflict.remote_won).count();
    let explained: Vec<_> = lost.iter().map(|l| l.explained(works)).collect();
    println!(
        "\nwork reported lost to a deletion: {} times, of {} rows by device; {mine} by the device \
         that did the work, {} by the one that deleted; {} explained by an edit and a deletion \
         that had not seen each other",
        lost.len(),
        rows.len(),
        lost.len() - mine,
        explained.iter().flatten().count()
    );
    for (lost, explained) in lost.iter().zip(explained) {
        let told = explained.unwrap_or_else(|| format!("NOT EXPLAINED: {lost:?}"));
        println!("  {} told of {}: {told}", lost.device, lost.row);
        if told.starts_with("NOT") {
            let of_row = works.iter().filter(|work| lost.is(work));
            of_row.for_each(|work| println!("    {work:?}"));
        }
    }
}

/// What a device did, by what it was.
#[derive(Debug, Default)]
struct Did {
    edits: BTreeMap<&'static str, u64>,
    /// How syncs and transfers ended.
    ends: BTreeMap<&'static str, u64>,
    /// The requests of each sync that ended well, by what it had to do.
    costs: BTreeMap<&'static str, Vec<u64>>,
    /// Files moved and the requests that took, up and then down.
    moved: [(u64, u64); 2],
    conflicts: usize,
    remote_won: usize,
    /// The most rows a sync left waiting for others.
    waiting: usize,
    works: Vec<Work>,
    lost: Vec<Lost>,
    notes: Vec<String>,
}

/// A note's id, title, body, folder and file.
type Held = (i64, String, String, Option<i64>, String);

/// A folder, as [`Work`] and [`Lost`] name it.
fn row_of(gid: Gid) -> String {
    crate::hex(&gid.0)
}

fn count(of: &mut BTreeMap<&'static str, u64>, what: &'static str) {
    *of.entry(what).or_default() += 1;
}

impl Did {
    fn add(&mut self, other: Did) {
        for (into, from) in [(&mut self.edits, other.edits), (&mut self.ends, other.ends)] {
            from.into_iter()
                .for_each(|(what, n)| *into.entry(what).or_default() += n);
        }
        for (what, costs) in other.costs {
            self.costs.entry(what).or_default().extend(costs);
        }
        for (into, from) in self.moved.iter_mut().zip(other.moved) {
            *into = (into.0 + from.0, into.1 + from.1);
        }
        self.conflicts += other.conflicts;
        self.remote_won += other.remote_won;
        self.waiting = self.waiting.max(other.waiting);
        self.notes.extend(other.notes);
        self.works.extend(other.works);
        self.lost.extend(other.lost);
    }
}

fn listed(counts: &BTreeMap<&'static str, u64>) -> String {
    let counts: Vec<_> = counts
        .iter()
        .map(|(what, n)| format!("{n} {what}"))
        .collect();
    counts.join(", ")
}

/// The median, the mean and the most of `costs`.
fn spread(costs: &[u64]) -> String {
    let mut costs = costs.to_vec();
    costs.sort_unstable();
    let mean = costs.iter().sum::<u64>() as f64 / costs.len().max(1) as f64;
    format!(
        "median {}, mean {mean:.2}, most {}",
        costs.get(costs.len() / 2).unwrap_or(&0),
        costs.last().unwrap_or(&0)
    )
}

/// Runs all of `work` at once, until each is done or one fails.
async fn all<T>(work: Vec<impl Future<Output = Result<T, Failure>>>) -> Result<Vec<T>, Failure> {
    let mut work: Vec<(Pin<Box<_>>, Option<T>)> =
        work.into_iter().map(|one| (Box::pin(one), None)).collect();
    poll_fn(|cx| {
        let mut pending = false;
        for (one, done) in work.iter_mut().filter(|(_, done)| done.is_none()) {
            match one.as_mut().poll(cx) {
                Poll::Ready(Ok(value)) => *done = Some(value),
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => pending = true,
            }
        }
        if pending {
            return Poll::Pending;
        }
        Poll::Ready(Ok(work
            .iter_mut()
            .filter_map(|(_, done)| done.take())
            .collect()))
    })
    .await
}

/// A device, and what it did so far.
struct Soaked<'a> {
    device: &'a Device,
    did: Did,
    /// How long its last whole sync took.
    took: Duration,
}

impl<'a> Soaked<'a> {
    fn new(device: &'a Device) -> Soaked<'a> {
        Soaked {
            device,
            did: Did::default(),
            took: Duration::from_millis(500),
        }
    }

    fn asked(&self) -> u64 {
        locked(&self.device.server.log).asked_by(self.device.name)
    }

    fn failure(&self, what: impl std::fmt::Display) -> Failure {
        format!("{}: {what}", self.device.name).into()
    }

    /// One edit, as an application makes it, to a row this device holds now.
    async fn edit(&mut self, numbers: &mut Numbers) -> Result<(), Failure> {
        let mut db = self.device.library.connect().await?;
        let named: Vec<(i64, String)> =
            sqlx::query_as("SELECT id, name FROM folders ORDER BY name")
                .fetch_all(&mut db)
                .await?;
        let folders: Vec<i64> = named.iter().map(|(id, _)| *id).collect();
        let gids = (self.device.library.replica())
            .gids_of(&mut db, "folders", &folders)
            .await?;
        let gids: BTreeMap<i64, String> = folders
            .iter()
            .zip(gids)
            .filter_map(|(id, gid)| Some((*id, gid.map(row_of)?)))
            .collect();
        let names: BTreeMap<i64, String> = named.into_iter().collect();
        let held: Vec<Held> =
            sqlx::query_as("SELECT id, title, body, folder, hex(file) FROM notes ORDER BY title")
                .fetch_all(&mut db)
                .await?;
        let notes: Vec<(i64, bool)> = held.iter().map(|n| (n.0, !n.4.is_empty())).collect();
        let held: BTreeMap<i64, Held> = held.into_iter().map(|note| (note.0, note)).collect();
        let mut one_of = |len: usize| (numbers.next() as usize) % len.max(1);
        let folder = folders.get(one_of(folders.len())).copied();
        let among = if one_of(2) == 0 { HOT } else { notes.len() };
        let note = notes.get(one_of(among.min(notes.len()))).copied();
        let named = notes.iter().filter(|(_, named)| *named);
        let named: Vec<i64> = named.map(|(id, _)| *id).collect();
        let with_file = named.get(one_of(named.len())).copied();
        // No two devices add notes or folders of one name, and no note's title changes.
        let made: u64 = self.did.edits.values().sum();
        let name = format!("{} {made:05}", self.device.name);
        let text = numbers.text(20);

        let title = |note: i64| held.get(&note).map(|note| note.1.clone());
        let into = folder.and_then(|id| gids.get(&id).cloned());
        let moved_to = into.clone().unwrap_or_else(|| NO_FOLDER.to_owned());
        let kind = numbers.next() % 100;
        // With the row it is of, and what it writes or, where it deletes the row, what that held.
        let (what, query, row, wrote) = match (kind, note) {
            (0..=21, _) | (_, None) => (
                "notes added",
                sqlx::query("INSERT INTO notes (title, body, folder) VALUES (?, ?, ?)")
                    .bind(name.clone())
                    .bind(text.clone())
                    .bind(folder),
                Some(name),
                Ok(vec![
                    ("body", text),
                    ("folder", moved_to),
                    ("file", String::new()),
                ]),
            ),
            (22..=47, Some((note, _))) => (
                "bodies changed",
                sqlx::query("UPDATE notes SET body = ? WHERE id = ?")
                    .bind(text.clone())
                    .bind(note),
                title(note),
                Ok(vec![("body", text)]),
            ),
            (48..=57, Some((note, _))) => (
                "notes moved",
                sqlx::query("UPDATE notes SET folder = ? WHERE id = ?")
                    .bind(folder)
                    .bind(note),
                title(note),
                Ok(vec![("folder", moved_to)]),
            ),
            (58..=66, Some((note, _))) => (
                "notes deleted",
                sqlx::query("DELETE FROM notes WHERE id = ?").bind(note),
                title(note),
                Err(held.get(&note).map_or(Vec::new(), |note| {
                    let folder = note.3.and_then(|id| gids.get(&id).cloned());
                    let folder = folder.unwrap_or_else(|| NO_FOLDER.to_owned());
                    vec![
                        ("body", note.2.clone()),
                        ("folder", folder),
                        ("file", note.4.clone()),
                    ]
                })),
            ),
            (67..=73, _) => (
                "folders added",
                sqlx::query("INSERT INTO folders (name) VALUES (?)").bind(name.clone()),
                None,
                Ok(vec![("name", name)]),
            ),
            (74..=78, _) => (
                "folders renamed",
                sqlx::query("UPDATE folders SET name = ? WHERE id = ?")
                    .bind(name.clone())
                    .bind(folder),
                into,
                Ok(vec![("name", name)]),
            ),
            (79..=83, _) => (
                FOLDERS_DELETED,
                sqlx::query("DELETE FROM folders WHERE id = ?").bind(folder),
                into,
                Err(folder
                    .and_then(|id| Some(("name", names.get(&id)?.clone())))
                    .into_iter()
                    .collect()),
            ),
            (84..=86, _) => (
                "files cleared",
                sqlx::query("UPDATE notes SET file = NULL WHERE id = ?").bind(with_file),
                with_file.and_then(title),
                Ok(vec![("file", String::new())]),
            ),
            (_, Some((note, named))) => {
                db.close().await?;
                // Mostly small, and one in five up to 200 KB.
                let most = if numbers.next().is_multiple_of(5) {
                    200_000
                } else {
                    40_000
                };
                let len = 2_000 + (numbers.next() % (most - 2_000)) as usize;
                let file = self.attach(note, numbers.bytes(len)).await?;
                let what = if named { "files replaced" } else { "files set" };
                count(&mut self.did.edits, what);
                self.did.works.push(Work {
                    at: Instant::now(),
                    device: self.device.name,
                    what,
                    row: title(note),
                    did: Deed::Wrote("file", crate::hex(&file.encode()).to_uppercase()),
                });
                return Ok(());
            }
        };
        let changed = query.execute(&mut db).await?.rows_affected();
        db.close().await?;
        if changed == 0 {
            count(&mut self.did.edits, "edits of nothing");
            return Ok(());
        }
        count(&mut self.did.edits, what);
        let (at, device) = (Instant::now(), self.device.name);
        if what == FOLDERS_DELETED {
            // SQLite clears the notes' folder, which is an edit of each.
            let inside = held.values().filter(|note| note.3 == folder);
            self.did.works.extend(inside.map(|note| Work {
                at,
                device,
                what: "folder cleared by its deletion",
                row: Some(note.1.clone()),
                did: Deed::Wrote("folder", NO_FOLDER.to_owned()),
            }));
        }
        let deeds: Vec<Deed> = match wrote {
            Ok(wrote) => wrote.into_iter().map(|(f, w)| Deed::Wrote(f, w)).collect(),
            Err(held) => vec![Deed::Deleted(held)],
        };
        self.did.works.extend(deeds.into_iter().map(|did| Work {
            at,
            device,
            what,
            row: row.clone(),
            did,
        }));
        Ok(())
    }

    async fn attach(&self, note: i64, content: Vec<u8>) -> Result<FileRef, Failure> {
        let import = async |db: &mut SqliteConnection, file: FileRef| {
            sqlx::query("UPDATE notes SET file = ? WHERE id = ?")
                .bind(file.encode())
                .bind(note)
                .execute(db)
                .await
                .map(drop)
        };
        let (library, files) = (&self.device.library, &self.device.files);
        let (file, ()) = library
            .import_attachment(files, Cursor::new(content), import)
            .await?;
        Ok(file)
    }

    /// Fails if `synced` reports anything that no honest device and server bring about.
    async fn read(&mut self, synced: &Synced, requests: u64) -> Result<(), Failure> {
        for round in &synced.rounds {
            let (report, applied) = (&round.report, &round.report.applied);
            let sound = report.blocked.is_none()
                && report.newer.is_none()
                && report.refused_total == 0
                && applied.shared.is_empty()
                && applied.too_large.is_empty()
                && applied.unsendable.is_empty()
                && !report.files.skipped
                && report.files.refused.is_none()
                && report.files.claims_refused.is_none();
            ensure!(sound, "{}: a sync reports {report:?}", self.device.name);
            let (lost, edits): (Vec<_>, Vec<_>) =
                (applied.conflicts.iter()).partition(|c| c.field == DELETED);
            self.did.conflicts += edits.len() + applied.set_conflicts.len();
            self.did.remote_won += edits.iter().filter(|c| c.remote_won).count();
            for conflict in lost {
                let lost = self.lost(conflict).await?;
                self.did.lost.push(lost);
            }
            self.did.waiting = self.did.waiting.max(applied.waiting);
            for held in &applied.held {
                let note = format!("{}: held back: {held:?}", self.device.name);
                self.did.notes.push(note);
            }
            if let Some(failed) = &report.files.failed {
                let note = format!("{}: files: {failed}", self.device.name);
                self.did.notes.push(note);
            }
        }
        let kind = match (synced.received() > 0, synced.sent() > 0) {
            (false, false) => "neither sent nor received",
            (false, true) => "only sent",
            (true, false) => "only received",
            (true, true) => "sent and received",
        };
        self.did.costs.entry(kind).or_default().push(requests);
        Ok(())
    }

    /// What a deletion took, by what its row held.
    async fn lost(&self, conflict: &Conflict) -> Result<Lost, Failure> {
        let mut db = self.device.library.connect().await?;
        let merged = self
            .device
            .library
            .replica()
            .merged(&mut db, &conflict.collection, conflict.gid)
            .await?;
        db.close().await?;
        let text = |field: &str| match merged.get(field) {
            Some(Value::Text(text)) => Some(text.clone()),
            _ => None,
        };
        let title = text("title").filter(|_| conflict.collection == "notes");
        Ok(Lost {
            device: self.device.name,
            row: title.unwrap_or_else(|| row_of(conflict.gid)),
            name: text("name"),
            conflict: conflict.clone(),
        })
    }

    /// Syncs once. `None` where that was broken off, or got no answer.
    async fn sync(&mut self, fate: Fate) -> Result<Option<Synced>, Failure> {
        let (device, before, begun) = (self.device, self.asked(), Instant::now());
        let result = match fate {
            Fate::Whole => device.sync().await,
            Fate::Dropped(after) => tokio::select! {
                biased;
                result = device.sync() => result,
                () = tokio::time::sleep(after) => {
                    count(&mut self.did.ends, "syncs dropped");
                    return Ok(None);
                }
            },
            Fate::Unanswered => {
                let (inner, lost) = (&device.server, AtomicBool::new(false));
                device.sync_over(&Losing { inner, lost }).await
            }
        };
        match result {
            Ok(synced) => {
                self.took = begun.elapsed();
                count(&mut self.did.ends, "syncs done");
                self.read(&synced, self.asked() - before).await?;
                Ok(Some(synced))
            }
            Err(SyncError::Client(error))
                if matches!(error, Error::Transport(_)) || error.is_temporary() =>
            {
                if fate == Fate::Unanswered {
                    count(&mut self.did.ends, "syncs whose append lost its answer");
                } else {
                    count(&mut self.did.ends, "syncs failed by themselves");
                    let note = format!("{}: a sync failed: {error}", device.name);
                    self.did.notes.push(note);
                }
                Ok(None)
            }
            Err(error) => {
                let mut told = error.to_string();
                let mut cause = std::error::Error::source(&error);
                while let Some(error) = cause {
                    told += &format!("; because: {error}");
                    cause = error.source();
                }
                Err(self.failure(told))
            }
        }
    }

    /// Moves the files that are due, both ways, and gives how many it moved. What the server did not
    /// have when it was asked for is due again 15 seconds later, and later each time after that:
    /// with `again` it is asked for now.
    async fn transfer(&mut self, again: bool) -> Result<usize, Failure> {
        let (device, now) = (self.device, || self.device.now());
        let (library, files, server) = (&device.library, &device.files, &device.server);
        let credentials = device.credentials().await?;
        let id = credentials.library_id();
        let mut moved = 0;
        if !library.queued_uploads_page(id, None, 1).await?.is_empty() {
            let before = self.asked();
            let report = library
                .upload(server, &credentials, files, now, FILES)
                .await;
            moved += self.moved(0, before, report)?;
        }
        let waiting = library.queued_downloads_page(id, None, usize::MAX).await?;
        let refused = |status: &FileStatus| {
            matches!(
                status,
                FileStatus::ToDownload {
                    refused: Some(_),
                    ..
                }
            )
        };
        // The queue does not say when a refused file is due, so while one waits each round looks.
        if waiting.iter().any(|(_, status)| !again || !refused(status)) {
            let before = self.asked();
            let report = library
                .download(server, &credentials, files, now, FILES)
                .await;
            moved += self.moved(1, before, report)?;
        }
        if again {
            // One that no row names any more stays in the queue until it is due, and is then dropped.
            let named = named(&device.rows().await?)?;
            let refused = waiting.iter().filter(|(_, status)| refused(status));
            for (file, _) in refused.filter(|(file, _)| named.contains(file)) {
                count(&mut self.did.ends, "files asked for again");
                library
                    .fetch(server, &credentials, files, now, *file)
                    .await?;
                // Not done until a pass finds it held.
                moved += 1;
            }
        }
        Ok(moved)
    }

    fn moved(
        &mut self,
        way: usize,
        before: u64,
        report: Result<fongo_sync_client::TransferReport, SyncError>,
    ) -> Result<usize, Failure> {
        match report {
            Ok(report) => {
                ensure!(
                    report.offered && report.stopped.is_none() && report.away == 0,
                    "{}: files ended as {report:?}",
                    self.device.name
                );
                let requests = self.asked() - before;
                let moved = &mut self.did.moved[way];
                *moved = (moved.0 + report.done as u64, moved.1 + requests);
                for _ in 0..report.parked {
                    count(&mut self.did.ends, "files not there yet");
                }
                Ok(report.done)
            }
            Err(SyncError::Client(error))
                if matches!(error, Error::Transport(_)) || error.is_temporary() =>
            {
                count(&mut self.did.ends, "transfers failed by themselves");
                let note = format!("{}: a transfer failed: {error}", self.device.name);
                self.did.notes.push(note);
                Ok(0)
            }
            Err(error) => Err(self.failure(error)),
        }
    }

    /// Edits, syncs and transfers, over and over.
    async fn soak(mut self, plan: &Plan, seed: u64) -> Result<Did, Failure> {
        let mut numbers = Numbers(seed);
        let begun = Instant::now();
        let spent = || locked(&self.device.server.log).total().requests;
        while begun.elapsed() < plan.lasts && spent() < MOST_REQUESTS {
            let rest = LEAST_MS + numbers.next() % (REST_MS - LEAST_MS);
            tokio::time::sleep(Duration::from_millis(rest)).await;
            for _ in 0..numbers.next() % 4 {
                self.edit(&mut numbers).await?;
            }
            // Anywhere in a sync as long as the last, and sometimes too late for it.
            let within = numbers.next() % 1_000;
            let fate = match numbers.next() % 100 {
                0..=11 => Fate::Dropped(self.took.mul_f64(within as f64 / 800.0)),
                12..=19 => Fate::Unanswered,
                _ => Fate::Whole,
            };
            if self.sync(fate).await?.is_some() {
                self.transfer(false).await?;
            }
        }
        Ok(self.did)
    }
}

/// Syncs the devices in turn, and moves their files, until a pass over them moves nothing and only
/// reads.
async fn quiet(devices: &[&Device], did: &mut Did) -> Result<usize, Failure> {
    let writes = || locked(&devices[0].server.log).writes();
    for pass in 1..=PASSES {
        let (before, mut moved) = (writes(), 0);
        for device in devices {
            let mut soaked = Soaked::new(device);
            match soaked.sync(Fate::Whole).await? {
                Some(synced) => moved += synced.received() + synced.sent(),
                None => moved += 1,
            }
            moved += soaked.transfer(true).await?;
            did.add(soaked.did);
        }
        if moved == 0 && writes() == before {
            return Ok(pass);
        }
    }
    Err(format!("the devices still had something to do after {PASSES} passes").into())
}

/// The files that `rows` name, each once.
fn named(rows: &Rows) -> Result<Vec<FileRef>, Failure> {
    let files = rows.notes.values().filter_map(|(_, _, file)| file.as_ref());
    let files: BTreeSet<&Vec<u8>> = files.collect();
    let files: Result<_, _> = files.iter().map(|file| FileRef::decode(file)).collect();
    Ok(files?)
}

/// Every row that is not the same on `a` and `b`, as each has it.
fn differences((a, one): (&str, &Rows), (b, other): (&str, &Rows)) -> Vec<String> {
    let mut found = Vec::new();
    for (name, held, lacks) in [(a, one, other), (b, other, one)] {
        let only = held.folders.iter().filter(|f| !lacks.folders.contains(f));
        found.extend(only.map(|folder| format!("only {name} has the folder `{folder}`")));
    }
    let titles = one.notes.keys().chain(other.notes.keys());
    let titles: BTreeSet<_> = titles.collect();
    for title in titles {
        let (x, y) = (one.notes.get(title), other.notes.get(title));
        if x != y {
            found.push(format!("the note `{title}`: {a} has {x:?}, {b} has {y:?}"));
        }
    }
    found
}

/// Fails unless each device holds the rows the first does and every file they name, and has nothing
/// standing.
async fn compare(devices: &[&Device]) -> Result<String, Failure> {
    let first = devices[0].rows().await?;
    let mut differ = Vec::new();
    for device in &devices[1..] {
        let rows = device.rows().await?;
        differ.extend(differences((devices[0].name, &first), (device.name, &rows)));
        ensure!(
            !differ.is_empty() || rows == first,
            "{}: the rows differ in a way not told",
            device.name
        );
    }
    ensure!(
        differ.is_empty(),
        "the devices differ:\n{}",
        differ.join("\n")
    );

    let (files, mut bytes) = (named(&first)?, 0);
    for device in devices {
        for file in &files {
            let held = device.held(file).await?;
            let held = held.ok_or_else(|| format!("{} lacks {file:?}", device.name))?;
            ensure!(
                FileRef::of(&held) == *file,
                "{} holds other bytes as {file:?}",
                device.name
            );
            bytes += held.len();
        }
        let found = device.library.found().await?.ok_or("no sync is recorded")?;
        ensure!(
            !found.blocked
                && !found.needs_update
                && found.waiting == Some(0)
                && found.more == Some(false)
                && found.sending_elsewhere == Some(false),
            "{}: its last sync left {found:?}",
            device.name
        );
        let id = device.credentials().await?.library_id();
        let library = &device.library;
        let up = library.queued_uploads(id).await?.len();
        let down = library.queued_downloads_page(id, None, usize::MAX).await?;
        let wanted = |(file, _): &&(FileRef, FileStatus)| files.contains(file);
        let down: Vec<_> = down.iter().filter(wanted).collect();
        ensure!(
            up == 0 && down.is_empty(),
            "{}: {up} files wait to go up, and to come down {down:?}",
            device.name
        );
        let mut db = library.connect().await?;
        let broken = sqlx::query("PRAGMA foreign_key_check")
            .fetch_all(&mut db)
            .await?;
        db.close().await?;
        ensure!(
            broken.is_empty(),
            "{}: {} rows refer to none",
            device.name,
            broken.len()
        );
    }
    // What two runs, or two devices, can be compared by.
    let digest = FileRef::of(format!("{first:?}").as_bytes()).hash.0;
    Ok(format!(
        "the same {} folders and {} notes on {} devices, SHA-256 {}; {} files on each, {} KB in all, \
         every one with its hash",
        first.folders.len(),
        first.notes.len(),
        devices.len(),
        crate::hex(&digest),
        files.len(),
        bytes / devices.len() / 1_000
    ))
}

fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let to = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy(&entry.path(), &to)?;
        } else {
            std::fs::copy(entry.path(), to)?;
        }
    }
    Ok(())
}

fn tell(did: &Did) {
    println!();
    if !did.edits.is_empty() {
        println!("edits: {}", listed(&did.edits));
    }
    println!("syncs and files: {}", listed(&did.ends));
    println!(
        "conflicts told: {}, of which the other device's edit won {}; the most rows a sync left \
         waiting: {}",
        did.conflicts, did.remote_won, did.waiting
    );
    for (what, costs) in &did.costs {
        println!(
            "requests of a sync that {what}: {} ({} syncs)",
            spread(costs),
            costs.len()
        );
    }
    for (way, (files, requests)) in ["up", "down"].iter().zip(did.moved) {
        println!("files sent {way}: {files}, in {requests} requests");
    }
    did.notes.iter().for_each(|note| println!("{note}"));
}

pub async fn scenario(phases: &mut Phases, place: &Place, plan: &Plan) -> Result<(), Failure> {
    println!(
        "{} devices, {} s, seed {}",
        plan.devices,
        plan.lasts.as_secs(),
        plan.seed
    );
    let result = run(phases, place, plan).await;
    if let (Err(_), Some(keep)) = (&result, &plan.keep) {
        copy(&place.dir, keep)?;
        println!("\nthe databases are kept in {}", keep.display());
    }
    result
}

async fn run(phases: &mut Phases, place: &Place, plan: &Plan) -> Result<(), Failure> {
    let mut devices = Vec::new();
    for name in &NAMES[..plan.devices] {
        devices.push(Device::open(name, place).await?);
    }
    let mut together: Vec<&Device> = devices.iter().collect();
    phases
        .run("A creates the library, the others join", async || {
            let library = devices[0].create().await?;
            for device in &devices[1..] {
                device.join(&devices[0]).await?;
            }
            Ok(format!("library {}", library.to_hex()))
        })
        .await?;

    let mut appends = 0;
    let (mut works, mut lost) = (Vec::new(), Vec::new());
    phases
        .run("they edit and sync", async || {
            let seeds = plan.seed..;
            let each = devices.iter().zip(seeds);
            let work = each.map(|(device, seed)| {
                // Far apart, so that no device repeats another's numbers.
                let seed = Numbers(seed).next();
                Soaked::new(device).soak(plan, seed)
            });
            let done = all(work.collect()).await?;
            let mut did = Did::default();
            for (device, one) in devices.iter().zip(done) {
                let costs: Vec<u64> = one.costs.values().flatten().copied().collect();
                println!("\n{}: requests of a sync: {}", device.name, spread(&costs));
                did.add(one);
            }
            tell(&did);
            works = did.works;
            lost = did.lost;
            let log = locked(&place.log);
            appends = log.of(APPEND).requests + log.of(APPEND_CLAIMING).requests;
            let edits: u64 = did.edits.values().sum();
            Ok(format!("{edits} edits, as told above"))
        })
        .await?;

    phases
        .run("until nothing is left to do", async || {
            let mut did = Did::default();
            let passes = quiet(&together, &mut did).await?;
            tell(&did);
            lost.extend(did.lost);
            let head = devices[0]
                .sync()
                .await?
                .last()
                .map_or(0, |report| report.head);
            let log = locked(&place.log);
            appends += log.of(APPEND).requests + log.of(APPEND_CLAIMING).requests;
            Ok(format!(
                "{passes} passes; {appends} appends made a log of {head} envelopes"
            ))
        })
        .await?;

    let late = Device::open(NAMES[NAMES.len() - 1], place).await?;
    phases
        .run("one that joins now", async || {
            late.join(&devices[0]).await?;
            let mut did = Did::default();
            let passes = quiet(&[&late], &mut did).await?;
            tell(&did);
            lost.extend(did.lost);
            Ok(format!("{passes} passes"))
        })
        .await?;
    tell_lost(&lost, &works);
    together.push(&late);
    phases
        .run("what they hold", async || compare(&together).await)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_edit_the_deletion_had_not_seen_explains_lost_work() {
        let begun = Instant::now();
        let work = |device, at: u64, did: Deed| Work {
            at: begun + Duration::from_secs(at),
            device,
            what: "edited",
            row: Some("one".to_owned()),
            did,
        };
        let wrote = |body: &str| Deed::Wrote("body", body.to_owned());
        let deleted = |body: &str| Deed::Deleted(vec![("body", body.to_owned())]);
        let lost = |device, remote_won: bool| Lost {
            device,
            row: "one".to_owned(),
            name: None,
            conflict: Conflict {
                collection: "notes".to_owned(),
                gid: Gid([1; 16]),
                key: None,
                field: DELETED.to_owned(),
                base: Some(Value::Int(0)),
                local: Value::Int(i64::from(!remote_won)),
                remote: Value::Int(i64::from(remote_won)),
                remote_won,
            },
        };
        let first = work("B", 0, wrote("old"));
        let unseen = [
            first.clone(),
            work("A", 1, wrote("new")),
            work("B", 2, deleted("old")),
        ];
        assert!(lost("A", true).explained(&unseen).is_some());
        assert!(lost("B", false).explained(&unseen).is_some());
        assert!(lost("A", false).explained(&unseen).is_none());
        assert!(lost("C", true).explained(&unseen).is_none());
        let seen = [
            first.clone(),
            work("A", 1, wrote("new")),
            work("B", 2, deleted("new")),
        ];
        assert!(lost("A", true).explained(&seen).is_none());
        assert!(lost("B", false).explained(&seen).is_none());
        // Written over by one that B had seen, it was lost to that and not to the deletion.
        let over = [
            first,
            work("A", 1, wrote("new")),
            work("C", 2, wrote("newer")),
            work("B", 3, deleted("newer")),
        ];
        assert!(lost("A", true).explained(&over).is_none());
    }

    #[test]
    fn a_row_that_is_not_the_same_on_two_devices_is_told() {
        let rows = |folder: &str, body: &str, file: Option<Vec<u8>>| Rows {
            folders: vec![folder.to_owned()],
            notes: BTreeMap::from([
                ("one".to_owned(), ("same".to_owned(), None, None)),
                (
                    "two".to_owned(),
                    (body.to_owned(), Some("in".to_owned()), file),
                ),
            ]),
        };
        let first = rows("in", "text", None);
        let told = |other: &Rows| differences(("A", &first), ("B", other)).len();
        assert_eq!(told(&rows("in", "text", None)), 0);
        assert_eq!(told(&rows("in", "other", None)), 1);
        assert_eq!(told(&rows("in", "text", Some(vec![1]))), 1);
        assert_eq!(told(&rows("on", "text", None)), 2);
        let mut fewer = rows("in", "text", None);
        fewer.notes.remove("one");
        assert_eq!(told(&fewer), 1);
    }
}
