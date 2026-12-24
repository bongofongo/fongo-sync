//! A file store in memory: files held, and partial files by content and token whose writes are
//! durable only once synced, so that a crash can drop what was not. It can be told to fail its
//! n-th operation, to answer that it cannot serve a file now, to write other bytes than it is
//! given, and to wait at a named step until a test lets it go on.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::{FileReader, FileStore, PartialFile, PartialToken, StoreError};
use tokio::sync::Notify;

/// A step a store operation stops at until released.
#[derive(Default)]
pub struct Gate {
    reached: Notify,
    release: Notify,
}

impl Gate {
    /// Waits until an operation stopped here.
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Lets the stopped operation go on.
    pub fn release(&self) {
        self.release.notify_one();
    }
}

/// Where a store operation can be made to wait, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Step {
    /// Before `accept` takes the partial file.
    Accept,
    /// After `accept` took it.
    Accepted,
    /// Before `discard` drops a partial file.
    Discard,
    /// After a read of a partial file that reached its end: the whole file was read.
    ReadToEnd,
    /// Before looking up a partial file by token.
    Partial,
    /// Before a write to a partial file.
    Write,
    /// Before the open numbered [`Inner::stop_at_open`].
    Open,
}

/// How an operation told to refuse answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// That the store cannot serve the file now.
    NotNow,
    /// A failure.
    Failed,
}

#[derive(Default)]
pub struct Inner {
    pub held: HashMap<FileRef, Vec<u8>>,
    /// Each partial file, by content and token: what a sync made durable, and what is written now.
    pub partials: HashMap<(FileRef, PartialToken), (Vec<u8>, Vec<u8>)>,
    /// Every partial file taken by `accept`, with its bytes, in order.
    pub accepted: Vec<(FileRef, Vec<u8>)>,
    /// Every call of `accept`, with its token, in order.
    pub accept_calls: Vec<(FileRef, PartialToken)>,
    /// Handles open on each partial file now.
    pub open: HashMap<(FileRef, PartialToken), usize>,
    /// Tokens written since their first still-overlapping handle opened.
    written: HashSet<(FileRef, PartialToken)>,
    /// Additional handles that wrote the same token during that time.
    pub shared_writes: usize,
    /// Successful calls to PartialFile::sync.
    pub syncs: usize,
    /// Store operations so far.
    pub ops: usize,
    /// The operation with this number fails.
    pub fail_at: Option<usize>,
    /// Opening this file fails.
    pub fail_open: Option<FileRef>,
    /// Every operation on these files answers that the store cannot serve them now.
    pub away: HashSet<FileRef>,
    /// The operation with this number answers that the store cannot serve its file now.
    pub away_at: Option<usize>,
    /// Every `discard` answers so, dropping nothing.
    pub refuse_discard: Option<Refusal>,
    /// Every file `open` was called for, in order.
    pub opened: Vec<FileRef>,
    /// The open with this number, counted from 1 in `opened`, stops at [`Step::Open`].
    pub stop_at_open: Option<usize>,
    /// The store becomes unavailable while verifying a partial file.
    pub away_on_read: bool,
    /// Cap successful reads to simulate a store returning short pieces.
    pub read_limit: Option<usize>,
    /// Return a count exceeding the supplied buffer for this file.
    pub overreport: Option<FileRef>,
    /// Every write to a partial file finds no room.
    pub full: bool,
    /// Flips the first byte of every write.
    pub write_wrong: bool,
    /// Bytes read through readers, for counting.
    pub read: u64,
    gates: HashMap<Step, Arc<Gate>>,
}

#[derive(Clone, Default)]
pub struct MemStore(pub Arc<Mutex<Inner>>);

fn failed() -> StoreError {
    StoreError::new("the store failed")
}

fn full() -> StoreError {
    StoreError::full("the store has no room")
}

fn not_now() -> StoreError {
    StoreError::not_now("the store's folder is away")
}

impl MemStore {
    pub fn new() -> MemStore {
        MemStore::default()
    }

    pub fn with<R>(&self, f: impl FnOnce(&mut Inner) -> R) -> R {
        f(&mut self.0.lock().unwrap())
    }

    pub fn put(&self, bytes: &[u8]) -> FileRef {
        let file = FileRef::of(bytes);
        self.with(|s| s.held.insert(file, bytes.to_vec()));
        file
    }

    pub fn holds(&self, file: &FileRef) -> bool {
        self.with(|s| s.held.contains_key(file))
    }

    pub fn get(&self, file: &FileRef) -> Option<Vec<u8>> {
        self.with(|s| s.held.get(file).cloned())
    }

    pub fn evict(&self, file: &FileRef) {
        self.with(|s| s.held.remove(file));
    }

    /// Drops every write to a partial file that was not synced; with `zeros`, leaves zeros in its
    /// place, as a file system that extended the file but lost the data would.
    pub fn crash(&self, zeros: bool) {
        self.with(|s| {
            for (durable, live) in s.partials.values_mut() {
                if zeros && live.len() > durable.len() {
                    let len = live.len();
                    *live = durable.clone();
                    live.resize(len, 0);
                    *durable = live.clone();
                } else {
                    *live = durable.clone();
                }
            }
        });
    }

    pub fn fail_at(&self, n: Option<usize>) {
        self.with(|s| {
            s.fail_at = n.map(|n| s.ops + n);
        });
    }

    /// Makes the `n`-th operation from now answer that the store cannot serve its file now.
    pub fn away_at(&self, n: Option<usize>) {
        self.with(|s| {
            s.away_at = n.map(|n| s.ops + n);
        });
    }

    /// Makes every operation on `file` answer that the store cannot serve it now, or no more.
    pub fn set_away(&self, file: &FileRef, away: bool) {
        self.with(|s| {
            if away {
                s.away.insert(*file);
            } else {
                s.away.remove(file);
            }
        });
    }

    /// The partial files of `file` there are, by token, with their lengths.
    pub fn partials_of(&self, file: &FileRef) -> Vec<(PartialToken, usize)> {
        self.with(|s| {
            let mut out: Vec<_> = s
                .partials
                .iter()
                .filter(|((f, _), _)| f == file)
                .map(|((_, t), (_, live))| (*t, live.len()))
                .collect();
            out.sort();
            out
        })
    }

    /// Makes the next operation at `step` wait until the gate is released.
    pub fn gate(&self, step: Step) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.with(|s| s.gates.insert(step, gate.clone()));
        gate
    }

    /// Takes back a gate no operation reached.
    pub fn ungate(&self, step: Step) {
        self.with(|s| s.gates.remove(&step));
    }

    async fn stop_at(&self, step: Step) {
        let gate = self.with(|s| s.gates.remove(&step));
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
    }

    /// Counts an operation on `file`, failing it, or answering that the store cannot serve the
    /// file now, if told to.
    fn op(&self, file: &FileRef) -> Result<(), StoreError> {
        self.with(|s| {
            s.ops += 1;
            if s.fail_at == Some(s.ops) {
                return Err(failed());
            }
            if s.away_at == Some(s.ops) || s.away.contains(file) {
                return Err(not_now());
            }
            Ok(())
        })
    }
}

pub struct Reader {
    store: MemStore,
    file: FileRef,
    bytes: Vec<u8>,
    at: usize,
}

impl FileReader for Reader {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.store.op(&self.file)?;
        let (limit, invalid) = self
            .store
            .with(|s| (s.read_limit, s.overreport == Some(self.file)));
        if invalid {
            return Ok(buf.len() + 1);
        }
        let n = buf
            .len()
            .min(self.bytes.len() - self.at)
            .min(limit.unwrap_or(usize::MAX));
        buf[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        self.store.with(|s| s.read += n as u64);
        Ok(n)
    }
}

pub struct Partial {
    store: MemStore,
    key: (FileRef, PartialToken),
    wrote: bool,
}

impl Partial {
    // A recovery reader may overlap the original writer. A second writer
    // on the same token is a failure, even if the first has since closed.
    fn note_write(&mut self) {
        if !self.wrote {
            self.wrote = true;
            self.store.with(|s| {
                if !s.written.insert(self.key) {
                    s.shared_writes += 1;
                }
            });
        }
    }

    fn live<R>(&self, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
        self.store.with(|s| {
            let (_, live) = s.partials.entry(self.key).or_default();
            f(live)
        })
    }
}

impl Drop for Partial {
    fn drop(&mut self) {
        self.store.with(|s| {
            if let Some(n) = s.open.get_mut(&self.key) {
                *n -= 1;
                if *n == 0 {
                    s.open.remove(&self.key);
                    s.written.remove(&self.key);
                }
            }
        });
    }
}

impl PartialFile for Partial {
    async fn length(&mut self) -> Result<u64, StoreError> {
        self.store.op(&self.key.0)?;
        Ok(self.live(|l| l.len() as u64))
    }

    async fn read_at(&mut self, at: u64, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.store.op(&self.key.0)?;
        if self.store.with(|s| s.away_on_read) {
            return Err(not_now());
        }
        let (limit, invalid) = self
            .store
            .with(|s| (s.read_limit, s.overreport == Some(self.key.0)));
        if invalid {
            return Ok(buf.len() + 1);
        }
        let (n, end) = self.live(|l| {
            let at = (at as usize).min(l.len());
            let n = buf.len().min(l.len() - at).min(limit.unwrap_or(usize::MAX));
            buf[..n].copy_from_slice(&l[at..at + n]);
            (n, n > 0 && at + n == l.len())
        });
        if end {
            self.store.stop_at(Step::ReadToEnd).await;
        }
        Ok(n)
    }

    async fn write_at(&mut self, at: u64, bytes: &[u8]) -> Result<(), StoreError> {
        self.store.stop_at(Step::Write).await;
        self.store.op(&self.key.0)?;
        if self.store.with(|s| s.full) {
            return Err(full());
        }
        self.note_write();
        let wrong = self.store.with(|s| s.write_wrong);
        self.live(|l| {
            let at = at as usize;
            if l.len() < at + bytes.len() {
                l.resize(at + bytes.len(), 0);
            }
            l[at..at + bytes.len()].copy_from_slice(bytes);
            if wrong && !bytes.is_empty() {
                l[at] ^= 1;
            }
        });
        Ok(())
    }

    async fn truncate(&mut self, len: u64) -> Result<(), StoreError> {
        self.store.op(&self.key.0)?;
        self.note_write();
        self.live(|l| l.truncate(len as usize));
        Ok(())
    }

    async fn sync(&mut self) -> Result<(), StoreError> {
        self.store.op(&self.key.0)?;
        self.store.with(|s| {
            let (durable, live) = s.partials.entry(self.key).or_default();
            *durable = live.clone();
            s.syncs += 1;
        });
        Ok(())
    }
}

impl FileStore for MemStore {
    type Reader = Reader;
    type Partial = Partial;

    async fn open(&self, file: &FileRef) -> Result<Option<Reader>, StoreError> {
        let stop = self.with(|s| {
            s.opened.push(*file);
            s.stop_at_open == Some(s.opened.len())
        });
        if stop {
            self.stop_at(Step::Open).await;
        }
        self.op(file)?;
        if self.with(|s| s.fail_open == Some(*file)) {
            return Err(failed());
        }
        Ok(self.get(file).map(|bytes| Reader {
            store: self.clone(),
            file: *file,
            bytes,
            at: 0,
        }))
    }

    async fn partial(&self, file: &FileRef, token: &PartialToken) -> Result<Partial, StoreError> {
        self.stop_at(Step::Partial).await;
        self.op(file)?;
        let key = (*file, *token);
        self.with(|s| {
            s.partials.entry(key).or_default();
            *s.open.entry(key).or_default() += 1;
        });
        Ok(Partial {
            store: self.clone(),
            key,
            wrote: false,
        })
    }

    async fn accept(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        self.stop_at(Step::Accept).await;
        self.op(file)?;
        self.with(|s| {
            s.accept_calls.push((*file, *token));
            match s.partials.remove(&(*file, *token)) {
                Some((_, live)) => {
                    s.accepted.push((*file, live.clone()));
                    s.held.insert(*file, live);
                    Ok(())
                }
                None if s.held.contains_key(file) => Ok(()),
                None => Err(StoreError::new("no such partial file")),
            }
        })?;
        self.stop_at(Step::Accepted).await;
        Ok(())
    }

    async fn discard(&self, file: &FileRef, token: &PartialToken) -> Result<(), StoreError> {
        self.stop_at(Step::Discard).await;
        self.op(file)?;
        match self.with(|s| s.refuse_discard) {
            Some(Refusal::NotNow) => return Err(not_now()),
            Some(Refusal::Failed) => return Err(failed()),
            None => {}
        }
        self.with(|s| s.partials.remove(&(*file, *token)));
        Ok(())
    }
}
