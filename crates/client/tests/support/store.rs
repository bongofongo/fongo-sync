//! A file store in memory. It can be told to fail its n-th operation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use fongo_sync_client::protocol::FileRef;
use fongo_sync_client::{FileReader, FileStore, StoreError};

#[derive(Default)]
pub struct Inner {
    pub held: HashMap<FileRef, Vec<u8>>,
    /// Store operations so far.
    pub ops: usize,
    /// The operation with this number fails.
    pub fail_at: Option<usize>,
    /// Bytes read through readers, for counting.
    pub read: u64,
}

#[derive(Clone, Default)]
pub struct MemStore(pub Arc<Mutex<Inner>>);

fn failed() -> StoreError {
    StoreError::new("the store failed")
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

    pub fn fail_at(&self, n: Option<usize>) {
        self.with(|s| {
            s.fail_at = n.map(|n| s.ops + n);
        });
    }

    /// Counts an operation, failing it if it is the one told to.
    fn op(&self) -> Result<(), StoreError> {
        self.with(|s| {
            s.ops += 1;
            if s.fail_at == Some(s.ops) {
                return Err(failed());
            }
            Ok(())
        })
    }
}

pub struct Reader {
    store: MemStore,
    bytes: Vec<u8>,
    at: usize,
}

impl FileReader for Reader {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, StoreError> {
        self.store.op()?;
        let n = buf.len().min(self.bytes.len() - self.at);
        buf[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        self.store.with(|s| s.read += n as u64);
        Ok(n)
    }
}

impl FileStore for MemStore {
    type Reader = Reader;

    async fn open(&self, file: &FileRef) -> Result<Option<Reader>, StoreError> {
        self.op()?;
        Ok(self.get(file).map(|bytes| Reader {
            store: self.clone(),
            bytes,
            at: 0,
        }))
    }
}
