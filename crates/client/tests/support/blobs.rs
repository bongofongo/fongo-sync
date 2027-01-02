//! What the in-memory server keeps of a library's files, and the rule by which it deletes them, as
//! the protocol states it ("Deleting files" in `fongo_sync_protocol::api`): claims recorded at
//! the position of the append that carried them or at the head, a claim floor raised when files
//! are offered again or a claim-only record is dropped, retirements void once a claim at or past
//! their `through` exists, settled positions per device, and a sweep that deletes a complete blob
//! only while files are offered, under a retirement that is not void, once every device that
//! counts has settled at or past its `through` and the wait has passed. Uploads keep their chunks
//! until the blob is deleted, or, while incomplete, until they lie idle past
//! `blob_incomplete_days`; a test may also complete a blob directly, without bytes. On dropping
//! idle claim-only records it raises the one floor, over every id, to the head, as it does when
//! files are offered again: stricter than the protocol's forgotten-claims floor, which a server
//! may raise instead to the highest claim a dropped record held, for ids that get a record anew.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use fongo_sync_client::protocol::BlobId;
use fongo_sync_client::protocol::DeviceId;
use fongo_sync_client::protocol::api::BlobInfo;

/// Seconds in a day.
pub const DAY: u64 = 86_400;

/// One retirement kept: the position it is judged at, when it arrived, and who sent it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retirement {
    pub through: u64,
    pub arrived: u64,
    pub device: DeviceId,
}

/// One blob deleted: the retirement it was deleted under, the library's head then, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deletion {
    pub id: BlobId,
    pub retirement: Retirement,
    pub head: u64,
    pub at: u64,
}

/// An upload begun: its shape, the chunks stored, and when it was last written to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blob {
    pub info: BlobInfo,
    pub chunks: BTreeMap<u64, Vec<u8>>,
    pub touched: u64,
}

/// A library's files.
#[derive(Debug, Clone, Default)]
pub struct Files {
    /// Blobs held complete.
    pub complete: BTreeSet<BlobId>,
    /// Uploads begun, complete or not; a blob completed directly has none.
    pub uploads: BTreeMap<BlobId, Blob>,
    /// Chunks whose bytes the server lost though it still lists them, as
    /// [`super::Server::lose_chunk`] has it.
    pub unreadable: BTreeSet<(BlobId, u64)>,
    /// The greatest position each id was claimed at, and the server time of that claim.
    pub claims: BTreeMap<BlobId, (u64, u64)>,
    /// Retirements that were not void when they arrived, at most four per id, earliest first.
    pub retirements: HashMap<BlobId, Vec<Retirement>>,
    /// The greatest position each device reported it has settled at.
    pub settled: HashMap<DeviceId, u64>,
    /// Every id counts as claimed at this position.
    pub floor: u64,
    pub deleted: Vec<Deletion>,
    /// Every retirement that arrived, void or not, in order.
    pub retired: Vec<(BlobId, Retirement)>,
}

impl Files {
    /// The position `id` counts as claimed at.
    pub fn claimed_at(&self, id: &BlobId) -> u64 {
        self.claims.get(id).map_or(0, |c| c.0).max(self.floor)
    }

    pub fn void(&self, id: &BlobId, retirement: &Retirement) -> bool {
        retirement.through <= self.claimed_at(id)
    }

    /// Ids the library holds a record for.
    pub fn records(&self) -> usize {
        self.claims
            .keys()
            .chain(self.complete.iter())
            .chain(self.uploads.keys())
            .collect::<BTreeSet<_>>()
            .len()
    }

    pub fn is_complete(&self, id: &BlobId) -> bool {
        self.complete.contains(id)
    }

    /// Stored bytes, complete or not.
    pub fn used(&self) -> u64 {
        self.uploads
            .values()
            .flat_map(|b| b.chunks.values())
            .map(|c| c.len() as u64)
            .sum()
    }

    /// How many of `ids` need a record they lack.
    pub fn new_records(&self, ids: &[BlobId]) -> usize {
        ids.iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|id| {
                !self.claims.contains_key(id)
                    && !self.complete.contains(id)
                    && !self.uploads.contains_key(id)
            })
            .count()
    }

    pub fn claim(&mut self, ids: &[BlobId], at: u64, now: u64) {
        for id in ids {
            let entry = self.claims.entry(*id).or_insert((0, now));
            *entry = (entry.0.max(at), now);
        }
    }

    pub fn retire(&mut self, id: BlobId, retirement: Retirement) {
        self.retired.push((id, retirement));
        if !self.complete.contains(&id) || self.void(&id, &retirement) {
            return;
        }
        let floor = self.claimed_at(&id);
        let kept = self.retirements.entry(id).or_default();
        kept.retain(|r| r.through > floor);
        if kept.len() < 4 {
            kept.push(retirement);
        }
    }

    /// Drops the claim-only records idle since before `idle_before`, raising the floor to `head`,
    /// and deletes what the rule lets it: every complete blob with a retirement that is not void,
    /// when every device of `settling` has reported at or past its `through` and the retirement
    /// arrived at or before `waited`.
    pub fn sweep(
        &mut self,
        settling: &[DeviceId],
        head: u64,
        now: u64,
        waited: u64,
        idle_before: Option<u64>,
    ) -> Vec<Deletion> {
        if let Some(idle_before) = idle_before {
            let idle: Vec<BlobId> = self
                .claims
                .iter()
                .filter(|(id, (_, at))| !self.complete.contains(id) && *at < idle_before)
                .map(|(id, _)| *id)
                .collect();
            if !idle.is_empty() {
                self.floor = self.floor.max(head);
                for id in idle {
                    self.claims.remove(&id);
                }
            }
            let complete = &self.complete;
            self.uploads
                .retain(|id, b| complete.contains(id) || b.touched >= idle_before);
        }
        let mut out = Vec::new();
        let ids: Vec<BlobId> = self.complete.iter().copied().collect();
        for id in ids {
            let Some(kept) = self.retirements.get(&id) else {
                continue;
            };
            let due = kept.iter().copied().find(|r| {
                !self.void(&id, r)
                    && r.arrived <= waited
                    && settling
                        .iter()
                        .all(|d| self.settled.get(d).copied().unwrap_or(0) >= r.through)
            });
            if let Some(retirement) = due {
                self.complete.remove(&id);
                self.uploads.remove(&id);
                self.unreadable.retain(|(of, _)| *of != id);
                self.retirements.remove(&id);
                let deletion = Deletion {
                    id,
                    retirement,
                    head,
                    at: now,
                };
                self.deleted.push(deletion);
                out.push(deletion);
            }
        }
        out
    }
}
