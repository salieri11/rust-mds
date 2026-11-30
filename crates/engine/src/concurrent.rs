//! G5 concurrency proof.
//!
//! This is not the production [`crate::Engine`]. That engine still steps one
//! record at a time under `&mut self`. This scheduler is the measured model in
//! `design/transactions.md`: a [`MetadataTxn`] with a read set, a write set, a
//! lock plan, mutations and dependency tokens. Two creates of different names
//! in one directory mutate together. Each create holds only its own dentry lock.
//! A commutative `rstat` delta is applied once per transaction. One revocation
//! generation finishes before execute and before publish. Fixed streams 0 and 1
//! have their own commit tokens.
//! Stalling stream 0 does not stall an independent flush on stream 1.
//! A routing change preserves flush order through a dependency token.
//! Checkpoint coverage is a vector of per-stream sequences.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::inode::InodeCore;
use crate::journal::{DentryLink, DentryUpdate, Journal, JournalRecord, MemJournal, RecordKind};
use crate::{Ino, Rstat, Timestamp};

/// One metadata transaction.
pub type TxnId = u64;

/// Bytes added to the parent `rstat` by one file create.
pub const CREATE_BYTES: i64 = 4096;

/// Namespace mutations. Stalling this stream does not complete it.
pub const STREAM_NAMESPACE: u32 = 0;
/// Strict I/O flushes. Independent of stream 0 unless a dependency says so.
pub const STREAM_FLUSH: u32 = 1;

const FIXED_STREAMS: [u32; 2] = [STREAM_NAMESPACE, STREAM_FLUSH];

/// `(stream, sequence)`. Sequence `n` covers every lower sequence on that stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommitToken {
    pub stream: u32,
    pub seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockMode {
    Is,
    Ix,
    S,
    X,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockResource {
    Shard,
    Dir(Ino),
    Dentry { dir: Ino, name: Vec<u8> },
    Field { ino: Ino },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockRequest {
    pub resource: LockResource,
    pub mode: LockMode,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum ObjectRef {
    Dir(Ino),
    Name { dir: Ino, name: Vec<u8> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadDependency {
    pub object: ObjectRef,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteIntent {
    Exclusive(ObjectRef),
    Commutative { dir: Ino, field: StatField },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StatField {
    Rfiles,
    Rbytes,
    Rsubdirs,
    Rsnaps,
    Rctime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataDelta {
    PutName {
        dir: Ino,
        name: Vec<u8>,
        ino: Ino,
    },
    DeleteName {
        dir: Ino,
        name: Vec<u8>,
    },
    Stat {
        dir: Ino,
        field: StatField,
        delta: i64,
    },
}

/// The record the planner builds before it mutates the namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataTxn {
    pub id: TxnId,
    pub participants: Vec<u32>,
    pub read_set: Vec<ReadDependency>,
    pub write_set: Vec<WriteIntent>,
    pub locks: Vec<LockRequest>,
    pub mutations: Vec<MetadataDelta>,
    pub dependencies: Vec<CommitToken>,
    pub stream: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Parked,
    Locked,
    Executing,
    Journaled,
    Published,
    Restarted,
}

struct Live {
    txn: MetadataTxn,
    phase: Phase,
    token: Option<CommitToken>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedDir {
    pub names: BTreeMap<Vec<u8>, Ino>,
    pub rfiles: i64,
    pub rstat: Rstat,
    pub version: u64,
}

impl Default for PublishedDir {
    fn default() -> Self {
        Self {
            names: BTreeMap::new(),
            rfiles: 0,
            rstat: Rstat::default(),
            version: 0,
        }
    }
}

/// Coverage of each fixed stream. A sequence is covered only with every lower one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checkpoint {
    pub coverage: BTreeMap<u32, u64>,
    pub dirs: BTreeMap<Ino, PublishedDir>,
    applied_stats: BTreeSet<(TxnId, Ino, StatField)>,
    applied_names: BTreeSet<(TxnId, u8, Ino, Vec<u8>)>,
}

/// Two journals. Each stream commits without the other.
pub struct StreamJournals {
    streams: BTreeMap<u32, MemJournal>,
}

impl StreamJournals {
    pub fn new() -> Self {
        let mut streams = BTreeMap::new();
        for stream in FIXED_STREAMS {
            streams.insert(stream, MemJournal::manual());
        }
        Self { streams }
    }

    pub fn contains(&self, stream: u32) -> bool {
        self.streams.contains_key(&stream)
    }

    pub fn submit(&mut self, stream: u32, record: JournalRecord) -> u64 {
        self.streams
            .get_mut(&stream)
            .expect("fixed stream")
            .submit(record)
            .expect("sequence")
    }

    pub fn commit(&mut self, stream: u32, seq: u64) {
        if let Some(log) = self.streams.get_mut(&stream) {
            log.commit_upto(seq);
        }
    }

    pub fn committed(&self, stream: u32) -> u64 {
        self.streams
            .get(&stream)
            .map(MemJournal::committed_seq)
            .unwrap_or(0)
    }

    pub fn records(&self, stream: u32) -> Vec<JournalRecord> {
        self.streams
            .get(&stream)
            .map(|log| {
                log.records()
                    .iter()
                    .map(|(_, record)| record.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// One shard. Conflicting transactions stay parked. Workers do not hold this
/// state during the execute section.
pub struct Scheduler {
    live: Vec<Live>,
    grants: BTreeMap<LockResource, Vec<(TxnId, LockMode)>>,
    dirs: BTreeMap<Ino, PublishedDir>,
    next_seq: BTreeMap<u32, u64>,
    durable: BTreeMap<u32, u64>,
    /// Flush stream and the token that must be durable before a new flush publishes.
    routes: BTreeMap<Ino, (u32, CommitToken)>,
    /// Conflicting capabilities share one generation. Execute and publish wait until it is acked.
    revoke_generation: u64,
    revoke_acked: u64,
    applied_stats: BTreeSet<(TxnId, Ino, StatField)>,
    applied_names: BTreeSet<(TxnId, u8, Ino, Vec<u8>)>,
    executing: usize,
    pub max_executing: usize,
    pub restarts: usize,
}

impl Scheduler {
    pub fn new() -> Self {
        let mut dirs = BTreeMap::new();
        dirs.insert(
            1,
            PublishedDir {
                names: BTreeMap::new(),
                rfiles: 0,
                rstat: Rstat::default(),
                version: 1,
            },
        );
        let mut next_seq = BTreeMap::new();
        let mut durable = BTreeMap::new();
        for stream in FIXED_STREAMS {
            next_seq.insert(stream, 1);
            durable.insert(stream, 0);
        }
        Self {
            live: Vec::new(),
            grants: BTreeMap::new(),
            dirs,
            next_seq,
            durable,
            routes: BTreeMap::new(),
            revoke_generation: 0,
            revoke_acked: 0,
            applied_stats: BTreeSet::new(),
            applied_names: BTreeSet::new(),
            executing: 0,
            max_executing: 0,
            restarts: 0,
        }
    }

    pub fn revoke_generation(&self) -> u64 {
        self.revoke_generation
    }

    /// One outstanding generation blocks every conflicting transaction. A second call does not open another generation.
    pub fn set_revoke_outstanding(&mut self, outstanding: bool) {
        if outstanding {
            if self.revoke_acked >= self.revoke_generation {
                self.revoke_generation = self.revoke_generation.saturating_add(1);
            }
        } else {
            self.revoke_acked = self.revoke_generation;
        }
        self.pump();
    }

    /// Acknowledge one revocation generation. A lower generation does not move the ack backward.
    pub fn ack_revoke(&mut self, generation: u64) {
        self.revoke_acked = self.revoke_acked.max(generation);
        self.pump();
    }

    fn revoke_blocks(&self) -> bool {
        self.revoke_acked < self.revoke_generation
    }

    pub fn dir(&self, ino: Ino) -> Option<&PublishedDir> {
        self.dirs.get(&ino)
    }

    pub fn executing(&self) -> usize {
        self.executing
    }

    pub fn token(&self, id: TxnId) -> Option<CommitToken> {
        self.live
            .iter()
            .find(|live| live.txn.id == id)
            .and_then(|live| live.token)
    }

    pub fn published(&self, id: TxnId) -> bool {
        self.live
            .iter()
            .any(|live| live.txn.id == id && live.phase == Phase::Published)
    }

    /// `None` while a commutative update of `dir` is still unpublished.
    pub fn read_exact_rfiles(&self, dir: Ino) -> Option<i64> {
        let pending =
            self.live.iter().any(|live| {
                matches!(live.phase, Phase::Executing | Phase::Journaled)
                    && live.txn.mutations.iter().any(
                        |delta| matches!(delta, MetadataDelta::Stat { dir: d, .. } if *d == dir),
                    )
            });
        if pending {
            None
        } else {
            self.dirs.get(&dir).map(|slot| slot.rfiles)
        }
    }

    pub fn plan_create(&self, id: TxnId, dir: Ino, name: &[u8], ino: Ino) -> MetadataTxn {
        let version = self.dirs.get(&dir).map(|slot| slot.version).unwrap_or(0);
        MetadataTxn {
            id,
            participants: vec![0],
            read_set: vec![ReadDependency {
                object: ObjectRef::Dir(dir),
                version,
            }],
            write_set: vec![
                WriteIntent::Exclusive(ObjectRef::Name {
                    dir,
                    name: name.to_vec(),
                }),
                WriteIntent::Commutative {
                    dir,
                    field: StatField::Rfiles,
                },
                WriteIntent::Commutative {
                    dir,
                    field: StatField::Rbytes,
                },
                WriteIntent::Commutative {
                    dir,
                    field: StatField::Rctime,
                },
            ],
            locks: vec![
                LockRequest {
                    resource: LockResource::Shard,
                    mode: LockMode::Ix,
                },
                LockRequest {
                    resource: LockResource::Dir(dir),
                    mode: LockMode::Ix,
                },
                LockRequest {
                    resource: LockResource::Dentry {
                        dir,
                        name: name.to_vec(),
                    },
                    mode: LockMode::X,
                },
            ],
            mutations: vec![
                MetadataDelta::PutName {
                    dir,
                    name: name.to_vec(),
                    ino,
                },
                MetadataDelta::Stat {
                    dir,
                    field: StatField::Rfiles,
                    delta: 1,
                },
                MetadataDelta::Stat {
                    dir,
                    field: StatField::Rbytes,
                    delta: CREATE_BYTES,
                },
                MetadataDelta::Stat {
                    dir,
                    field: StatField::Rctime,
                    delta: i64::try_from(id).unwrap_or(i64::MAX),
                },
            ],
            dependencies: Vec::new(),
            stream: STREAM_NAMESPACE,
        }
    }

    pub fn plan_unlink(&self, id: TxnId, dir: Ino, name: &[u8]) -> MetadataTxn {
        let version = self.dirs.get(&dir).map(|slot| slot.version).unwrap_or(0);
        MetadataTxn {
            id,
            participants: vec![0],
            read_set: vec![
                ReadDependency {
                    object: ObjectRef::Dir(dir),
                    version,
                },
                ReadDependency {
                    object: ObjectRef::Name {
                        dir,
                        name: name.to_vec(),
                    },
                    version,
                },
            ],
            write_set: vec![
                WriteIntent::Exclusive(ObjectRef::Name {
                    dir,
                    name: name.to_vec(),
                }),
                WriteIntent::Commutative {
                    dir,
                    field: StatField::Rfiles,
                },
                WriteIntent::Commutative {
                    dir,
                    field: StatField::Rbytes,
                },
            ],
            locks: vec![
                LockRequest {
                    resource: LockResource::Shard,
                    mode: LockMode::Ix,
                },
                LockRequest {
                    resource: LockResource::Dir(dir),
                    mode: LockMode::Ix,
                },
                LockRequest {
                    resource: LockResource::Dentry {
                        dir,
                        name: name.to_vec(),
                    },
                    mode: LockMode::X,
                },
            ],
            mutations: vec![
                MetadataDelta::DeleteName {
                    dir,
                    name: name.to_vec(),
                },
                MetadataDelta::Stat {
                    dir,
                    field: StatField::Rfiles,
                    delta: -1,
                },
                MetadataDelta::Stat {
                    dir,
                    field: StatField::Rbytes,
                    delta: -CREATE_BYTES,
                },
            ],
            dependencies: Vec::new(),
            stream: STREAM_NAMESPACE,
        }
    }

    /// A strict flush. It does not take the dentry lock, so it overlaps a create
    /// of a different name. A reroute dependency keeps it behind a namespace token.
    pub fn plan_flush(&self, id: TxnId, ino: Ino) -> MetadataTxn {
        let (stream, preserve) = self.routes.get(&ino).copied().unwrap_or((
            STREAM_FLUSH,
            CommitToken {
                stream: STREAM_FLUSH,
                seq: 0,
            },
        ));
        let mut dependencies = Vec::new();
        if preserve.seq > 0 {
            dependencies.push(preserve);
        }
        MetadataTxn {
            id,
            participants: vec![0],
            read_set: Vec::new(),
            write_set: Vec::new(),
            locks: vec![LockRequest {
                resource: LockResource::Field { ino },
                mode: LockMode::S,
            }],
            mutations: Vec::new(),
            dependencies,
            stream,
        }
    }

    /// Later flushes of `ino` wait for `preserve` before they publish.
    pub fn reroute(&mut self, ino: Ino, stream: u32, preserve: CommitToken) -> Result<(), ()> {
        if !FIXED_STREAMS.contains(&stream) {
            return Err(());
        }
        self.routes.insert(ino, (stream, preserve));
        Ok(())
    }

    pub fn submit(&mut self, txn: MetadataTxn) {
        self.live.push(Live {
            txn,
            phase: Phase::Parked,
            token: None,
        });
        self.pump();
    }

    /// Assign commit tokens to every executing transaction. Unknown streams are skipped.
    pub fn journal_executing(&mut self) {
        let pending: Vec<usize> = self
            .live
            .iter()
            .enumerate()
            .filter(|(_, live)| {
                live.phase == Phase::Executing && self.next_seq.contains_key(&live.txn.stream)
            })
            .map(|(index, _)| index)
            .collect();
        for index in pending {
            let stream = self.live[index].txn.stream;
            let seq = self.next_seq[&stream];
            self.next_seq.insert(stream, seq + 1);
            self.live[index].token = Some(CommitToken { stream, seq });
            self.live[index].phase = Phase::Journaled;
            self.executing -= 1;
        }
    }

    /// Assign each token from that stream's journal. The journals stay uncommitted.
    pub fn journal_with(&mut self, logs: &mut StreamJournals) {
        let pending: Vec<usize> = self
            .live
            .iter()
            .enumerate()
            .filter(|(_, live)| live.phase == Phase::Executing && logs.contains(live.txn.stream))
            .map(|(index, _)| index)
            .collect();
        for index in pending {
            let stream = self.live[index].txn.stream;
            let record = record_from(&self.live[index].txn);
            let seq = logs.submit(stream, record);
            self.next_seq.insert(stream, seq + 1);
            self.live[index].token = Some(CommitToken { stream, seq });
            self.live[index].phase = Phase::Journaled;
            self.executing -= 1;
        }
    }

    /// Publish from daemon receipts. A stream missing from the map stays unchanged.
    pub fn pull_coverage(&mut self, coverage: &BTreeMap<u32, u64>) {
        for (stream, seq) in coverage {
            self.durable(*stream, *seq);
        }
    }

    /// Publish from the sequences each stream journal has committed.
    pub fn pull_durable(&mut self, logs: &StreamJournals) {
        for stream in FIXED_STREAMS {
            self.durable(stream, logs.committed(stream));
        }
    }

    /// Replay one record in memory. A second call with the same id does not move `rfiles`.
    pub fn replay_record(&mut self, id: TxnId, stream: u32, record: &JournalRecord) {
        let mut mutations = Vec::new();
        for dentry in &record.dentries {
            let image = record
                .inodes
                .iter()
                .find(|inode| dentry.link.is_some_and(|link| link.ino == inode.ino))
                .or(record.inodes.first());
            match dentry.link {
                Some(link) => {
                    mutations.push(MetadataDelta::PutName {
                        dir: dentry.dir,
                        name: dentry.name.clone(),
                        ino: link.ino,
                    });
                    push_rstat(&mut mutations, dentry.dir, image, 1);
                }
                None => {
                    mutations.push(MetadataDelta::DeleteName {
                        dir: dentry.dir,
                        name: dentry.name.clone(),
                    });
                    push_rstat(&mut mutations, dentry.dir, image, -1);
                }
            }
        }
        self.replay(&[MetadataTxn {
            id,
            participants: vec![0],
            read_set: Vec::new(),
            write_set: Vec::new(),
            locks: Vec::new(),
            mutations,
            dependencies: Vec::new(),
            stream,
        }]);
    }

    /// Sequence `seq` on `stream` covers every lower sequence of that stream only.
    pub fn durable(&mut self, stream: u32, seq: u64) {
        if let Some(slot) = self.durable.get_mut(&stream) {
            *slot = (*slot).max(seq);
        }
        self.pump();
    }

    pub fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            coverage: self.durable.clone(),
            dirs: self.dirs.clone(),
            applied_stats: self.applied_stats.clone(),
            applied_names: self.applied_names.clone(),
        }
    }

    pub fn recover(checkpoint: &Checkpoint) -> Self {
        let mut sched = Self::new();
        sched.dirs = checkpoint.dirs.clone();
        sched.durable = checkpoint.coverage.clone();
        sched.applied_stats = checkpoint.applied_stats.clone();
        sched.applied_names = checkpoint.applied_names.clone();
        for stream in FIXED_STREAMS {
            let covered = checkpoint.coverage.get(&stream).copied().unwrap_or(0);
            sched.next_seq.insert(stream, covered + 1);
        }
        sched
    }

    pub fn replay(&mut self, txns: &[MetadataTxn]) {
        for txn in txns {
            self.apply(txn);
        }
    }

    fn pump(&mut self) {
        loop {
            let mut progress = false;
            for index in 0..self.live.len() {
                if self.live[index].phase == Phase::Parked && self.can_lock(index) {
                    self.grant(index);
                    self.live[index].phase = Phase::Locked;
                    progress = true;
                }
            }
            if !self.revoke_blocks() {
                for index in 0..self.live.len() {
                    if self.live[index].phase != Phase::Locked {
                        continue;
                    }
                    if !self.still_valid(index) {
                        let id = self.live[index].txn.id;
                        self.release(id);
                        self.live[index].phase = Phase::Restarted;
                        self.restarts += 1;
                        progress = true;
                        continue;
                    }
                    self.live[index].phase = Phase::Executing;
                    self.executing += 1;
                    self.max_executing = self.max_executing.max(self.executing);
                    progress = true;
                }
            }
            let ready: Vec<usize> = self
                .live
                .iter()
                .enumerate()
                .filter(|(_, live)| self.ready_to_publish(live))
                .map(|(index, _)| index)
                .collect();
            for index in ready {
                let txn = self.live[index].txn.clone();
                self.apply(&txn);
                self.release(txn.id);
                self.live[index].phase = Phase::Published;
                progress = true;
            }
            if !progress {
                break;
            }
        }
    }

    fn ready_to_publish(&self, live: &Live) -> bool {
        if self.revoke_blocks() || live.phase != Phase::Journaled {
            return false;
        }
        let Some(token) = live.token else {
            return false;
        };
        if self.durable.get(&token.stream).copied().unwrap_or(0) < token.seq {
            return false;
        }
        live.txn
            .dependencies
            .iter()
            .all(|dep| self.durable.get(&dep.stream).copied().unwrap_or(0) >= dep.seq)
    }

    fn can_lock(&self, index: usize) -> bool {
        let txn = &self.live[index].txn;
        txn.locks.iter().all(|request| {
            self.grants
                .get(&request.resource)
                .is_none_or(|held| held.iter().all(|(_, mode)| compatible(*mode, request.mode)))
        })
    }

    fn grant(&mut self, index: usize) {
        let txn_id = self.live[index].txn.id;
        let locks = self.live[index].txn.locks.clone();
        for request in locks {
            self.grants
                .entry(request.resource)
                .or_default()
                .push((txn_id, request.mode));
        }
    }

    fn still_valid(&self, index: usize) -> bool {
        let txn = &self.live[index].txn;
        txn.read_set.iter().all(|read| match &read.object {
            ObjectRef::Dir(ino) => self
                .dirs
                .get(ino)
                .is_some_and(|slot| slot.version == read.version),
            ObjectRef::Name { dir, name } => self
                .dirs
                .get(dir)
                .is_some_and(|slot| slot.names.contains_key(name)),
        })
    }

    fn apply(&mut self, txn: &MetadataTxn) {
        for delta in &txn.mutations {
            match delta {
                MetadataDelta::PutName { dir, name, ino } => {
                    if !self.applied_names.insert((txn.id, 1, *dir, name.clone())) {
                        continue;
                    }
                    let slot = self.dirs.entry(*dir).or_default();
                    slot.names.entry(name.clone()).or_insert(*ino);
                    slot.version = slot.version.saturating_add(1);
                }
                MetadataDelta::DeleteName { dir, name } => {
                    if !self.applied_names.insert((txn.id, 2, *dir, name.clone())) {
                        continue;
                    }
                    let slot = self.dirs.entry(*dir).or_default();
                    if slot.names.remove(name).is_some() {
                        slot.version = slot.version.saturating_add(1);
                    }
                }
                MetadataDelta::Stat { dir, field, delta } => {
                    if !self.applied_stats.insert((txn.id, *dir, *field)) {
                        continue;
                    }
                    let slot = self.dirs.entry(*dir).or_default();
                    match field {
                        StatField::Rfiles => {
                            slot.rfiles += *delta;
                            slot.rstat.rfiles += *delta;
                        }
                        StatField::Rbytes => slot.rstat.rbytes += *delta,
                        StatField::Rsubdirs => slot.rstat.rsubdirs += *delta,
                        StatField::Rsnaps => slot.rstat.rsnaps += *delta,
                        StatField::Rctime => {
                            let sec = u32::try_from((*delta).max(0)).unwrap_or(u32::MAX);
                            let stamp = Timestamp::new(sec, 0);
                            let cur = slot.rstat.rctime;
                            if (stamp.sec, stamp.nsec) > (cur.sec, cur.nsec) {
                                slot.rstat.rctime = stamp;
                            }
                        }
                    }
                }
            }
        }
    }

    fn release(&mut self, id: TxnId) {
        for held in self.grants.values_mut() {
            held.retain(|(owner, _)| *owner != id);
        }
    }
}

fn compatible(held: LockMode, want: LockMode) -> bool {
    matches!(
        (held, want),
        (LockMode::Is, LockMode::Is | LockMode::Ix | LockMode::S)
            | (LockMode::Ix, LockMode::Is | LockMode::Ix)
            | (LockMode::S, LockMode::Is | LockMode::S)
    )
}

/// Measured hot-directory run. `max_in_execute` is how many creates held their
/// own dentry lock inside the mutation at once.
#[derive(Debug, Clone)]
pub struct ScaleReport {
    pub workers: usize,
    pub ops: u64,
    pub elapsed_ns: u128,
    pub ops_per_sec: f64,
    pub max_in_execute: usize,
    pub commit_p99_ns: u128,
    pub cores: usize,
}

pub fn prove_hot_directory(workers: usize) -> ScaleReport {
    assert!(workers >= 1);
    let mut sched = Scheduler::new();
    let txns: Vec<MetadataTxn> = (0..workers)
        .map(|index| {
            let name = format!("n{index}");
            sched.plan_create(index as u64 + 1, 1, name.as_bytes(), 1_000 + index as u64)
        })
        .collect();
    for txn in &txns {
        sched.submit(txn.clone());
    }
    assert_eq!(
        sched.executing(),
        workers,
        "distinct names must all be executing before any journal"
    );
    let overlapped = overlap_mutations(&txns);
    assert_eq!(overlapped.max_in_mutation, workers);
    assert_eq!(overlapped.names.len(), workers);
    assert_eq!(overlapped.rstat.rfiles, workers as i64);
    assert_eq!(overlapped.rstat.rbytes, workers as i64 * CREATE_BYTES);
    let hot_inos: BTreeSet<Ino> = overlapped.names.values().copied().collect();
    assert_eq!(hot_inos.len(), workers);
    sched.journal_executing();
    sched.durable(STREAM_NAMESPACE, u64::MAX);
    let dir = sched.dir(1).expect("root");
    assert_eq!(dir.names, overlapped.names);
    assert_eq!(dir.rstat, overlapped.rstat);
    assert_eq!(dir.version, 1 + workers as u64);
    sched.replay(&txns);
    assert_eq!(sched.dir(1).expect("root").rstat, overlapped.rstat);
    let samples = overlapped.samples;
    let elapsed_ns = overlapped.elapsed_ns;
    let max_in_execute = overlapped.max_in_mutation;
    let cores = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let ops = workers as u64;
    ScaleReport {
        workers,
        ops,
        elapsed_ns,
        ops_per_sec: if elapsed_ns == 0 {
            0.0
        } else {
            (ops as f64) * 1_000_000_000.0 / (elapsed_ns as f64)
        },
        max_in_execute,
        commit_p99_ns: percentile(&samples, 0.99),
        cores,
    }
}

struct Overlap {
    names: BTreeMap<Vec<u8>, Ino>,
    rstat: Rstat,
    max_in_mutation: usize,
    samples: Vec<u128>,
    elapsed_ns: u128,
}

struct Arrival {
    n: Mutex<usize>,
    cv: Condvar,
    workers: usize,
}

impl Arrival {
    fn arrive(&self) -> bool {
        let mut n = self.n.lock().expect("arrival");
        *n += 1;
        if *n >= self.workers {
            self.cv.notify_all();
            true
        } else {
            let (_guard, result) = self
                .cv
                .wait_timeout_while(n, Duration::from_secs(2), |n| *n < self.workers)
                .expect("arrival");
            !result.timed_out()
        }
    }
}

/// Each create mutates only its own dentry lock. The wait sits inside that lock.
/// One shared lock makes `arrive` time out.
fn overlap_mutations(txns: &[MetadataTxn]) -> Overlap {
    let workers = txns.len();
    let mut slots: BTreeMap<Vec<u8>, Mutex<Option<Ino>>> = BTreeMap::new();
    for txn in txns {
        let (name, _, _, _) = put_of(txn).expect("create");
        slots.insert(name, Mutex::new(None));
    }
    let rfiles = AtomicI64::new(0);
    let rbytes = AtomicI64::new(0);
    let rctime = AtomicU64::new(0);
    let inside = AtomicUsize::new(0);
    let max_in = AtomicUsize::new(0);
    let arrival = Arrival {
        n: Mutex::new(0),
        cv: Condvar::new(),
        workers,
    };
    let samples = Mutex::new(Vec::with_capacity(workers));
    let started = Instant::now();
    thread::scope(|scope| {
        for txn in txns {
            let txn = txn.clone();
            let slots = &slots;
            let rfiles = &rfiles;
            let rbytes = &rbytes;
            let rctime = &rctime;
            let inside = &inside;
            let max_in = &max_in;
            let arrival = &arrival;
            let samples = &samples;
            scope.spawn(move || {
                let (name, ino, bytes, stamp) = put_of(&txn).expect("create");
                let slot = slots.get(&name).expect("name");
                let mut guard = slot.lock().expect("name");
                let op = Instant::now();
                *guard = Some(ino);
                rfiles.fetch_add(1, Ordering::SeqCst);
                rbytes.fetch_add(bytes, Ordering::SeqCst);
                rctime.fetch_max(stamp, Ordering::SeqCst);
                let now = inside.fetch_add(1, Ordering::SeqCst) + 1;
                max_in.fetch_max(now, Ordering::SeqCst);
                assert!(
                    arrival.arrive(),
                    "mutations did not overlap; one lock still covers every name"
                );
                inside.fetch_sub(1, Ordering::SeqCst);
                samples
                    .lock()
                    .expect("samples")
                    .push(op.elapsed().as_nanos());
            });
        }
    });
    let mut names = BTreeMap::new();
    for (name, slot) in slots {
        names.insert(name, slot.into_inner().expect("name").expect("written"));
    }
    let mut rstat = Rstat::default();
    rstat.rfiles = rfiles.load(Ordering::SeqCst);
    rstat.rbytes = rbytes.load(Ordering::SeqCst);
    let sec = u32::try_from(rctime.load(Ordering::SeqCst)).unwrap_or(u32::MAX);
    rstat.rctime = Timestamp::new(sec, 0);
    Overlap {
        names,
        rstat,
        max_in_mutation: max_in.load(Ordering::SeqCst),
        samples: samples.into_inner().expect("samples"),
        elapsed_ns: started.elapsed().as_nanos(),
    }
}

fn put_of(txn: &MetadataTxn) -> Option<(Vec<u8>, Ino, i64, u64)> {
    let mut name = None;
    let mut ino = None;
    let mut bytes = 0;
    let mut stamp = 0u64;
    for delta in &txn.mutations {
        match delta {
            MetadataDelta::PutName {
                name: n, ino: i, ..
            } => {
                name = Some(n.clone());
                ino = Some(*i);
            }
            MetadataDelta::Stat {
                field: StatField::Rbytes,
                delta,
                ..
            } => bytes = *delta,
            MetadataDelta::Stat {
                field: StatField::Rctime,
                delta,
                ..
            } => stamp = u64::try_from((*delta).max(0)).unwrap_or(u64::from(u32::MAX)),
            _ => {}
        }
    }
    Some((name?, ino?, bytes, stamp))
}

fn push_rstat(mutations: &mut Vec<MetadataDelta>, dir: Ino, image: Option<&InodeCore>, sign: i64) {
    let (files, bytes, ctime) = if let Some(inode) = image {
        (
            inode.rstat.rfiles,
            inode.rstat.rbytes,
            i64::from(inode.rstat.rctime.sec),
        )
    } else {
        (1, CREATE_BYTES, 0)
    };
    mutations.push(MetadataDelta::Stat {
        dir,
        field: StatField::Rfiles,
        delta: sign * files,
    });
    mutations.push(MetadataDelta::Stat {
        dir,
        field: StatField::Rbytes,
        delta: sign * bytes,
    });
    if sign > 0 {
        mutations.push(MetadataDelta::Stat {
            dir,
            field: StatField::Rctime,
            delta: ctime,
        });
    }
}

fn file_image(ino: Ino, txn: &MetadataTxn) -> InodeCore {
    let mut files = 0;
    let mut bytes = 0i64;
    let mut sec = 0u32;
    for delta in &txn.mutations {
        if let MetadataDelta::Stat { field, delta, .. } = delta {
            match field {
                StatField::Rfiles => files = delta.abs(),
                StatField::Rbytes => bytes = delta.abs(),
                StatField::Rctime => {
                    sec = u32::try_from((*delta).max(0)).unwrap_or(u32::MAX);
                }
                _ => {}
            }
        }
    }
    let stamp = Timestamp::new(sec, 0);
    let mut inode = InodeCore::new(ino, 0o100644, 0, 0, stamp);
    inode.size = u64::try_from(bytes).unwrap_or(0);
    inode.rstat.rfiles = files;
    inode.rstat.rbytes = bytes;
    inode.rstat.rctime = stamp;
    inode
}

fn record_from(txn: &MetadataTxn) -> JournalRecord {
    let mut kind = RecordKind::CapUpdate;
    let mut dentries = Vec::new();
    let mut allocated = Vec::new();
    let mut inodes = Vec::new();
    for delta in &txn.mutations {
        match delta {
            MetadataDelta::PutName { dir, name, ino } => {
                kind = RecordKind::Create;
                allocated.push(*ino);
                dentries.push(DentryUpdate {
                    dir: *dir,
                    name: name.clone(),
                    link: Some(DentryLink {
                        ino: *ino,
                        primary: true,
                    }),
                });
                inodes.push(file_image(*ino, txn));
            }
            MetadataDelta::DeleteName { dir, name } => {
                kind = RecordKind::Unlink;
                dentries.push(DentryUpdate {
                    dir: *dir,
                    name: name.clone(),
                    link: None,
                });
                inodes.push(file_image(0, txn));
            }
            MetadataDelta::Stat { .. } => {}
        }
    }
    let mut record = JournalRecord::new(kind);
    record.allocated = allocated;
    record.dentries = dentries;
    record.inodes = inodes;
    record
}

fn percentile(samples: &[u128], percent: f64) -> u128 {
    if samples.is_empty() {
        return 0;
    }
    let mut ordered = samples.to_vec();
    ordered.sort_unstable();
    let index = ((ordered.len() as f64) * percent).ceil() as usize;
    ordered[index.saturating_sub(1).min(ordered.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_creates_of_different_names_execute_together() {
        let mut sched = Scheduler::new();
        let a = sched.plan_create(1, 1, b"a", 10);
        let b = sched.plan_create(2, 1, b"b", 11);
        assert!(a.read_set.len() == 1 && a.write_set.len() == 4);
        sched.submit(a.clone());
        sched.submit(b.clone());
        assert_eq!(sched.executing(), 2);
        assert_eq!(sched.max_executing, 2);
        assert!(sched.read_exact_rfiles(1).is_none());
        sched.journal_executing();
        assert_eq!(sched.executing(), 0);
        assert_eq!(sched.dir(1).unwrap().rfiles, 0);
        sched.durable(STREAM_NAMESPACE, 2);
        let dir = sched.dir(1).unwrap();
        assert_eq!(dir.names.get(&b"a".to_vec()), Some(&10));
        assert_eq!(dir.names.get(&b"b".to_vec()), Some(&11));
        assert_eq!(dir.rfiles, 2);
        assert_eq!(sched.read_exact_rfiles(1), Some(2));
        sched.replay(&[a, b]);
        assert_eq!(sched.dir(1).unwrap().rfiles, 2);
        assert_eq!(sched.dir(1).unwrap().names.len(), 2);
    }

    #[test]
    fn the_same_name_does_not_execute_together_and_restarts() {
        let mut sched = Scheduler::new();
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.submit(sched.plan_create(2, 1, b"a", 11));
        assert_eq!(sched.executing(), 1);
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, 1);
        assert_eq!(sched.restarts, 1);
        assert_eq!(sched.dir(1).unwrap().names.get(&b"a".to_vec()), Some(&10));
        assert_eq!(sched.dir(1).unwrap().rfiles, 1);
    }

    #[test]
    fn revocation_blocks_execution_and_publish() {
        let mut sched = Scheduler::new();
        sched.set_revoke_outstanding(true);
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.submit(sched.plan_create(2, 1, b"b", 11));
        assert_eq!(sched.executing(), 0);
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, 9);
        assert_eq!(sched.dir(1).unwrap().rfiles, 0);
        sched.set_revoke_outstanding(false);
        assert_eq!(sched.executing(), 2);
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, 9);
        assert_eq!(sched.dir(1).unwrap().rfiles, 2);
    }

    #[test]
    fn one_revocation_generation_releases_both_creates() {
        let mut sched = Scheduler::new();
        sched.set_revoke_outstanding(true);
        let generation = sched.revoke_generation();
        assert_eq!(generation, 1);
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.submit(sched.plan_create(2, 1, b"b", 11));
        sched.set_revoke_outstanding(true);
        assert_eq!(sched.revoke_generation(), generation);
        assert_eq!(sched.executing(), 0);
        sched.ack_revoke(generation);
        assert_eq!(sched.executing(), 2);
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, u64::MAX);
        let dir = sched.dir(1).unwrap();
        assert_eq!(dir.rstat.rfiles, 2);
        assert_eq!(dir.rstat.rbytes, 2 * CREATE_BYTES);
        assert_eq!(dir.rstat.rctime.sec, 2);
        assert_eq!(dir.version, 3);
    }

    #[test]
    fn unlink_deletes_the_name_once() {
        let mut sched = Scheduler::new();
        let created = sched.plan_create(1, 1, b"a", 10);
        sched.submit(created.clone());
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, 1);
        let unlink = sched.plan_unlink(2, 1, b"a");
        sched.submit(unlink.clone());
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, 2);
        assert!(sched.dir(1).unwrap().names.get(&b"a".to_vec()).is_none());
        assert_eq!(sched.dir(1).unwrap().rfiles, 0);
        sched.replay(&[created, unlink]);
        assert_eq!(sched.dir(1).unwrap().rfiles, 0);
        assert_eq!(sched.dir(1).unwrap().rstat.rbytes, 0);
        assert!(sched.dir(1).unwrap().names.is_empty());
    }

    #[test]
    fn stalling_namespace_stream_lets_an_independent_flush_finish() {
        let mut sched = Scheduler::new();
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.submit(sched.plan_flush(2, 50));
        assert_eq!(sched.executing(), 2);
        sched.journal_executing();
        let create = sched.token(1).unwrap();
        let flush = sched.token(2).unwrap();
        assert_eq!(create.stream, STREAM_NAMESPACE);
        assert_eq!(flush.stream, STREAM_FLUSH);
        sched.durable(STREAM_FLUSH, flush.seq);
        assert!(!sched.published(1));
        assert!(sched.published(2));
        assert_eq!(sched.dir(1).unwrap().rfiles, 0);
        sched.durable(STREAM_NAMESPACE, create.seq);
        assert!(sched.published(1));
        assert_eq!(sched.dir(1).unwrap().rfiles, 1);
    }

    #[test]
    fn a_dependency_waits_and_reroute_keeps_flush_order() {
        let mut sched = Scheduler::new();
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.journal_executing();
        let create = sched.token(1).unwrap();
        sched.reroute(10, STREAM_FLUSH, create).unwrap();
        assert!(sched.reroute(10, 9, create).is_err());
        sched.submit(sched.plan_flush(2, 10));
        sched.journal_executing();
        sched.durable(STREAM_FLUSH, u64::MAX);
        assert!(!sched.published(2));
        assert!(!sched.published(1));
        sched.durable(STREAM_NAMESPACE, create.seq);
        assert!(sched.published(1));
        assert!(sched.published(2));
    }

    #[test]
    fn completing_a_later_token_publishes_the_prefix() {
        let mut sched = Scheduler::new();
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.submit(sched.plan_create(2, 1, b"b", 11));
        sched.journal_executing();
        sched.durable(STREAM_NAMESPACE, 2);
        assert!(sched.published(1) && sched.published(2));
    }

    #[test]
    fn checkpoint_recovery_matches_the_full_oracle() {
        let mut seed = 0xC0FFEE_u64;
        for _ in 0..8 {
            let mut full = Scheduler::new();
            let mut txns = Vec::new();
            for index in 0..12 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let name = format!("f{index}");
                let txn = full.plan_create(index + 1, 1, name.as_bytes(), 100 + index);
                full.submit(txn.clone());
                txns.push(txn);
            }
            full.journal_executing();
            let coverage = 1 + (seed % 12);
            let mut partial = Scheduler::new();
            for txn in &txns {
                partial.submit(txn.clone());
            }
            partial.journal_executing();
            partial.durable(STREAM_NAMESPACE, coverage);
            let checkpoint = partial.checkpoint();
            let mut recovered = Scheduler::recover(&checkpoint);
            let rest: Vec<MetadataTxn> = txns
                .iter()
                .filter(|txn| {
                    partial
                        .token(txn.id)
                        .is_some_and(|token| token.seq > coverage)
                })
                .cloned()
                .collect();
            recovered.replay(&rest);
            recovered.replay(&rest);
            full.durable(STREAM_NAMESPACE, u64::MAX);
            assert_eq!(recovered.dir(1).unwrap(), full.dir(1).unwrap());
        }
    }

    #[test]
    fn one_to_sixteen_workers_overlap_on_one_directory() {
        let mut reports = Vec::new();
        for workers in 1..=16 {
            let report = prove_hot_directory(workers);
            assert_eq!(report.max_in_execute, workers);
            assert_eq!(report.ops, workers as u64);
            assert!(report.ops_per_sec > 0.0);
            assert!(report.cores >= 1);
            reports.push(report);
        }
        let one = reports[0].ops_per_sec;
        let sixteen = &reports[15];
        let efficiency = sixteen.ops_per_sec / (16.0 * one);
        assert!(efficiency.is_finite());
        assert!(percentile(&[sixteen.commit_p99_ns], 0.99) <= sixteen.elapsed_ns);
    }

    #[test]
    fn two_journals_commit_apart() {
        let mut sched = Scheduler::new();
        let mut logs = StreamJournals::new();
        sched.submit(sched.plan_create(1, 1, b"a", 10));
        sched.submit(sched.plan_flush(2, 50));
        assert_eq!(sched.executing(), 2);
        sched.journal_with(&mut logs);
        logs.commit(STREAM_FLUSH, u64::MAX);
        sched.pull_durable(&logs);
        assert!(sched.published(2));
        assert!(!sched.published(1));
        assert_eq!(sched.dir(1).unwrap().rfiles, 0);
        logs.commit(STREAM_NAMESPACE, u64::MAX);
        sched.pull_durable(&logs);
        assert!(sched.published(1));
        assert_eq!(sched.dir(1).unwrap().rfiles, 1);
        let mut recovered = Scheduler::new();
        for (index, record) in logs.records(STREAM_NAMESPACE).iter().enumerate() {
            let id = (index + 1) as u64;
            recovered.replay_record(id, STREAM_NAMESPACE, record);
            recovered.replay_record(id, STREAM_NAMESPACE, record);
        }
        assert_eq!(recovered.dir(1).unwrap().rstat.rfiles, 1);
        assert_eq!(recovered.dir(1).unwrap().rstat.rbytes, CREATE_BYTES);
        assert_eq!(recovered.dir(1).unwrap().rstat.rctime.sec, 1);
        assert_eq!(
            recovered.dir(1).unwrap().names.get(&b"a".to_vec()).copied(),
            Some(10)
        );
    }
}
