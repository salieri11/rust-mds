//! The metadata engine of one shard: namespace, caps, file locks, sessions.
//!
//! See the crate documentation for the calling contract. Internally a request
//! goes through these steps, re-run from the top whenever it had to wait
//! (like the re-entrant C++ handlers):
//!
//! 1. wait for submitted records before reading topology, then resolve and
//!    validate (errors reply from committed topology);
//! 2. wait while an inode it touches has an uncommitted journal record
//!    (other clients must not observe uncommitted state);
//! 3. register *holds* (temporary cap restrictions, the outcome of C++
//!    rd/wr/xlocks) and wait until no client's issued caps violate them,
//!    sending REVOKEs as needed;
//! 4. for a mutation: change the in-memory state, build one journal record,
//!    submit it, and defer the reply (and any FLUSH_ACK, max_size GRANT, TRUNC,
//!    snap SPLIT) until the record is committed; holds and pending marks are
//!    released at commit, after which caps are re-evaluated (GRANTs).
//!    For a read: reply at once.

mod caps_eval;
mod client_caps;
mod durable;
mod ops_attr;
mod ops_lock;
mod ops_ns;
mod ops_read;
mod ops_xattr;
mod paths;
mod reconnect;
mod replay;
mod retry;
mod retry_charge;
mod step;
mod vxattr;

#[cfg(test)]
mod ownership_r3_tests;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::consts::*;
use crate::durability::*;
use crate::effects::*;
use crate::errno::Errno;
use crate::ino::InoAllocator;
use crate::inode::{Hold, HoldKind, Inode, InodeCore, SnapRealmNode};
use crate::journal::{CompletedRequest, Journal, JournalRecord, JournalSeq, RecordKind};
use crate::journal::{JournalError, JournalEvent};
use crate::request::{Op, Request};
use crate::session::{Session, SessionState};
use crate::types::*;

/// Static configuration of an engine (mostly from the MDSMap and config).
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Data pools of the file system; the first is the default
    /// (`MDSMap::get_first_data_pool`).
    pub data_pools: Vec<i64>,
    /// Pool id to name, for layout vxattrs (from the OSDMap).
    pub pool_names: BTreeMap<i64, String>,
    /// `MDSMap::max_xattr_size`.
    pub max_xattr_size: u64,
    pub root_uid: u32,
    pub root_gid: u32,
    /// Permission bits of `/` (`S_IFDIR` is added).
    pub root_mode: u32,
    /// Time stamp of the root inode on a new file system.
    pub mkfs_stamp: Timestamp,
    /// Inode-number lease of this engine.
    pub ino_lease: InoRange,
    /// `mds_client_writeable_range_max_inc_objs`.
    pub writeable_range_max_inc_objs: u64,
    /// `mds_export_ephemeral_random_max`.
    pub export_ephemeral_random_max: f64,
    /// Sessions above this many caps get a recall hint (`mds_max_caps_per_client`).
    pub max_caps_per_client: u64,
    /// Refuse every write with EROFS.
    pub read_only: bool,
    /// Maximum conservative record bound, shared with the journal adapter.
    pub max_record_bytes: usize,
    pub retry_limits: RetryLimits,
    /// Uncommitted journal records allowed before the next client step waits.
    pub journal_pipeline_depth: usize,
    /// Track A: plan every client op as a [`crate::metadata_txn`] transaction.
    pub metadata_txn_mode: crate::metadata_txn::MetadataTxnMode,
}

impl Default for EngineConfig {
    fn default() -> Self {
        let mut pool_names = BTreeMap::new();
        pool_names.insert(1, "cephfs.a.meta".to_string());
        pool_names.insert(2, "cephfs.a.data".to_string());
        EngineConfig {
            data_pools: vec![2],
            pool_names,
            max_xattr_size: MDS_MAX_XATTR_SIZE,
            root_uid: 0,
            root_gid: 0,
            root_mode: 0o755,
            mkfs_stamp: Timestamp::ZERO,
            ino_lease: InoRange::new(RANK0_INO_START, RANK0_INO_LEN),
            writeable_range_max_inc_objs: 1024,
            export_ephemeral_random_max: 0.01,
            max_caps_per_client: 1 << 20,
            read_only: false,
            max_record_bytes: 16 << 20,
            retry_limits: RetryLimits::default(),
            journal_pipeline_depth: 1,
            metadata_txn_mode: crate::metadata_txn::MetadataTxnMode::Off,
        }
    }
}

impl EngineConfig {
    pub fn default_pool(&self) -> i64 {
        self.data_pools.first().copied().unwrap_or(-1)
    }
    pub fn default_layout(&self) -> FileLayout {
        FileLayout::default_for_pool(self.default_pool())
    }
    pub fn pool_by_name(&self, name: &str) -> Option<i64> {
        self.pool_names
            .iter()
            .find(|(_, n)| n.as_str() == name)
            .map(|(id, _)| *id)
    }
    pub fn is_data_pool(&self, pool: i64) -> bool {
        self.data_pools.contains(&pool)
    }
}

/// Outcome of one attempt to execute a request.
pub(crate) enum Exec {
    Done,
    Wait,
}

/// A request being executed or waiting.
#[derive(Debug, Clone)]
pub(crate) struct Pending {
    pub client: ClientId,
    /// Session epoch the request belongs to.
    pub epoch: u64,
    pub req: Request,
    /// Holds registered by this request: (inode, hold id).
    pub holds: Vec<(Ino, u64)>,
    /// The request already queued a blocking file lock.
    pub flock_was_waiting: bool,
    /// A retried CREATE/OPEN whose first execution completed: open only.
    pub completed: Option<CompletedRequest>,
    retry_reservation: (usize, usize),
    started: bool,
}

/// Work deferred until a record commits, in order.
#[derive(Debug, Clone)]
pub(crate) enum Deferred {
    Reply(ReplySpec),
    FlushAck {
        client: ClientId,
        epoch: u64,
        ino: Ino,
        cap_id: u64,
        seq: u32,
        caps: u32,
        dirty: u32,
        flush_tid: u64,
        oldest_flush_tid: u64,
    },
    CompleteFlush {
        client: ClientId,
        epoch: u64,
        tid: u64,
    },
    /// Send GRANTs carrying the new `max_size` to these clients.
    ShareMaxSize {
        ino: Ino,
        clients: Vec<ClientId>,
    },
    /// TRUNC to every cap holder and a data truncation for the daemon.
    Truncate {
        ino: Ino,
    },
    /// MClientSnap SPLIT to every client with caps below the new realm.
    RealmSplit {
        realm: Ino,
    },
    RecoverFileSize {
        ino: Ino,
        layout: FileLayout,
        max_size: u64,
    },
    StartJob(LifecycleIntent),
}

/// What a reply contains; materialized (InodeStats built, caps issued) when
/// it is released, so it reflects committed state.
#[derive(Debug, Clone)]
pub(crate) struct ReplySpec {
    pub client: ClientId,
    pub epoch: u64,
    pub tid: u64,
    pub op: u32,
    pub result: i32,
    pub dentry: Option<(Ino, Vec<u8>)>,
    pub target: Option<Ino>,
    pub mask: u32,
    pub extra: ReplyExtra,
    pub created_ino: Option<Ino>,
    pub issue_caps: bool,
}

/// A transaction under construction.
#[derive(Debug)]
pub(crate) struct Txn {
    pub rec: JournalRecord,
    /// Inodes changed directly: other requests wait for the commit.
    pub touched: BTreeSet<Ino>,
    /// Inodes whose image goes into the record.
    pub imaged: BTreeSet<Ino>,
    pub deferred: Vec<Deferred>,
}

impl Txn {
    pub fn new(kind: RecordKind) -> Txn {
        Txn {
            rec: JournalRecord::new(kind),
            touched: BTreeSet::new(),
            imaged: BTreeSet::new(),
            deferred: Vec::new(),
        }
    }
}

/// A submitted record waiting for commit.
#[derive(Debug)]
struct PendingCommit {
    seq: JournalSeq,
    /// Exact images submitted by this record, never the later mutable core.
    images: Vec<InodeCore>,
    purged: Vec<Ino>,
    jobs: Vec<LifecycleIntent>,
    completed_jobs: Vec<JobId>,
    closed: Vec<SessionKey>,
    touched: Vec<Ino>,
    /// Dentry names this record links or unlinks. Reads of other names may overlap.
    dentries: Vec<(Ino, Vec<u8>)>,
    holds: Vec<(Ino, u64)>,
    deferred: Vec<Deferred>,
    /// (client, tid) of the request, removed from the in-flight set at commit.
    request: Option<(ClientId, u64)>,
    completed_request: Option<CompletedRequest>,
    reply_hold: Option<Ino>,
}

/// Runtime recovery gates. No phase is persistent or a monitor state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryPhase {
    Reconstruction,
    ControlDrain,
    GrantsReleased,
}

/// The engine of one shard.
pub struct Engine<J: Journal> {
    pub(crate) config: EngineConfig,
    pub(crate) journal: J,
    pub(crate) inodes: BTreeMap<Ino, Inode>,
    /// Last durable attributes. Cap updates can overlap pending records.
    committed_inodes: BTreeMap<Ino, InodeCore>,
    pub(crate) sessions: BTreeMap<ClientId, Session>,
    pub(crate) ino_alloc: InoAllocator,
    pub(crate) last_cap_id: u64,
    next_hold_id: u64,
    parked: VecDeque<Pending>,
    commits: VecDeque<PendingCommit>,
    /// (client, tid) of requests parked or waiting for commit.
    inflight: BTreeMap<(ClientId, u64), u32>,
    retry_refs: BTreeMap<Ino, usize>,
    continuation_completed: Option<CompletedRequest>,
    continuation_reservation: (usize, usize),
    pressure_wait: VecDeque<Pending>,
    pressure_ready: bool,
    retry_capacity_epoch: u64,
    invalid_retry_ready: bool,
    capacity_failure: Option<retry_charge::Charge>,
    /// Inodes that have file-lock state (for deadlock detection).
    pub(crate) lock_inodes: BTreeSet<Ino>,
    /// Inodes whose caps must be re-evaluated (a new cap was added).
    pub(crate) eval_queue: BTreeSet<Ino>,
    /// Clients an eviction was requested for (sent once).
    pub(crate) evicting: BTreeSet<ClientId>,
    next_session_epoch: u64,
    failed: Option<JournalError>,
    submitted_seq: JournalSeq,
    /// Highest commit-queue depth since the last sample.
    uncommitted_peak: usize,
    durable_seq: JournalSeq,
    jobs: BTreeMap<JobId, LifecycleIntent>,
    next_job_id: JobId,
    cleanup_receipts: BTreeMap<SessionKey, JournalSeq>,
    recovery_phase: RecoveryPhase,
    /// The structural seal survives later session cleanup in this attempt.
    recovery_keys: Option<BTreeSet<SessionKey>>,
    /// Fresh evaluation is deferred, never a prebuilt grant or advanced seq.
    deferred_evals: BTreeSet<Ino>,
    /// Range-only notifications must survive an unchanged cap mask.
    max_size_queue: BTreeSet<(Ino, SessionKey)>,
    stepping: bool,
    step_permit: Option<RecordPermit>,
    continuation: Option<EngineInput>,
    purge_queue: BTreeSet<Ino>,
    notices: Vec<EngineNotice>,
    reconnected: BTreeMap<(SessionKey, Ino), (Ino, u64)>,
    reconnect_complete: BTreeSet<SessionKey>,
    release_cursor: VecDeque<crate::CapReleaseItem>,
    parked_ready: bool,
    /// Last quota usage sent to a cap holder. Runtime only.
    quota_sent: BTreeMap<(Ino, ClientId), (i64, i64)>,
}

impl<J: Journal> Engine<J> {
    /// Create a new file system: the root directory (`/`, inode 1) with an
    /// explicit default layout and its own snap realm (`MDCache::create_root_inode`),
    /// journaled as the first record.
    pub fn new(config: EngineConfig, journal: J) -> Engine<J> {
        let mut e = Engine::empty(config, journal);
        if !e.valid_retry_limits() {
            e.fail(JournalError::Capacity);
            return e;
        }
        let mut core = InodeCore::new(
            CEPH_INO_ROOT,
            S_IFDIR | (e.config.root_mode & 0o7777),
            e.config.root_uid,
            e.config.root_gid,
            e.config.mkfs_stamp,
        );
        core.truncate_seq = 0;
        core.layout = e.config.default_layout();
        core.rstat.rsubdirs = 1;
        core.rstat.rctime = e.config.mkfs_stamp;
        core.snaprealm = Some(SnapRealmNode {
            seq: 1,
            created: 1,
            ..Default::default()
        });
        e.inodes.insert(CEPH_INO_ROOT, Inode::new(core));
        let mut rec = JournalRecord::new(RecordKind::Mkfs);
        rec.inodes.push(e.inodes[&CEPH_INO_ROOT].core.clone());
        rec.ino_alloc = Some(e.ino_alloc.state());
        let txn = Txn {
            rec,
            ..Txn::new(RecordKind::Mkfs)
        };
        e.submit(txn, None, &mut Vec::new());
        // Construction publishes the instance's initial baseline, not a wake.
        e.retry_capacity_epoch = 0;
        e
    }

    fn empty(config: EngineConfig, journal: J) -> Engine<J> {
        let mut ino_alloc = InoAllocator::new();
        ino_alloc
            .add_lease(config.ino_lease)
            .expect("invalid inode lease in EngineConfig");
        Engine {
            config,
            journal,
            inodes: BTreeMap::new(),
            committed_inodes: BTreeMap::new(),
            sessions: BTreeMap::new(),
            ino_alloc,
            last_cap_id: 0,
            next_hold_id: 1,
            parked: VecDeque::new(),
            commits: VecDeque::new(),
            inflight: BTreeMap::new(),
            retry_refs: BTreeMap::new(),
            continuation_completed: None,
            continuation_reservation: (0, 0),
            pressure_wait: VecDeque::new(),
            pressure_ready: false,
            retry_capacity_epoch: 0,
            invalid_retry_ready: false,
            capacity_failure: None,
            lock_inodes: BTreeSet::new(),
            eval_queue: BTreeSet::new(),
            evicting: BTreeSet::new(),
            next_session_epoch: 0,
            failed: None,
            submitted_seq: 0,
            uncommitted_peak: 0,
            durable_seq: 0,
            jobs: BTreeMap::new(),
            next_job_id: 1,
            cleanup_receipts: BTreeMap::new(),
            recovery_phase: RecoveryPhase::GrantsReleased,
            recovery_keys: None,
            deferred_evals: BTreeSet::new(),
            max_size_queue: BTreeSet::new(),
            stepping: false,
            step_permit: None,
            continuation: None,
            purge_queue: BTreeSet::new(),
            notices: Vec::new(),
            reconnected: BTreeMap::new(),
            reconnect_complete: BTreeSet::new(),
            release_cursor: VecDeque::new(),
            parked_ready: false,
            quota_sent: BTreeMap::new(),
        }
    }

    // ------------------------------------------------------------------
    // Accessors

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// Update pools from a new MDSMap/OSDMap.
    pub fn set_pools(&mut self, data_pools: Vec<i64>, pool_names: BTreeMap<i64, String>) {
        self.config.data_pools = data_pools;
        self.config.pool_names = pool_names;
    }

    pub fn journal(&self) -> &J {
        &self.journal
    }

    /// Mutable access to the journal (tests commit a manual journal through it;
    /// call [`Engine::journal_committed`] afterwards).
    pub fn journal_mut(&mut self) -> &mut J {
        &mut self.journal
    }

    /// The working attributes of an inode. These can include pending writes.
    /// Do not use this diagnostic accessor to construct client output.
    pub fn inode(&self, ino: Ino) -> Option<&InodeCore> {
        self.inodes.get(&ino).map(|i| &i.core)
    }

    /// Primary location of `ino` in the current (post-mutation) state.
    fn location_of(&self, ino: Ino) -> crate::journal::InodeLocation {
        use crate::journal::InodeLocation;
        if ino == CEPH_INO_ROOT {
            return InodeLocation::Root;
        }
        match self.inodes.get(&ino).and_then(|i| i.parent.as_ref()) {
            Some((dir, name)) => InodeLocation::Primary {
                dir: *dir,
                name: name.clone(),
            },
            None => InodeLocation::Stray,
        }
    }

    /// All inode numbers currently known (linked and stray).
    pub fn inode_numbers(&self) -> Vec<Ino> {
        self.inodes.keys().copied().collect()
    }

    /// Inodes unlinked but still alive because clients hold caps on them.
    pub fn strays(&self) -> Vec<Ino> {
        self.inodes
            .values()
            .filter(|i| i.core.nlink == 0)
            .map(|i| i.ino())
            .collect()
    }

    /// Look a name up in a directory (no caps, no waiting; for the daemon and tests).
    pub fn lookup_name(&self, dir: Ino, name: &[u8]) -> Option<Ino> {
        self.inodes.get(&dir)?.lookup(name).map(|d| d.ino)
    }

    /// Resolve a path to an inode (no caps, no waiting).
    pub fn resolve_path(&self, path: &FilePath) -> Result<Ino, Errno> {
        self.resolve(path)
    }

    /// Directory entries in readdir order: (name, ino, primary link?).
    pub fn list_dir(&self, dir: Ino) -> Vec<(Vec<u8>, Ino, bool)> {
        self.inodes
            .get(&dir)
            .map(|d| {
                d.entries
                    .iter()
                    .map(|(k, v)| (k.name.clone(), v.ino, v.primary))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Primary dentry of an inode.
    pub fn parent_of(&self, ino: Ino) -> Option<(Ino, Vec<u8>)> {
        self.inodes.get(&ino)?.parent.clone()
    }

    /// The capability `client` holds on `ino`.
    pub fn cap(&self, ino: Ino, client: ClientId) -> Option<&crate::caps::Capability> {
        self.inodes.get(&ino)?.caps.get(&client)
    }

    /// Caps on an inode by client.
    pub fn caps_of(&self, ino: Ino) -> Vec<(ClientId, crate::caps::Capability)> {
        self.inodes
            .get(&ino)
            .map(|i| i.caps.iter().map(|(c, k)| (*c, k.clone())).collect())
            .unwrap_or_default()
    }

    pub fn session(&self, client: ClientId) -> Option<&Session> {
        self.sessions.get(&client)
    }

    pub fn ino_allocator(&self) -> &InoAllocator {
        &self.ino_alloc
    }

    /// Number of requests waiting (for revocations, commits or file locks).
    pub fn waiting_requests(&self) -> usize {
        self.parked.len() + self.pressure_wait.len()
    }

    /// A request is parked for caps, a commit, or a file lock.
    pub fn has_parked_request(&self) -> bool {
        !self.parked.is_empty()
    }

    /// Opcodes of requests parked for caps, commits, or file locks.
    pub fn parked_op_codes(&self) -> Vec<u32> {
        self.parked.iter().map(|p| p.req.op.code()).collect()
    }

    /// Why a non-lock request is still parked. Empty when every waiter is a
    /// file lock.
    pub fn parked_blocker_summary(&self) -> String {
        let recover = self
            .jobs
            .values()
            .filter(|j| matches!(j.kind, LifecycleKind::RecoverSize { .. }))
            .count();
        let mut rows = Vec::new();
        for p in &self.parked {
            if matches!(p.req.op, Op::SetFileLock { .. }) {
                continue;
            }
            let reason = if !self.grants_released() {
                "grants".to_string()
            } else if !self.commits.is_empty() {
                format!("commits:{}", self.commits.len())
            } else if recover != 0 {
                format!("recover:{recover}")
            } else {
                self.explain_parked_op(p)
            };
            rows.push(format!("c{}:{}:{reason}", p.client, p.req.op.code()));
        }
        rows.join(",")
    }

    fn explain_parked_op(&self, p: &Pending) -> String {
        let (path, mask) = match &p.req.op {
            Op::Getattr { path, mask } | Op::Lookup { path, mask } => (path, *mask),
            _ => return "op".to_string(),
        };
        let Ok(ino) = self.resolve(path) else {
            return "resolve".to_string();
        };
        let Some(i) = self.inodes.get(&ino) else {
            return format!("missing:{ino:#x}");
        };
        let pending = i.pending;
        let mut blocks = Vec::new();
        for kind in [HoldKind::FileRead, HoldKind::AuthRead, HoldKind::XattrRead] {
            let h = Hold { id: 0, kind };
            for (c, cap) in &i.caps {
                if cap.issued() & h.excluded_for(*c) != 0 && !self.caps_do_not_block_hold(*c, ino) {
                    blocks.push(format!("{c}:{:#x}", cap.issued()));
                }
            }
        }
        format!(
            "ino={ino:#x} pending={pending} mask={mask:#x} dir={} blocks={}",
            i.is_dir(),
            if blocks.is_empty() {
                "-".to_string()
            } else {
                blocks.join("|")
            }
        )
    }

    /// Retry a parked non-lock request on the next admission turn.
    pub fn nudge_parked_requests(&mut self) {
        if self.commits.is_empty()
            && self
                .parked
                .iter()
                .any(|p| !matches!(p.req.op, Op::SetFileLock { .. }))
        {
            self.parked_ready = true;
        }
    }

    /// `(client, tid)` of every request in progress: waiting, or
    /// executed and waiting for its record to commit (for
    /// `dump_ops_in_flight`).
    pub fn requests_in_flight(&self) -> Vec<(ClientId, u64)> {
        self.inflight.keys().copied().collect()
    }

    /// Number of submitted records not yet committed.
    pub fn uncommitted_records(&self) -> usize {
        self.commits.len()
    }

    /// Current queue depth and the highest depth since the previous sample.
    pub fn sample_uncommitted(&mut self) -> (usize, usize) {
        let current = self.commits.len();
        let peak = self.uncommitted_peak.max(current);
        self.uncommitted_peak = current;
        (current, peak)
    }

    /// G5-S / soak metrics hook (`current/serious-overlap-stress.md` A3.4).
    pub fn serving_pressure(&self) -> crate::g5_serve::ServingPressure {
        crate::g5_serve::ServingPressure {
            journal_pipeline_depth: self.config.journal_pipeline_depth,
            uncommitted_records: self.uncommitted_records(),
            waiting_requests: self.waiting_requests(),
            journal_admission_slots: self.journal.admission_slots(),
            submitted_seq: self.submitted_seq,
            committed_seq: self.journal.committed_seq(),
        }
    }

    /// Held fcntl (`flock == false`) or flock locks on an inode.
    pub fn file_locks(&self, ino: Ino, flock: bool) -> Vec<crate::filelock::FileLock> {
        self.inodes
            .get(&ino)
            .map(|i| {
                if flock {
                    i.flock_locks.held().to_vec()
                } else {
                    i.fcntl_locks.held().to_vec()
                }
            })
            .unwrap_or_default()
    }

    // ------------------------------------------------------------------
    // Sessions

    /// A client session opened (or was reclaimed).
    pub fn open_session(&mut self, client: ClientId) -> Vec<Effect> {
        if self.is_failed() {
            return Vec::new();
        }
        if !self.sessions.contains_key(&client) {
            let Some(next) = self.next_session_epoch.checked_add(1) else {
                self.fail(JournalError::Capacity);
                return Vec::new();
            };
            self.next_session_epoch = next;
            self.sessions
                .insert(client, Session::with_epoch(client, self.next_session_epoch));
        }
        Vec::new()
    }

    /// Is `client`'s current session the incarnation `epoch`?
    pub(crate) fn session_matches(&self, client: ClientId, epoch: u64) -> bool {
        self.sessions.get(&client).is_some_and(|s| s.epoch == epoch)
    }

    pub(crate) fn session_epoch(&self, client: ClientId) -> u64 {
        self.sessions.get(&client).map(|s| s.epoch).unwrap_or(0)
    }

    // ------------------------------------------------------------------
    // Requests

    /// Handle a client request. Returns the effects, among them the reply
    /// once the request is done (possibly together with replies of other
    /// requests it unblocked). A request that has to wait produces its reply
    /// from a later call.
    pub fn handle_request(&mut self, client: ClientId, req: Request) -> Vec<Effect> {
        if self.is_failed() {
            return Vec::new();
        }
        let mut out = Vec::new();
        self.dispatch_new(client, req, &mut out);
        self.run_parked(&mut out);
        out
    }

    fn dispatch_new(&mut self, client: ClientId, req: Request, out: &mut Vec<Effect>) {
        self.dispatch_captured(client, req, None, out);
    }

    fn dispatch_captured(
        &mut self,
        client: ClientId,
        req: Request,
        captured: Option<CompletedRequest>,
        out: &mut Vec<Effect>,
    ) {
        if !self.grants_released() {
            return;
        }
        let Some(session) = self.sessions.get_mut(&client) else {
            // No session: the C++ drops such requests.
            return;
        };
        if self.inflight.contains_key(&(client, req.tid)) {
            // A resend of a request still in progress: its reply will come.
            return;
        }
        let completed = captured.or_else(|| session.completed_requests.get(&req.tid).cloned());
        if let Some(done) = &completed {
            if done.op != req.op.code() {
                return;
            }
            if req.is_replay() || done.reply_target_ino.is_none() {
                if !self.retry_capacity_released() {
                    if self.capacity_failure.is_some() {
                        // Keep this unacknowledged active reply context. A
                        // compatibility call must not take another reservation.
                        let epoch = done.session_incarnation;
                        self.inflight.insert((client, req.tid), req.op.code());
                        self.parked.push_back(Pending {
                            client,
                            epoch,
                            req,
                            holds: Vec::new(),
                            flock_was_waiting: false,
                            completed,
                            retry_reservation: if self.stepping {
                                std::mem::take(&mut self.continuation_reservation)
                            } else {
                                (0, 0)
                            },
                            started: true,
                        });
                    }
                    out.clear();
                    return;
                }
                if self.stepping {
                    self.continuation_reservation = (0, 0);
                }
                out.push(Effect::Reply(Reply {
                    client,
                    tid: req.tid,
                    op: req.op.code(),
                    result: done.result,
                    dentry: None,
                    target: None,
                    snap_realm: None,
                    snap_trace: Vec::new(),
                    extra: match (req.op.code(), done.created_ino) {
                        (CEPH_MDS_OP_CREATE, Some(ino)) => ReplyExtra::Create {
                            ino,
                            delegated: Vec::new(),
                        },
                        _ => ReplyExtra::None,
                    },
                    created_ino: done.created_ino,
                }));
                self.pressure_ready = !self.pressure_wait.is_empty();
                return;
            }
        }
        if completed.is_none() {
            self.observe_request_floor(client, req.oldest_client_tid);
            self.process_request_releases(client, &req, out);
        }
        let epoch = self.session_epoch(client);
        let mut p = Pending {
            client,
            epoch,
            req,
            holds: Vec::new(),
            flock_was_waiting: false,
            completed,
            // A compatibility read must not take another owned continuation's
            // reservation merely because it advances the observed floor.
            retry_reservation: if self.stepping {
                std::mem::take(&mut self.continuation_reservation)
            } else {
                (0, 0)
            },
            started: true,
        };
        // A write open would wait for a write cap that is never issued.
        let write_open = matches!(&p.req.op, Op::Open { flags, .. }
            if crate::caps::flags_to_mode(*flags).is_none_or(|m| m & CEPH_FILE_MODE_WR != 0));
        if p.completed.is_none() && self.config.read_only && (p.req.op.may_write() || write_open) {
            self.reply_error(&mut p, Errno::EROFS, out);
            if !self.finish_request(&mut p, out) {
                self.parked.push_back(p);
            }
            return;
        }
        self.inflight.insert((client, p.req.tid), p.req.op.code());
        match self.execute(&mut p, out) {
            Exec::Done => {
                if !self.finish_request(&mut p, out) {
                    self.parked.push_back(p);
                }
            }
            Exec::Wait => self.park_wait(p),
        }
    }

    fn metadata_txn_preflight(&self, pending: &Pending) -> bool {
        let mode = self.config.metadata_txn_mode;
        if mode == crate::metadata_txn::MetadataTxnMode::Off {
            return true;
        }
        let ctx = crate::metadata_txn::PlanContext::new(pending.req.tid, |_| 0);
        let txn = match crate::metadata_txn::ClientOpPlanner::plan_request(&ctx, &pending.req) {
            Ok(txn) => txn,
            Err(crate::metadata_txn::PlanError::Unsupported(_)) => {
                return mode < crate::metadata_txn::MetadataTxnMode::Full;
            }
            // A permanent plan error must not park the request. Plan mode
            // still runs the legacy op. Waiting here wedges the rank.
            Err(_) => return mode < crate::metadata_txn::MetadataTxnMode::Full,
        };
        if txn.id != pending.req.tid {
            return mode < crate::metadata_txn::MetadataTxnMode::Full;
        }
        if crate::metadata_txn::validate_txn(&txn).is_err() {
            return mode < crate::metadata_txn::MetadataTxnMode::Full;
        }
        if mode == crate::metadata_txn::MetadataTxnMode::Full && !pending.req.op.may_write() {
            return true;
        }
        if mode == crate::metadata_txn::MetadataTxnMode::Full
            && pending.req.op.may_write()
            && txn.mutations.is_empty()
            && !matches!(pending.req.op, Op::Open { .. })
        {
            return false;
        }
        if self.config.metadata_txn_mode >= crate::metadata_txn::MetadataTxnMode::ExecuteCreates
            && crate::g5_serve::pipelined_disjoint_dentry_op(&pending.req.op)
        {
            for other in &self.parked {
                if other.client != pending.client || other.req.tid != pending.req.tid {
                    let other_ctx = crate::metadata_txn::PlanContext::new(other.req.tid, |_| 0);
                    if let Ok(other_txn) =
                        crate::metadata_txn::ClientOpPlanner::plan(&other_ctx, &other.req.op)
                    {
                        if crate::metadata_txn::dentry_exclusive_conflict(&txn, &other_txn) {
                            return false;
                        }
                    }
                }
            }
        }
        true
    }

    /// Run one attempt of a request.
    fn execute(&mut self, p: &mut Pending, out: &mut Vec<Effect>) -> Exec {
        // Production step returns the owned input before reaching this guard.
        // Compatibility drivers must not emit an unreplayable stale mutation.
        if !self.valid_pending_identity(p.client, p.epoch, &p.req, p.completed.as_ref()) {
            return Exec::Wait;
        }
        if !self.metadata_txn_preflight(p) {
            return Exec::Wait;
        }
        if !self.grants_released() {
            return Exec::Wait;
        }
        // Cap acknowledgments do not use this path and remain runnable.
        // Reads and disjoint renames overlap in-flight commits when they do
        // not observe those dentry names. A conflicting read parks and blocks
        // new mutations in that directory until the pipeline drains.
        if !self.commits_allow(&p.req.op) {
            self.journal.flush();
            return Exec::Wait;
        }
        if self.stepping
            && self
                .jobs
                .values()
                .any(|j| matches!(j.kind, LifecycleKind::RecoverSize { .. }))
        {
            return Exec::Wait;
        }
        if p.completed.is_some() {
            return self.retry_completed(p, out);
        }
        match p.req.op.clone() {
            Op::Lookup { path, mask } => self.op_lookup(p, path, mask, out),
            Op::Getattr { path, mask } => self.op_getattr(p, path, mask, out),
            Op::LookupIno { ino, mask } => self.op_lookupino(p, ino, mask, out),
            Op::LookupParent { ino } => self.op_lookupparent(p, ino, out),
            Op::LookupName { ino, parent } => self.op_lookupname(p, ino, parent, out),
            Op::Setattr { path, args } => self.op_setattr(p, path, args, out),
            Op::Open {
                path,
                flags,
                mode: _,
                mask,
                old_size,
            } => {
                // `Server::_open` traces the final dentry of the path (the
                // kernel's atomic open splices its dentry from the reply).
                let dn = self
                    .resolve_parent(&path)
                    .ok()
                    .filter(|(_, name)| !name.is_empty());
                self.op_open(p, path, flags, mask, old_size, dn, out)
            }
            Op::Create {
                path,
                flags,
                mode,
                layout,
                xattrs,
                ino: _,
            } => self.op_create(p, path, flags, mode, layout, xattrs, out),
            Op::Mknod {
                path,
                mode,
                rdev,
                xattrs,
                ino: _,
            } => self.op_mknod(p, path, mode, rdev, xattrs, out),
            Op::Mkdir {
                path,
                mode,
                xattrs,
                ino: _,
            } => self.op_mkdir(p, path, mode, xattrs, out),
            Op::Symlink {
                path,
                target,
                xattrs,
                ino: _,
            } => self.op_symlink(p, path, target, xattrs, out),
            Op::Link { path, target } => self.op_link(p, path, target, out),
            Op::Unlink { path } => self.op_unlink(p, path, false, out),
            Op::Rmdir { path } => self.op_unlink(p, path, true, out),
            Op::Rename { dst, src } => self.op_rename(p, dst, src, out),
            Op::Readdir {
                path,
                frag,
                max_entries,
                max_bytes,
                last_name,
                offset_hash,
                flags,
            } => self.op_readdir(
                p,
                path,
                frag,
                max_entries,
                max_bytes,
                last_name,
                offset_hash,
                flags,
                out,
            ),
            Op::Setxattr {
                path,
                name,
                value,
                flags,
            } => self.op_setxattr(p, path, name, value, flags, out),
            Op::Rmxattr { path, name } => self.op_rmxattr(p, path, name, out),
            Op::Getvxattr { path, name } => self.op_getvxattr(p, path, name, out),
            Op::SetFileLock { path, lock } => self.op_setfilelock(p, path, lock, out),
            Op::GetFileLock { path, lock } => self.op_getfilelock(p, path, lock, out),
            Op::LookupSnap { .. } => self.reply_error(p, Errno::ENOENT, out),
            Op::Lssnap { path } => self.op_lssnap(p, path, out),
            Op::Mksnap { .. } => self.reply_error(p, Errno::EPERM, out),
            Op::Other { op } => {
                let e = match op {
                    CEPH_MDS_OP_RMSNAP | CEPH_MDS_OP_RENAMESNAP => Errno::ENOENT,
                    _ => Errno::EOPNOTSUPP,
                };
                self.reply_error(p, e, out)
            }
        }
    }

    /// Clean up after a request is done (replied or handed to a record).
    /// Return false when terminal Capacity retains this request's ownership.
    fn finish_request(&mut self, p: &mut Pending, out: &mut Vec<Effect>) -> bool {
        let pending_commit = self
            .commits
            .iter()
            .any(|c| c.request == Some((p.client, p.req.tid)));
        // A record takes the same active use and target pin. Its checked
        // callback, not this ownership transfer, publishes the release.
        if !pending_commit
            && (p.retry_reservation != (0, 0) || p.completed.is_some())
            && !self.retry_capacity_released()
        {
            out.clear();
            return self.capacity_failure.is_none();
        }
        if self.grants_released()
            && let Some(ino) = p.completed.as_ref().and_then(|c| c.reply_target_ino)
        {
            // Materialization has completed, or the pending record now owns
            // the pin. Recheck a last reference retired while this reply waited.
            self.purge_queue.insert(ino);
        }
        if p.retry_reservation != (0, 0) || p.completed.is_some() {
            p.retry_reservation = (0, 0);
            self.pressure_ready = !self.pressure_wait.is_empty();
        }
        let holds = std::mem::take(&mut p.holds);
        let mut inos: BTreeSet<Ino> = BTreeSet::new();
        for (ino, id) in holds {
            if let Some(i) = self.inodes.get_mut(&ino) {
                i.holds.retain(|h| h.id != id);
                inos.insert(ino);
            }
        }
        // Mutations stay in flight until their record commits (see submit).
        if !pending_commit {
            self.inflight.remove(&(p.client, p.req.tid));
        }
        for ino in inos {
            self.eval_caps(ino, out);
            if self.is_failed() && self.capacity_failure.is_some() {
                out.clear();
                return false;
            }
        }
        true
    }

    /// Retry waiting requests until none makes progress.
    fn run_parked(&mut self, out: &mut Vec<Effect>) {
        if self.is_failed() || self.stepping {
            return;
        }
        loop {
            self.drain_evals(out);
            let mut progressed = false;
            if self.commits.is_empty()
                && let Some(ino) = self.purge_queue.pop_first()
            {
                self.maybe_purge_stray(ino, out);
                progressed = true;
            }
            let n = self.parked.len();
            for _ in 0..n {
                let Some(mut p) = self.parked.pop_front() else {
                    break;
                };
                if !self.session_matches(p.client, p.epoch) {
                    if !self.drop_request(&mut p, out) {
                        self.parked.push_front(p);
                        return;
                    }
                    progressed = true;
                    continue;
                }
                match self.execute(&mut p, out) {
                    Exec::Done => {
                        if !self.finish_request(&mut p, out) {
                            self.parked.push_front(p);
                            return;
                        }
                        progressed = true;
                    }
                    Exec::Wait => self.park_wait(p),
                }
            }
            if !progressed && (self.eval_queue.is_empty() || !self.commits.is_empty()) {
                break;
            }
        }
    }

    /// Forget a request without replying (its session is gone).
    fn drop_request(&mut self, p: &mut Pending, out: &mut Vec<Effect>) -> bool {
        self.cancel_request_wait(p);
        self.finish_request(p, out)
    }

    fn cancel_request_wait(&mut self, p: &Pending) {
        // Remove a queued lock wait of this request.
        if let Op::SetFileLock { path, lock } = &p.req.op
            && let Ok(ino) = self.resolve(path)
            && let Some(i) = self.inodes.get_mut(&ino)
        {
            let fl = ops_lock::to_filelock(p.client, lock);
            i.fcntl_locks.remove_waiting(&fl);
            i.flock_locks.remove_waiting(&fl);
        }
    }

    /// Drop waiting requests of a client.
    fn drop_requests_of(&mut self, client: ClientId, out: &mut Vec<Effect>) {
        let releases = self
            .parked
            .iter()
            .chain(&self.pressure_wait)
            .filter(|p| {
                p.client == client
                    && (p.retry_reservation != (0, 0) || p.completed.is_some())
                    && !self
                        .commits
                        .iter()
                        .any(|c| c.request == Some((p.client, p.req.tid)))
            })
            .count();
        if !self.check_retry_capacity_releases(releases) {
            out.clear();
            return;
        }
        let mut keep = VecDeque::new();
        while let Some(mut p) = self.parked.pop_front() {
            if p.client == client {
                if !self.drop_request(&mut p, out) {
                    keep.push_back(p);
                    keep.append(&mut self.parked);
                    self.parked = keep;
                    return;
                }
            } else {
                keep.push_back(p);
            }
        }
        self.parked = keep;
        let mut keep = VecDeque::new();
        while let Some(mut p) = self.pressure_wait.pop_front() {
            if p.client == client {
                if !self.drop_request(&mut p, out) {
                    keep.push_back(p);
                    keep.append(&mut self.pressure_wait);
                    self.pressure_wait = keep;
                    return;
                }
            } else {
                keep.push_back(p);
            }
        }
        self.pressure_wait = keep;
    }

    // ------------------------------------------------------------------
    // Replies

    /// Reply with an error and no trace.
    pub(crate) fn reply_error(&mut self, p: &mut Pending, e: Errno, out: &mut Vec<Effect>) -> Exec {
        if self.is_failed() {
            return Exec::Done;
        }
        out.push(Effect::Reply(Reply {
            client: p.client,
            tid: p.req.tid,
            op: p.req.op.code(),
            result: e.as_neg(),
            dentry: None,
            target: None,
            snap_realm: None,
            snap_trace: Vec::new(),
            extra: ReplyExtra::None,
            created_ino: None,
        }));
        Exec::Done
    }

    /// Build and send a reply now.
    pub(crate) fn reply_now(&mut self, spec: ReplySpec, out: &mut Vec<Effect>) -> Exec {
        if self.is_failed() {
            return Exec::Done;
        }
        if self.session_matches(spec.client, spec.epoch) {
            let r = self.materialize_reply(spec);
            out.push(Effect::Reply(r));
        }
        Exec::Done
    }

    /// The parent-directory cap of a namespace-mutation reply: the wrlock
    /// held for the mutation recalls `Fs Fx` from every holder but the
    /// directory's creator (the loner of the `filelock`, C++
    /// `MDCache::traverse` + `SimpleLock::can_wrlock`). C++ conveys the
    /// mutator's own recall in the reply itself (`wrlock_force`) and
    /// re-issues `Fs` only when the client reads the directory again, so the
    /// client's directory cache is invalidated (`i_shared_gen` bumps at the
    /// re-issue). A reply that keeps `Fs` issued instead leaves the client
    /// trusting stale negative dentries after inode eviction.
    fn dentry_dir_cap(&mut self, dir: Ino, client: ClientId, op: u32) -> InodeStat {
        let creator = self.inodes[&dir].creator == Some(client);
        let pre_issued = self.inodes[&dir]
            .caps
            .get(&client)
            .map(|c| c.issued())
            .unwrap_or(0);
        let excluded = if matches!(
            op,
            CEPH_MDS_OP_MKNOD
                | CEPH_MDS_OP_LINK
                | CEPH_MDS_OP_UNLINK
                | CEPH_MDS_OP_RENAME
                | CEPH_MDS_OP_MKDIR
                | CEPH_MDS_OP_RMDIR
                | CEPH_MDS_OP_SYMLINK
                | CEPH_MDS_OP_CREATE
        ) && !(creator && pre_issued & CEPH_CAP_FILE_EXCL != 0)
        {
            CEPH_CAP_FILE_SHARED | CEPH_CAP_FILE_EXCL
        } else {
            0
        };
        let mut st = self.inode_stat(dir, client, 0, true);
        if excluded != 0
            && let Some(cap) = self
                .inodes
                .get_mut(&dir)
                .and_then(|i| i.caps.get_mut(&client))
        {
            cap.issue(cap.pending() & !excluded);
            // The reply carries the trim (the client applies the trace
            // cap at this seq; a retry redelivers it), so the revocation
            // is confirmed without waiting for an ack.
            cap.confirm_receipt(cap.last_sent, cap.pending());
            st.cap.caps = cap.pending();
            st.cap.seq = cap.last_sent;
        }
        st
    }

    pub(crate) fn spec(&self, p: &Pending, result: i32) -> ReplySpec {
        ReplySpec {
            client: p.client,
            epoch: p.epoch,
            tid: p.req.tid,
            op: p.req.op.code(),
            result,
            dentry: None,
            target: None,
            mask: 0,
            extra: ReplyExtra::None,
            created_ino: None,
            issue_caps: true,
        }
    }

    pub(crate) fn materialize_reply(&mut self, s: ReplySpec) -> Reply {
        let dentry = match &s.dentry {
            Some((dir, name)) if self.inodes.contains_key(dir) => Some(DentryTrace {
                dir: self.dentry_dir_cap(*dir, s.client, s.op),
                dirfrag: self.dirfrag_info(*dir),
                name: name.clone(),
                lease: LeaseStat::default(),
            }),
            _ => None,
        };
        let target = match s.target {
            Some(t) if self.inodes.contains_key(&t) => {
                Some(self.inode_stat(t, s.client, s.mask, s.issue_caps))
            }
            _ => None,
        };
        let snap_realm = if !s.issue_caps {
            None
        } else {
            match (&target, &dentry) {
                (Some(t), _) => Some(t.cap.realm),
                (None, Some(d)) => Some(d.dir.cap.realm),
                _ => None,
            }
        };
        let snap_trace = snap_realm.map(|r| self.snap_trace(r)).unwrap_or_default();
        Reply {
            client: s.client,
            tid: s.tid,
            op: s.op,
            result: s.result,
            dentry,
            target,
            snap_realm,
            snap_trace,
            extra: s.extra,
            created_ino: s.created_ino,
        }
    }

    pub(crate) fn dirfrag_info(&self, dir: Ino) -> DirFragInfo {
        DirFragInfo {
            frag: 0,
            auth: if dir == CEPH_INO_ROOT { 0 } else { -1 },
            dist: Vec::new(),
        }
    }

    // ------------------------------------------------------------------
    // Waiting on uncommitted records

    /// True if none of `inos` has an uncommitted record; otherwise asks the
    /// journal to commit soon.
    ///
    /// `pending` is only meaningful while a record is still in `commits`.
    /// A leftover counter with an empty commit queue cannot become durable
    /// and must not park the caller forever.
    pub(crate) fn none_pending(&mut self, inos: &[Ino]) -> bool {
        if self.commits.is_empty() {
            return true;
        }
        let busy = inos
            .iter()
            .any(|i| self.inodes.get(i).is_some_and(|n| n.pending > 0));
        if busy {
            self.journal.flush();
        }
        !busy
    }

    /// True when this op may run while earlier records are still uncommitted.
    fn commits_allow(&mut self, op: &Op) -> bool {
        if self.commits.is_empty() {
            return true;
        }
        let depth = self.config.journal_pipeline_depth.max(1);
        if depth <= 1 {
            return false;
        }
        if !op.may_write() {
            return !self.read_conflicts_inflight(op);
        }
        depth > 1
            && self.commits.len() < depth
            && self.mutation_names_free(op)
            && (crate::g5_serve::pipelined_disjoint_dentry_op(op)
                || matches!(op, Op::Rename { .. }))
    }

    fn read_conflicts_inflight(&self, op: &Op) -> bool {
        match op {
            Op::Readdir { path, .. } => self.dir_observed_inflight(path.ino),
            Op::Lookup { path, .. } => {
                if let Some(name) = path.names.first() {
                    self.dentry_inflight(path.ino, name)
                } else {
                    self.ino_inflight(path.ino)
                }
            }
            Op::Getattr { path, .. } => {
                if let Some(name) = path.names.first() {
                    self.dentry_inflight(path.ino, name)
                } else if self
                    .inodes
                    .get(&path.ino)
                    .is_some_and(|inode| inode.is_dir())
                {
                    self.dir_observed_inflight(path.ino)
                } else {
                    self.ino_inflight(path.ino)
                }
            }
            _ => self
                .commits
                .iter()
                .any(|c| !c.dentries.is_empty() || !c.touched.is_empty()),
        }
    }

    fn mutation_names_free(&self, op: &Op) -> bool {
        match op {
            Op::Create { path, .. }
            | Op::Mkdir { path, .. }
            | Op::Symlink { path, .. }
            | Op::Mknod { path, .. }
            | Op::Unlink { path }
            | Op::Rmdir { path }
            | Op::Link { path, .. } => path
                .names
                .first()
                .is_none_or(|name| !self.dentry_inflight(path.ino, name)),
            Op::Rename { dst, src } => [src, dst].iter().all(|path| {
                path.names
                    .first()
                    .is_none_or(|name| !self.dentry_inflight(path.ino, name))
            }),
            _ => false,
        }
    }

    fn dentry_inflight(&self, dir: Ino, name: &[u8]) -> bool {
        self.commits
            .iter()
            .any(|c| c.dentries.iter().any(|(d, n)| *d == dir && n == name))
    }

    fn dir_has_inflight_dentry(&self, dir: Ino) -> bool {
        self.commits
            .iter()
            .any(|c| c.dentries.iter().any(|(d, _)| *d == dir))
    }

    /// A listing must not expose an uncommitted child or an uncommitted ancestor.
    fn dir_observed_inflight(&self, dir: Ino) -> bool {
        self.dir_has_inflight_dentry(dir)
            || self.ino_inflight(dir)
            || self.commits.iter().any(|c| {
                c.touched.iter().any(|ino| {
                    self.inodes
                        .get(ino)
                        .and_then(|inode| inode.parent.as_ref())
                        .is_some_and(|(parent, _)| *parent == dir)
                })
            })
    }

    fn ino_inflight(&self, ino: Ino) -> bool {
        self.commits.iter().any(|c| c.touched.contains(&ino))
    }

    /// A parked read or rename must stop new mutations in the directories it
    /// is waiting to observe, or a full pipeline never drains.
    pub(crate) fn parked_blocks_request(&self, incoming: &Request) -> bool {
        let depth = self.config.journal_pipeline_depth.max(1);
        let parked: Vec<_> = self.parked.iter().map(|p| (p.req.tid, &p.req)).collect();
        if crate::metadata_txn::parked_blocks_new_request(&parked, incoming, depth) {
            return true;
        }
        let Some(mutate) = crate::g5_serve::mutation_parent_dirs(&incoming.op) else {
            return false;
        };
        self.parked.iter().any(|p| {
            if matches!(p.req.op, Op::SetFileLock { .. })
                || crate::g5_serve::pipelined_disjoint_dentry_op(&p.req.op)
            {
                return false;
            }
            crate::g5_serve::observer_parent_dirs(&p.req.op)
                .iter()
                .any(|dir| mutate.contains(dir))
        })
    }

    /// Journal pipelining: parent dir may stay busy while distinct dentries overlap.
    pub(crate) fn none_pending_for_pipelined_parent(&mut self, dir: Ino) -> bool {
        self.none_pending_for_create(dir)
    }

    /// Distinct-name creates may overlap under G5-S journal pipelining.
    pub(crate) fn none_pending_for_create(&mut self, dir: Ino) -> bool {
        if self.config.journal_pipeline_depth > 1 {
            if self.inodes.get(&dir).is_some_and(|n| n.pending > 0) {
                self.journal.flush();
            }
            return true;
        }
        self.none_pending(&[dir])
    }

    // ------------------------------------------------------------------
    // Holds

    /// Register holds (once per request) and report whether all are
    /// satisfied by the clients' issued caps. Sends REVOKEs as needed.
    /// Directory create/mkdir under G5-S: journal may proceed before revokes finish.
    pub(crate) fn acquire_holds_create(
        &mut self,
        p: &mut Pending,
        dir: Ino,
        out: &mut Vec<Effect>,
    ) -> bool {
        let wanted = [(
            dir,
            HoldKind::DirWrlock {
                requester: p.client,
            },
        )];
        if self.config.journal_pipeline_depth <= 1 {
            return self.acquire_holds(p, &wanted, out);
        }
        let _ = self.acquire_holds(p, &wanted, out);
        // Publish waits for cap acks; journaling may overlap (G5-S).
        true
    }

    pub(crate) fn acquire_holds(
        &mut self,
        p: &mut Pending,
        wanted: &[(Ino, HoldKind)],
        out: &mut Vec<Effect>,
    ) -> bool {
        let mut new_inos = BTreeSet::new();
        for (ino, kind) in wanted {
            let have = p.holds.iter().any(|(hi, id)| {
                *hi == *ino
                    && self
                        .inodes
                        .get(hi)
                        .is_some_and(|i| i.holds.iter().any(|h| h.id == *id && h.kind == *kind))
            });
            if have {
                continue;
            }
            let id = self.next_hold_id;
            self.next_hold_id += 1;
            if let Some(i) = self.inodes.get_mut(ino) {
                i.holds.push(Hold { id, kind: *kind });
                p.holds.push((*ino, id));
                new_inos.insert(*ino);
            }
        }
        for ino in new_inos {
            self.eval_caps(ino, out);
        }
        // ceph-fuse holds its client lock across the outstanding request, so
        // it cannot ack a revoke until this reply is sent. The revoke is
        // already in `out`. Confirm the requester's own trim now. Other
        // clients still have to ack.
        for (ino, kind) in wanted {
            let excluded = Hold { id: 0, kind: *kind }.excluded_for(p.client);
            if excluded == 0 {
                continue;
            }
            let Some(cap) = self
                .inodes
                .get_mut(ino)
                .and_then(|i| i.caps.get_mut(&p.client))
            else {
                continue;
            };
            if cap.issued() & excluded == 0 {
                continue;
            }
            cap.confirm_receipt(cap.last_sent, cap.pending() & !excluded);
        }
        wanted
            .iter()
            .all(|(ino, kind)| self.hold_satisfied(*ino, *kind))
    }

    /// No client's issued caps violate the hold.
    ///
    /// A client blocked in SETFILELOCK on this inode does not flush it.
    /// Caps on every other inode still have to be revoked, so a size change
    /// cannot commit under a stale exclusive cap. A session that is not open
    /// cannot flush either.
    pub(crate) fn hold_satisfied(&self, ino: Ino, kind: HoldKind) -> bool {
        let Some(i) = self.inodes.get(&ino) else {
            return true;
        };
        let h = Hold { id: 0, kind };
        i.caps.iter().all(|(c, cap)| {
            self.caps_do_not_block_hold(*c, ino) || cap.issued() & h.excluded_for(*c) == 0
        })
    }

    /// True when a SETFILELOCK request is admitted and not finished.
    ///
    /// The wait is only in memory. A checkpoint cannot become quiescent while
    /// it remains, and the waiter finishes only when a later request runs.
    pub fn has_file_lock_wait(&self) -> bool {
        self.inflight
            .values()
            .any(|op| *op == CEPH_MDS_OP_SETFILELOCK)
            || self
                .parked
                .iter()
                .any(|p| matches!(p.req.op, Op::SetFileLock { .. }))
    }

    /// True when this admitted request is a file-lock wait.
    pub fn file_lock_retry(&self, client: ClientId, tid: u64) -> bool {
        self.inflight.get(&(client, tid)) == Some(&CEPH_MDS_OP_SETFILELOCK)
    }

    /// True when `client` is waiting for a file lock on `ino`.
    fn lock_wait_on(&self, client: ClientId, ino: Ino) -> bool {
        self.parked.iter().any(|p| {
            p.client == client
                && matches!(
                    &p.req.op,
                    Op::SetFileLock { path, .. } if self.resolve(path).ok() == Some(ino)
                )
        })
    }

    fn caps_do_not_block_hold(&self, client: ClientId, ino: Ino) -> bool {
        self.lock_wait_on(client, ino)
            || self
                .sessions
                .get(&client)
                .is_none_or(|s| s.state != SessionState::Open)
    }

    /// Park a request that must wait. A new file-lock wait can release a
    /// stat that was waiting on that client's caps, so retry the other
    /// parked requests once. A lock that is already the only waiter must
    /// not spin.
    fn park_wait(&mut self, p: Pending) {
        let wake = matches!(p.req.op, Op::SetFileLock { .. })
            && self
                .parked
                .iter()
                .any(|q| !matches!(q.req.op, Op::SetFileLock { .. }));
        self.parked.push_back(p);
        if wake {
            self.parked_ready = true;
        }
    }

    // ------------------------------------------------------------------
    // Transactions

    /// Mark an inode changed by the transaction: bump its version once,
    /// image it, and make other requests wait for the commit.
    pub(crate) fn touch(&mut self, txn: &mut Txn, ino: Ino) {
        if txn.touched.insert(ino)
            && !txn.imaged.contains(&ino)
            && let Some(i) = self.inodes.get_mut(&ino)
        {
            i.core.version += 1;
        }
        txn.imaged.insert(ino);
    }

    /// Image an inode whose aggregate stats changed (no waiting for others).
    pub(crate) fn image(&mut self, txn: &mut Txn, ino: Ino) {
        if !txn.imaged.contains(&ino)
            && !txn.touched.contains(&ino)
            && let Some(i) = self.inodes.get_mut(&ino)
        {
            i.core.version += 1;
        }
        txn.imaged.insert(ino);
    }

    /// Submit a transaction for the request `p` (or for a cap message when
    /// `p` is `None`), deferring its effects until commit.
    pub(crate) fn submit(
        &mut self,
        txn: Txn,
        p: Option<&mut Pending>,
        out: &mut Vec<Effect>,
    ) -> JournalSeq {
        let Txn {
            mut rec,
            touched,
            imaged,
            mut deferred,
        } = txn;
        for d in &mut deferred {
            let job = match d {
                Deferred::Truncate { ino } => self.inodes.get(ino).map(|i| {
                    (
                        *ino,
                        LifecycleKind::Truncate {
                            layout: i.core.layout.clone(),
                            from: i.core.truncate_from,
                            size: i.core.truncate_size,
                            truncate_seq: i.core.truncate_seq,
                        },
                    )
                }),
                Deferred::RecoverFileSize {
                    ino,
                    layout,
                    max_size,
                } => self.inodes.get(ino).map(|i| {
                    (
                        *ino,
                        LifecycleKind::RecoverSize {
                            layouts: self.job_layouts(*ino, layout),
                            max_size: *max_size,
                            inode_version: i.core.version,
                            truncate_seq: i.core.truncate_seq,
                        },
                    )
                }),
                _ => None,
            };
            if let Some((ino, kind)) = job {
                let job = LifecycleIntent {
                    id: self.next_job_id,
                    ino,
                    kind,
                };
                self.next_job_id += 1;
                rec.lifecycle_intents.push(job.clone());
                *d = Deferred::StartJob(job);
            }
        }
        // Retry preflight charges both image vectors by their exact capacity.
        rec.inodes.reserve_exact(imaged.len());
        for ino in &imaged {
            if let Some(i) = self.inodes.get(ino) {
                rec.inodes.push(i.core.clone());
            }
        }
        // A remaining writer may flush while acknowledging the recovery
        // recall. Supersede the probe guard atomically with that flush.
        if self.stepping && rec.kind == RecordKind::CapUpdate {
            for old in self.jobs.values() {
                if let LifecycleKind::RecoverSize {
                    layouts, max_size, ..
                } = &old.kind
                    && let Some(core) = rec.inodes.iter().find(|i| i.ino == old.ino)
                {
                    let job = LifecycleIntent {
                        id: self.next_job_id,
                        ino: old.ino,
                        kind: LifecycleKind::RecoverSize {
                            layouts: layouts.clone(),
                            max_size: (*max_size).max(core.max_client_range()),
                            inode_version: core.version,
                            truncate_seq: core.truncate_seq,
                        },
                    };
                    self.next_job_id += 1;
                    rec.completed_jobs.push(old.id);
                    rec.lifecycle_intents.push(job.clone());
                    deferred.push(Deferred::StartJob(job));
                }
            }
        }
        // Locate every image before the size check charges the record.
        rec.inode_locations = rec.inodes.iter().map(|i| self.location_of(i.ino)).collect();
        let images = rec.inodes.clone();
        let dentries = rec
            .dentries
            .iter()
            .map(|d| (d.dir, d.name.clone()))
            .collect();
        let purged = rec.purged.clone();
        let jobs = rec.lifecycle_intents.clone();
        let completed_jobs = rec.completed_jobs.clone();
        let closed = rec.closed_sessions.clone();
        let completed_request = rec.completed_request.clone();
        let reply_hold = p
            .as_ref()
            .and_then(|p| p.completed.as_ref().and_then(|c| c.reply_target_ino));
        if self.is_failed() {
            out.clear();
            return 0;
        }
        if self.stepping {
            let Some(permit) = self.step_permit.take() else {
                self.fail(JournalError::Capacity);
                out.clear();
                return 0;
            };
            if rec.size_bound() > permit.max_record_bytes.min(self.config.max_record_bytes) {
                self.fail(JournalError::RecordTooLarge);
                out.clear();
                return 0;
            }
        }
        if self.config.metadata_txn_mode >= crate::metadata_txn::MetadataTxnMode::EnforcePlan
            && let Some(p) = p.as_ref()
        {
            let ctx = crate::metadata_txn::PlanContext::new(p.req.tid, |_| 0);
            if let Ok(txn) = crate::metadata_txn::ClientOpPlanner::plan_request(&ctx, &p.req) {
                crate::metadata_txn::runtime::stamp_record(&mut rec, &txn);
            }
        }
        let seq = match self.journal.submit(rec) {
            Ok(seq) if Some(seq) == self.submitted_seq.checked_add(1) => seq,
            Ok(_) => {
                self.fail(JournalError::Corrupt);
                out.clear();
                return 0;
            }
            Err(error) => {
                self.fail(error);
                out.clear();
                return 0;
            }
        };
        self.submitted_seq = seq;
        let mut touched_live = Vec::new();
        for ino in touched {
            if let Some(i) = self.inodes.get_mut(&ino) {
                i.pending += 1;
                touched_live.push(ino);
            }
        }
        let (holds, request) = match p {
            Some(p) => (std::mem::take(&mut p.holds), Some((p.client, p.req.tid))),
            None => (Vec::new(), None),
        };
        // Holds move into the commit queue; drop inode pins so pipelined
        // distinct-name creates are not blocked on an uncommitted predecessor.
        for (ino, id) in &holds {
            if let Some(i) = self.inodes.get_mut(ino) {
                i.holds.retain(|h| h.id != *id);
            }
        }
        let queued = self.commits.len() + 1;
        if queued > self.uncommitted_peak {
            self.uncommitted_peak = queued;
        }
        self.commits.push_back(PendingCommit {
            seq,
            images,
            purged,
            jobs,
            completed_jobs,
            closed,
            touched: touched_live,
            dentries,
            holds,
            deferred,
            request,
            completed_request,
            reply_hold,
        });
        if !self.stepping {
            self.process_commits(out);
        }
        seq
    }

    /// Release the effects of every committed record, in order.
    /// `MDCache::broadcast_quota_to_client`, after the usage record is durable.
    fn push_quota(&mut self, ino: Ino, out: &mut Vec<Effect>) {
        let Some(core) = self.committed_inodes.get(&ino).cloned() else {
            return;
        };
        let holders: Vec<ClientId> = self
            .inodes
            .get(&ino)
            .map(|inode| inode.caps.keys().copied().collect())
            .unwrap_or_default();
        if !core.quota.is_enabled() {
            let stale: Vec<ClientId> = self
                .quota_sent
                .keys()
                .filter(|(id, _)| *id == ino)
                .map(|(_, client)| *client)
                .collect();
            for client in stale {
                self.quota_sent.remove(&(ino, client));
                if holders.contains(&client) {
                    out.push(Effect::Quota {
                        client,
                        ino,
                        rstat: core.rstat,
                        quota: core.quota,
                    });
                }
            }
            return;
        }
        let rsize = core.rstat.rfiles + core.rstat.rsubdirs;
        let rbytes = core.rstat.rbytes;
        for client in holders {
            let (last_rsize, last_rbytes) = self
                .quota_sent
                .get(&(ino, client))
                .copied()
                .unwrap_or((0, 0));
            if last_rsize == rsize && last_rbytes == rbytes {
                continue;
            }
            if !quota_crossed(core.quota, rsize, rbytes, last_rsize, last_rbytes) {
                continue;
            }
            self.quota_sent.insert((ino, client), (rsize, rbytes));
            out.push(Effect::Quota {
                client,
                ino,
                rstat: core.rstat,
                quota: core.quota,
            });
        }
    }

    fn process_commits(&mut self, out: &mut Vec<Effect>) {
        if self.is_failed() {
            return;
        }
        let committed = self.journal.committed_seq();
        if committed > self.submitted_seq {
            self.fail(JournalError::Corrupt);
            out.clear();
            return;
        }
        while self.commits.front().is_some_and(|c| c.seq <= committed) {
            // End retained transaction/copy/materialization use. This also
            // covers this record's canonical/reference/metadata releases.
            if !self.retry_capacity_released() {
                out.clear();
                return;
            }
            let c = self.commits.pop_front().unwrap();
            for image in c.images {
                self.committed_inodes.insert(image.ino, image);
            }
            for ino in c.purged {
                self.committed_inodes.remove(&ino);
            }
            self.durable_seq = c.seq;
            self.pressure_ready = !self.pressure_wait.is_empty();
            if let Some(done) = c.completed_request
                && self.session_matches(done.client, done.session_incarnation)
            {
                self.commit_retry_completion(done);
            }
            for job in c.jobs {
                self.jobs.insert(job.id, job);
            }
            for id in c.completed_jobs {
                if let Some(job) = self.jobs.remove(&id)
                    && self.grants_released()
                {
                    self.purge_queue.insert(job.ino);
                }
            }
            for key in c.closed {
                self.cleanup_receipts.insert(key, c.seq);
                if self.session_matches(key.client, key.incarnation) {
                    self.retire_retry_session(key);
                    self.sessions.remove(&key.client);
                    self.evicting.remove(&key.client);
                }
                self.reconnected.retain(|(k, _), _| *k != key);
                self.reconnect_complete.remove(&key);
                self.notices
                    .push(EngineNotice::SessionCleanupCommitted { key, seq: c.seq });
            }
            let mut eval: BTreeSet<Ino> = BTreeSet::new();
            for ino in &c.touched {
                if let Some(i) = self.inodes.get_mut(ino) {
                    i.pending = i.pending.saturating_sub(1);
                    eval.insert(*ino);
                }
            }
            for (ino, id) in &c.holds {
                if let Some(i) = self.inodes.get_mut(ino) {
                    i.holds.retain(|h| h.id != *id);
                    eval.insert(*ino);
                }
            }
            if let Some(key) = c.request {
                self.inflight.remove(&key);
            }
            for d in c.deferred {
                self.release_deferred(d, out);
            }
            for ino in eval {
                self.eval_caps(ino, out);
                if self.grants_released() {
                    self.push_quota(ino, out);
                }
                if self.stepping && self.grants_released() {
                    self.purge_queue.insert(ino);
                } else if !self.stepping {
                    self.maybe_purge_stray(ino, out);
                }
            }
        }
    }

    fn release_deferred(&mut self, d: Deferred, out: &mut Vec<Effect>) {
        match d {
            Deferred::Reply(spec) => {
                if self.session_matches(spec.client, spec.epoch) {
                    let r = self.materialize_reply(spec);
                    out.push(Effect::Reply(r));
                }
            }
            Deferred::FlushAck {
                client,
                epoch,
                ino,
                cap_id,
                seq,
                caps,
                dirty,
                flush_tid,
                oldest_flush_tid,
            } => {
                if !self.session_matches(client, epoch) {
                    return;
                }
                let issue_seq = self
                    .inodes
                    .get(&ino)
                    .and_then(|i| i.caps.get(&client))
                    .map(|c| c.last_issue)
                    .unwrap_or(0);
                let caps = if self.grants_released() {
                    caps
                } else {
                    caps & self.effective_caps(ino, client)
                };
                out.push(Effect::Caps(CapMessage {
                    client,
                    op: CEPH_CAP_OP_FLUSH_ACK,
                    ino,
                    realm: 0,
                    cap_id,
                    seq,
                    issue_seq,
                    caps,
                    wanted: 0,
                    dirty,
                    mseq: 0,
                    flush_tid,
                    oldest_flush_tid,
                    inode: None,
                }));
            }
            Deferred::CompleteFlush { client, epoch, tid } => {
                if self.session_matches(client, epoch)
                    && let Some(session) = self.sessions.get_mut(&client)
                    && tid >= session.oldest_flush_tid
                {
                    session.completed_flushes.insert(tid);
                }
            }
            Deferred::ShareMaxSize { ino, clients } => {
                for c in clients {
                    self.send_max_size_grant(ino, c, out);
                }
            }
            Deferred::Truncate { ino } => self.send_truncate(ino, out),
            Deferred::RealmSplit { realm } => self.send_realm_split(realm, out),
            Deferred::RecoverFileSize {
                ino,
                layout,
                max_size,
            } => out.push(Effect::RecoverFileSize {
                ino,
                layout,
                max_size,
            }),
            Deferred::StartJob(job) => self.emit_job(&job, out),
        }
    }

    /// The journal committed more records: release their effects. Call after
    /// an asynchronous journal reports progress (with [`MemJournal`] in
    /// manual mode, after `commit_upto`).
    ///
    /// [`MemJournal`]: crate::journal::MemJournal
    pub fn journal_committed(&mut self) -> Vec<Effect> {
        if self.is_failed() {
            return Vec::new();
        }
        let mut out = Vec::new();
        self.process_commits(&mut out);
        self.run_parked(&mut out);
        out
    }

    /// Periodic work: ask the journal to commit what is pending (bounded
    /// durability lag) and retry waiting requests.
    pub fn tick(&mut self) -> Vec<Effect> {
        if self.is_failed() {
            return Vec::new();
        }
        if !self.commits.is_empty() {
            self.journal.flush();
        }
        let mut out = Vec::new();
        self.process_commits(&mut out);
        self.run_parked(&mut out);
        out
    }

    /// Cache-pressure recall hints for sessions holding more caps than
    /// `max_caps_per_client` (`Server::recall_client_state`, reduced).
    pub fn recall_hints(&self) -> Vec<Effect> {
        if self.is_failed() {
            return Vec::new();
        }
        let limit = self.config.max_caps_per_client;
        self.sessions
            .values()
            .filter(|s| s.num_caps() as u64 > limit)
            .map(|s| Effect::Recall {
                client: s.client,
                max_caps: limit,
            })
            .collect()
    }

    /// Allocate an inode number.
    pub(crate) fn alloc_ino(&mut self, txn: &mut Txn) -> Result<Ino, Errno> {
        let ino = self.ino_alloc.alloc().ok_or(Errno::ENOSPC)?;
        txn.rec.allocated.push(ino);
        txn.rec.ino_alloc = Some(self.ino_alloc.state());
        Ok(ino)
    }

    /// Record a successful mutation in the completed-request table (in the
    /// same record) and defer adding it to the session until commit.
    pub(crate) fn complete_request(
        &self,
        p: &Pending,
        txn: &mut Txn,
        created_ino: Option<Ino>,
        reply_target_ino: Option<Ino>,
    ) {
        let cr = CompletedRequest {
            client: p.client,
            session_incarnation: p.epoch,
            tid: p.req.tid,
            op: p.req.op.code(),
            result: 0,
            created_ino,
            oldest_client_tid: p.req.oldest_client_tid,
            reply_target_ino,
        };
        txn.rec.completed_request = Some(cr);
    }
}

/// `Locker::calc_new_max_size`: the next writeable range for a file of
/// `size` bytes.
pub(crate) fn calc_new_max_size(layout: &FileLayout, size: u64, max_inc_objs: u64) -> u64 {
    let mut new_max = (size + 1) << 1;
    if max_inc_objs > 0 {
        let inc = max_inc_objs.saturating_mul(u64::from(layout.object_size));
        new_max = new_max.min(size.saturating_add(inc));
    }
    let period = layout.period();
    if period == 0 {
        return new_max;
    }
    new_max.div_ceil(period) * period
}

fn quota_crossed(quota: Quota, rsize: i64, rbytes: i64, last_rsize: i64, last_rbytes: i64) -> bool {
    if quota.max_files > 0 {
        if rsize >= quota.max_files {
            return true;
        }
        if (last_rsize.abs_diff(quota.max_files) >> 4) < last_rsize.abs_diff(rsize) {
            return true;
        }
    }
    if quota.max_bytes > 0 {
        let near = quota.max_bytes - (quota.max_bytes >> 3);
        if rbytes > near {
            return true;
        }
        if (last_rbytes.abs_diff(quota.max_bytes) >> 4) < last_rbytes.abs_diff(rbytes) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EngineInput, MemJournal, Op, RecordPermit, Request, SessionKey, StepState};

    #[test]
    fn g5s_pipelined_mkdir_pair() {
        let mut config = EngineConfig::default();
        config.journal_pipeline_depth = 3;
        let mut e = Engine::new(config, MemJournal::manual());
        let boot = e.journal().last_seq();
        e.journal_mut().commit_upto(boot);
        e.journal_committed();
        e.open_session(1);
        e.open_session(2);
        let permit = || {
            Some(RecordPermit {
                max_record_bytes: 1 << 20,
            })
        };
        let epoch1 = e.session(1).unwrap().epoch;
        let epoch2 = e.session(2).unwrap().epoch;
        let s1 = e
            .step(
                Some(EngineInput::Request {
                    key: SessionKey {
                        client: 1,
                        incarnation: epoch1,
                    },
                    request: Request::new(
                        1,
                        Op::Mkdir {
                            path: FilePath::child(CEPH_INO_ROOT, "a"),
                            mode: 0o755,
                            xattrs: XattrMap::new(),
                            ino: 0,
                        },
                    ),
                }),
                permit(),
            )
            .unwrap();
        assert!(matches!(s1.state, StepState::WaitingCommit(_)));
        assert_eq!(e.parked.len(), 0, "{:?}", e.parked_op_codes());
        let s2 = e.step(
            Some(EngineInput::Request {
                key: SessionKey {
                    client: 2,
                    incarnation: epoch2,
                },
                request: Request::new(
                    2,
                    Op::Mkdir {
                        path: FilePath::child(CEPH_INO_ROOT, "b"),
                        mode: 0o755,
                        xattrs: XattrMap::new(),
                        ino: 0,
                    },
                ),
            }),
            permit(),
        );
        eprintln!(
            "s2={s2:?} seq={} parked={:?} depth={}",
            e.journal().last_seq(),
            e.parked_op_codes(),
            e.config.journal_pipeline_depth
        );
        assert!(s2.is_ok());
        assert_eq!(
            e.journal().last_seq(),
            boot + 2,
            "second mkdir should journal"
        );
    }

    #[test]
    fn max_size_rounding() {
        let l = FileLayout::default_for_pool(1);
        assert_eq!(calc_new_max_size(&l, 0, 1024), 4 << 20);
        assert_eq!(calc_new_max_size(&l, 3 << 20, 1024), 8 << 20);
        // Growth is capped at 1024 objects beyond the size.
        let big = 100u64 << 30;
        assert_eq!(calc_new_max_size(&l, big, 1024), big + (4u64 << 30));
    }
}
