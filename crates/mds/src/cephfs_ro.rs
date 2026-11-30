//! Serve an existing CephFS file system read-only, until the Ceph write path
//! is connected (`current/ceph-ondisk-compat.md`).
//!
//! Nothing here writes. [`read_op`] builds the only operations this module
//! sends, and refuses any that is not a plain read. The worker keeps sessions
//! in memory and fails on a record that changes the namespace. The daemon
//! gives a read-only server no data-pool handle, so purge, truncate and size
//! recovery cannot run.

use std::collections::{BTreeMap, HashMap};

use cephfs::inode::NOSNAP;
use cephfs::load::{Link, Namespace, Omap, Source, load};
use cephfs::{Inode, InodeStore};
use denc::Bytes;
use engine::durability::CheckpointInode;
use engine::ino::InoAllocState;
use engine::inode::{Dentry, DentryKey, InodeCore};
use engine::{EngineCheckpoint, InoRange, JournalRecord, SessionKey, Timestamp};
use osdc::ObjectOperation;
use osdc::ops::op;
use tokio::sync::mpsc;

use crate::persistence::{
    Command, CommandKind, Event, EventKind, Gate, Loaded, SessionLifecycle, SessionRecord, Start,
    StoreError,
};
use crate::pool::{Backend, PoolListing};

/// Numbers below this are MDS-private (`MDS_INO_SYSTEM_BASE`).
const SYSTEM_BASE: u64 = 0x1000;
const ROOT: u64 = 1;
/// `InoAllocState::floor` limit (2^48).
const INO_LIMIT: u64 = 1 << 48;
const OMAP_PAGE: u64 = 1024;

/// The metadata pool, read into memory.
#[derive(Default)]
pub struct Pool(BTreeMap<String, (Bytes, Omap)>);

impl Pool {
    #[cfg(test)]
    pub fn insert(&mut self, name: &str, data: Bytes, omap: Omap) {
        self.0.insert(name.into(), (data, omap));
    }
}

impl Source for Pool {
    fn data(&self, object: &str) -> Result<Option<Bytes>, cephfs::load::Error> {
        Ok(self.0.get(object).map(|o| o.0.clone()))
    }
    fn omap_header(&self, _: &str) -> Result<Option<Bytes>, cephfs::load::Error> {
        // Only the tables need it, and this server refuses sessions.
        Ok(None)
    }
    fn omap(&self, object: &str) -> Result<Option<Omap>, cephfs::load::Error> {
        Ok(self.0.get(object).map(|o| o.1.clone()))
    }
}

/// The single gate to the pool: an allow-list, not a list of writes.
pub async fn read_op<B: Backend>(
    backend: &B,
    object: &str,
    operation: ObjectOperation,
) -> Result<osdc::OpReply, StoreError> {
    let plain = |o: &osdc::OsdOp| matches!(o.op, op::READ | op::STAT | op::OMAPGETVALS);
    if operation.ops.is_empty() || !operation.ops.iter().all(plain) {
        return Err(StoreError::WrongFormat);
    }
    backend.operate(object, operation).await
}

async fn read_pool<B: Backend + PoolListing>(
    backend: &B,
    gate: &mut Gate,
) -> Result<Pool, StoreError> {
    let mut pool = Pool::default();
    let mut cursor = None;
    loop {
        gate.wait(false).await?;
        let page = backend
            .list_pool_page(cursor, 1024, 1 << 20)
            .await
            .map_err(|_| StoreError::Io)?;
        for o in page.objects {
            // Metadata objects have no namespace and no locator.
            if !o.namespace.is_empty() || !o.locator.is_empty() {
                return Err(StoreError::Corrupt);
            }
            let name = String::from_utf8(o.name).map_err(|_| StoreError::Corrupt)?;
            pool.0.entry(name).or_default();
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    for (name, (data, omap)) in &mut pool.0 {
        gate.wait(false).await?;
        let mut op = ObjectOperation::new();
        op.read(0, 0);
        *data = read_op(backend, name, op).await?.out(0);
        let mut after = Vec::new();
        loop {
            let mut op = ObjectOperation::new();
            op.omap_get_vals(&after, b"", OMAP_PAGE);
            let reply = read_op(backend, name, op).await?;
            let (values, more) = osdc::ops::decode_omap_vals(&reply.out(0), OMAP_PAGE)
                .map_err(|_| StoreError::Corrupt)?;
            let last = values.keys().next_back().cloned();
            omap.extend(values.into_iter().map(|(k, v)| (k.to_vec(), v)));
            match last {
                Some(l) if more => after = l.to_vec(),
                _ => break,
            }
        }
    }
    Ok(pool)
}

fn time(t: denc::UTime) -> Timestamp {
    Timestamp::new(t.sec, t.nsec)
}

fn core(s: &InodeStore) -> Result<InodeCore, String> {
    let i: &Inode = &s.inode;
    let no = |what: &str| Err(format!("inode {:x}: {what} is not supported", i.ino));
    if !i.inline_data.is_empty() {
        return no("inline data");
    }
    if !i.fscrypt_auth.is_empty() || !i.fscrypt_file.is_empty() {
        return no("fscrypt");
    }
    if i.truncate_pending != 0 {
        return no("a pending truncate");
    }
    // A client may still hold data that its size does not show.
    if !i.client_ranges.is_empty() {
        return no("a file open for writing");
    }
    let mut c = InodeCore::new(i.ino, i.mode, i.uid, i.gid, time(i.ctime));
    c.nlink = i.nlink;
    c.rdev = i.rdev;
    c.size = if i.is_dir() { 0 } else { i.size };
    c.max_size_ever = i.max_size_ever;
    c.truncate_seq = i.truncate_seq;
    c.truncate_size = i.truncate_size;
    c.truncate_from = i.truncate_from;
    c.mtime = time(i.mtime);
    c.atime = time(i.atime);
    c.btime = time(i.btime);
    c.change_attr = i.change_attr;
    c.version = i.version.max(1);
    c.time_warp_seq = i.time_warp_seq;
    c.layout = engine::FileLayout {
        stripe_unit: i.layout.stripe_unit,
        stripe_count: i.layout.stripe_count,
        object_size: i.layout.object_size,
        pool_id: i.layout.pool_id,
        pool_ns: String::from_utf8(i.layout.pool_ns.clone())
            .map_err(|_| format!("inode {:x}: pool namespace", i.ino))?,
    };
    if i.is_dir() && i.dir_layout[0] != 0 {
        c.dir_hash = i.dir_layout[0];
    }
    c.xattrs = s.xattrs.iter().cloned().collect();
    c.xattr_version = i.xattr_version.max(1);
    c.symlink = s.symlink.clone();
    c.dirstat.mtime = time(i.dirstat.mtime);
    c.dirstat.change_attr = i.dirstat.change_attr;
    c.rstat.rctime = time(i.rstat.rctime);
    c.rstat.rbytes = i.rstat.rbytes;
    c.rstat.rfiles = i.rstat.rfiles;
    c.rstat.rsubdirs = i.rstat.rsubdirs;
    c.rstat.rsnaps = i.rstat.rsnaps;
    c.quota.max_bytes = i.quota_max_bytes;
    c.quota.max_files = i.quota_max_files;
    c.export_pin = i.export_pin;
    c.inline_version = i.inline_version;
    Ok(c)
}

/// The head of the tree below `/` as engine state. Strays stay out, except as
/// the inode of a hard link: a linked inode whose primary name was removed.
pub fn checkpoint(ns: &Namespace) -> Result<EngineCheckpoint, String> {
    let mut heads: HashMap<u64, &InodeStore> = HashMap::new();
    let mut named: BTreeMap<u64, (u64, &[u8])> = BTreeMap::new();
    let mut remote: BTreeMap<u64, Vec<(u64, &[u8])>> = BTreeMap::new();
    for e in ns.dirs.values().flatten() {
        if let (key, Link::Primary(s)) = (e.0, &e.1.link)
            && key.1 == NOSNAP
            && heads.insert(s.inode.ino, s).is_some()
        {
            return Err(format!("inode {:x} has two primary names", s.inode.ino));
        }
    }
    let root = ns.roots.get(&ROOT).ok_or("no root inode")?;
    let (mut todo, mut dirs) = (vec![ROOT], Vec::new());
    while let Some(dir) = todo.pop() {
        dirs.push(dir);
        for ((name, last), e) in ns.dirs.get(&dir).into_iter().flatten() {
            if *last != NOSNAP {
                continue;
            }
            match &e.link {
                Link::Primary(s) => {
                    named.insert(s.inode.ino, (dir, name));
                    if s.inode.is_dir() {
                        todo.push(s.inode.ino);
                    }
                }
                Link::Remote { ino, .. } => remote.entry(*ino).or_default().push((dir, name)),
                Link::Null => {}
            }
        }
    }
    // A hard link whose inode is a stray: one of its names becomes primary.
    for (ino, links) in &mut remote {
        if !named.contains_key(ino) {
            if !heads.contains_key(ino) {
                return Err(format!("hard link to missing inode {ino:x}"));
            }
            named.insert(*ino, links.remove(0));
        }
    }
    let mut inodes: BTreeMap<u64, CheckpointInode> = BTreeMap::new();
    let mut add = |s: &InodeStore, parent: Option<(u64, &[u8])>| -> Result<(), String> {
        let links = remote.get(&s.inode.ino).into_iter().flatten();
        let i = CheckpointInode {
            core: core(s)?,
            entries: Vec::new(),
            parent: parent.map(|(d, n)| (d, n.to_vec())),
            remote_links: links.map(|(d, n)| (*d, n.to_vec())).collect(),
        };
        inodes.insert(s.inode.ino, i);
        Ok(())
    };
    add(root, None)?;
    for (ino, place) in &named {
        if *ino < SYSTEM_BASE {
            return Err(format!("private inode {ino:x} is in the tree"));
        }
        add(heads[ino], Some(*place))?;
    }
    let names = |m: &BTreeMap<u64, Vec<(u64, &[u8])>>| -> Vec<(u64, u64, Vec<u8>, bool)> {
        m.iter()
            .flat_map(|(i, l)| l.iter().map(|(d, n)| (*d, *i, n.to_vec(), false)))
            .collect()
    };
    let mut all = names(&remote);
    all.extend(named.iter().map(|(i, (d, n))| (*d, *i, n.to_vec(), true)));
    for (dir, ino, name, primary) in all {
        let is_dir = inodes[&ino].core.is_dir();
        let d = inodes
            .get_mut(&dir)
            .ok_or_else(|| format!("directory {dir:x} is missing"))?;
        let key = DentryKey::new(d.core.dir_hash, &name);
        d.entries.push((key, Dentry { ino, primary }));
        let n = if is_dir {
            &mut d.core.dirstat.nsubdirs
        } else {
            &mut d.core.dirstat.nfiles
        };
        *n += 1;
    }
    for i in inodes.values_mut() {
        i.entries.sort_by(|a, b| a.0.cmp(&b.0));
        i.remote_links.sort();
    }
    Ok(EngineCheckpoint {
        covered_seq: 0,
        inodes: inodes.into_values().collect(),
        // Nothing may be allocated: no free range.
        ino_alloc: InoAllocState {
            free: Vec::new(),
            delegated: Vec::new(),
            floor: INO_LIMIT,
        },
        sessions: Vec::new(),
        jobs: Vec::new(),
        next_job_id: 1,
        last_cap_id: 0,
        cleanup_receipts: Vec::new(),
    })
}

/// Load the pool, or say why it cannot be served.
pub fn load_pool(pool: &Pool) -> Result<EngineCheckpoint, String> {
    // Sessions of the old MDS may hold unwritten data. They need reconnect.
    for (name, (_, omap)) in &pool.0 {
        if name.ends_with("_sessionmap") && !omap.is_empty() {
            return Err(format!("{name} holds {} client sessions", omap.len()));
        }
        // One rank only: `mds<N>_` tables of another rank.
        if name.strip_prefix("mds").is_some_and(|n| {
            let rank: String = n.chars().take_while(char::is_ascii_digit).collect();
            !rank.is_empty() && rank != "0"
        }) {
            return Err(format!("{name} belongs to another rank"));
        }
    }
    let (ns, journal, overlay) = load(pool).map_err(|e| e.to_string())?;
    if overlay.events.keys().any(|k| k.starts_with("session")) {
        return Err("the journal holds client session events".into());
    }
    tracing::info!(
        events = journal.events.len(),
        fragments = ns.fragments,
        "read an existing CephFS file system"
    );
    checkpoint(&ns)
}

/// The store worker of a read-only rank.
pub async fn worker<B: Backend + PoolListing + Sync + Send + 'static>(
    backend: B,
    start: Start,
    mut gate: Gate,
    mut commands: mpsc::Receiver<Command>,
    events: mpsc::Sender<Event>,
) {
    let membership = gate.expected;
    let owner = start.owner;
    let send = async |operation, owner, kind| {
        let event = Event {
            membership,
            owner,
            operation,
            kind,
        };
        events.send(event).await.is_ok()
    };
    let loaded = async {
        // A new file system has nothing to read, and creating one is a write.
        if start.creating {
            return Err(StoreError::WrongFormat);
        }
        let pool = read_pool(&backend, &mut gate).await?;
        // Decoding is pure CPU work over the whole namespace.
        let state = tokio::task::spawn_blocking(move || load_pool(&pool))
            .await
            .map_err(|_| StoreError::Io)?;
        gate.wait(false).await?;
        state.map_err(|reason| {
            tracing::error!(reason, "cannot serve this file system");
            StoreError::WrongFormat
        })
    }
    .await;
    let state = match loaded {
        Ok(state) => state,
        Err(e) => {
            send(start.operation, None, EventKind::Failed(e)).await;
            return;
        }
    };
    let loaded = Loaded {
        owner,
        tail: 0,
        state,
        records: Vec::new(),
        sessions: Vec::new(),
        // Valid but never used: the allocator has no free range.
        initial_range: InoRange::new(1 << 40, 1),
        barrier: start.failure_epoch,
    };
    if !send(
        start.operation,
        Some(owner),
        EventKind::Loaded(Box::new(loaded)),
    )
    .await
    {
        return;
    }
    let (mut tail, mut next) = (0, 1);
    let mut open: HashMap<u64, SessionKey> = HashMap::new();
    while let Some(command) = commands.recv().await {
        if command.owner != owner {
            continue;
        }
        let kind = match gate.wait(false).await {
            Err(e) => EventKind::Failed(e),
            Ok(()) => match command.kind {
                CommandKind::Append { first, records } => accept(&mut tail, first, &records),
                CommandKind::Open(identity) => {
                    let key = SessionKey {
                        client: identity.client,
                        incarnation: next,
                    };
                    next += 1;
                    open.insert(identity.client, key);
                    EventKind::Opened(SessionRecord {
                        key,
                        identity,
                        lifecycle: SessionLifecycle::Open,
                        cleanup_seq: None,
                    })
                }
                CommandKind::Closing(key) => EventKind::Closing(key),
                CommandKind::Closed { key, cleanup_seq } => {
                    open.remove(&key.client);
                    EventKind::Closed { key, cleanup_seq }
                }
            },
        };
        let failed = matches!(kind, EventKind::Failed(_));
        if !send(command.operation, Some(owner), kind).await || failed {
            return;
        }
    }
}

/// Accept session bookkeeping in memory. Any change of the file system is a
/// bug in the layers above and stops the daemon before a client sees it.
fn accept(tail: &mut u64, first: u64, records: &[JournalRecord]) -> EventKind {
    if first != *tail + 1 || records.is_empty() {
        return EventKind::Failed(StoreError::Corrupt);
    }
    for r in records {
        if !r.inodes.is_empty()
            || !r.dentries.is_empty()
            || !r.purged.is_empty()
            || !r.allocated.is_empty()
            || !r.lifecycle_intents.is_empty()
            || r.client_flush.is_some()
        {
            tracing::error!(kind = ?r.kind, "a read-only rank produced a change");
            return EventKind::Failed(StoreError::WrongFormat);
        }
    }
    *tail += records.len() as u64;
    EventKind::Committed(*tail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cephfs::dentry::make_key;
    use cephfs::inode::{FragInfo, Layout, MAGIC, NestInfo};
    use cephfs::journal::Header;
    use cephfs::{Dentry as DiskDentry, DentryValue};
    use denc::{BytesMut, Encode, encode_to_bytes};

    fn inode(ino: u64, mode: u32) -> InodeStore {
        let t = denc::UTime { sec: 100, nsec: 5 };
        let inode = Inode {
            ino,
            rdev: 0,
            ctime: t,
            mode,
            uid: 7,
            gid: 8,
            nlink: 1,
            dir_layout: [2, 0, 0, 0, 0, 0, 0, 0],
            layout: Layout {
                stripe_unit: 1 << 22,
                stripe_count: 1,
                object_size: 1 << 22,
                pool_id: 4,
                pool_ns: vec![],
            },
            size: 10,
            truncate_seq: 1,
            truncate_size: u64::MAX,
            truncate_from: 0,
            truncate_pending: 0,
            mtime: t,
            atime: t,
            time_warp_seq: 0,
            client_ranges: vec![],
            dirstat: FragInfo::default(),
            rstat: NestInfo::default(),
            accounted_rstat: NestInfo::default(),
            version: 9,
            file_data_version: 0,
            xattr_version: 1,
            backtrace_version: 0,
            old_pools: vec![],
            max_size_ever: 0,
            inline_version: u64::MAX,
            inline_data: vec![],
            quota_max_bytes: 0,
            quota_max_files: 0,
            stray_prior_path: vec![],
            last_scrub_version: 0,
            last_scrub_stamp: t,
            btime: t,
            change_attr: 0,
            export_pin: -1,
            export_ephemeral_random_pin: 0.0,
            flags: 0,
            fscrypt_auth: vec![],
            fscrypt_file: vec![],
            fscrypt_last_block: vec![],
            tail: Bytes::new(),
            struct_v: 19,
        };
        InodeStore {
            inode,
            symlink: vec![],
            dirfragtree: vec![],
            xattrs: vec![],
            snap_blob: vec![],
            old_inodes: vec![],
            oldest_snap: NOSNAP,
            damage_flags: 0,
        }
    }

    const DIR: u32 = 0o040755;
    const FILE: u32 = 0o100644;

    fn primary(s: InodeStore) -> DentryValue {
        DentryValue::Primary(Box::new(s))
    }

    fn dir(pool: &mut Pool, ino: u64, entries: Vec<(&str, DentryValue)>) {
        let omap = entries
            .into_iter()
            .map(|(name, value)| {
                let d = DiskDentry {
                    first: 2,
                    alternate_name: vec![],
                    value,
                };
                (make_key(name.as_bytes(), NOSNAP), encode_to_bytes(&d, 0))
            })
            .collect();
        pool.insert(&format!("{ino:x}.00000000"), Bytes::new(), omap);
    }

    fn base() -> Pool {
        let mut pool = Pool::default();
        for ino in [1u64, 0x100] {
            let mut b = BytesMut::new();
            (MAGIC.len() as u32).encode(&mut b, 0);
            b.extend_from_slice(MAGIC);
            inode(ino, DIR).encode(&mut b, 0);
            pool.insert(&format!("{ino:x}.00000000.inode"), b.freeze(), vec![]);
        }
        let header = Header {
            magic: MAGIC.to_vec(),
            trimmed_pos: 1 << 22,
            expire_pos: 1 << 22,
            unused: 0,
            write_pos: 1 << 22,
            layout: inode(1, DIR).inode.layout,
            stream_format: 1,
        };
        pool.insert("200.00000000", encode_to_bytes(&header, 0), vec![]);
        dir(
            &mut pool,
            0x100,
            vec![("stray0", primary(inode(0x600, DIR)))],
        );
        dir(&mut pool, 0x600, vec![]);
        dir(&mut pool, 1, vec![]);
        pool
    }

    const D: u64 = 0x0100_0000_0000;

    fn sample() -> Pool {
        let mut pool = base();
        let mut linked = inode(D + 2, FILE);
        linked.inode.nlink = 2;
        // The primary name of this one was removed: it is linked from a stray.
        let stray = inode(D + 3, FILE);
        let mut gone = inode(D + 4, FILE);
        gone.inode.nlink = 0;
        let remote = |ino| DentryValue::Remote { ino, d_type: 8 };
        dir(
            &mut pool,
            1,
            vec![
                ("d", primary(inode(D, DIR))),
                ("f", primary(linked)),
                ("kept", remote(D + 3)),
            ],
        );
        dir(&mut pool, D, vec![("hard", remote(D + 2))]);
        dir(
            &mut pool,
            0x600,
            vec![
                ("10000000003", primary(stray)),
                ("10000000004", primary(gone)),
            ],
        );
        pool
    }

    fn restored(cp: EngineCheckpoint) -> engine::Engine<engine::MemJournal> {
        let config = engine::EngineConfig {
            read_only: true,
            ..Default::default()
        };
        engine::Engine::restore(config, engine::MemJournal::at_seq(0, true), cp).unwrap()
    }

    #[test]
    fn a_ceph_namespace_becomes_engine_state_without_any_job() {
        let cp = load_pool(&sample()).unwrap();
        assert!(cp.jobs.is_empty());
        let e = restored(cp);
        assert_eq!(e.lookup_name(1, b"d"), Some(D));
        assert_eq!(e.lookup_name(1, b"f"), Some(D + 2));
        assert_eq!(e.lookup_name(D, b"hard"), Some(D + 2));
        assert_eq!(e.lookup_name(1, b"kept"), Some(D + 3));
        // Purging an unlinked inode would delete file data.
        assert!(e.inode(D + 4).is_none());
        assert!(e.pending_jobs().is_empty());
        let f = e.inode(D + 2).unwrap();
        assert_eq!((f.uid, f.gid, f.size, f.nlink), (7, 8, 10, 2));
    }

    #[test]
    fn what_cannot_be_served_is_refused() {
        let with = |f: &dyn Fn(&mut Inode)| {
            let mut pool = base();
            let mut s = inode(D, FILE);
            f(&mut s.inode);
            dir(&mut pool, 1, vec![("f", primary(s))]);
            load_pool(&pool)
        };
        assert!(with(&|_| ()).is_ok(), "control");
        assert!(with(&|i| i.inline_data = b"x".to_vec()).is_err());
        assert!(with(&|i| i.fscrypt_auth = b"x".to_vec()).is_err());
        assert!(with(&|i| i.truncate_pending = 1).is_err());
        let range = cephfs::inode::ClientRange {
            client: 1,
            first: 0,
            last: 9,
            follows: 0,
        };
        assert!(with(&|i| i.client_ranges = vec![range.clone()]).is_err());
        assert!(with(&|i| i.ino = 0x700).is_err(), "private inode");
        let mut pool = sample();
        let session = vec![(b"client.1".to_vec(), Bytes::from_static(b"x"))];
        pool.insert("mds0_sessionmap", Bytes::new(), session);
        assert!(load_pool(&pool).is_err(), "client sessions");
        let mut pool = sample();
        pool.insert("mds1_inotable", Bytes::new(), vec![]);
        assert!(load_pool(&pool).is_err(), "another rank");
        let mut pool = sample();
        pool.0.remove("10000000000.00000000");
        assert!(load_pool(&pool).is_err(), "missing directory object");
        let mut pool = base();
        let dangling = DentryValue::Remote {
            ino: D + 9,
            d_type: 8,
        };
        dir(&mut pool, 1, vec![("x", dangling)]);
        assert!(load_pool(&pool).is_err(), "dangling hard link");
        assert!(load_pool(&Pool::default()).is_err(), "empty pool");
    }

    struct Recorder(std::sync::Mutex<usize>);
    impl Backend for Recorder {
        async fn operate(&self, _: &str, _: ObjectOperation) -> Result<osdc::OpReply, StoreError> {
            *self.0.lock().unwrap() += 1;
            Err(StoreError::Io)
        }
    }

    #[tokio::test]
    async fn only_plain_reads_reach_the_pool() {
        let b = Recorder(Default::default());
        let mut read = ObjectOperation::new();
        read.read(0, 0);
        assert_eq!(read_op(&b, "o", read.clone()).await, Err(StoreError::Io));
        assert_eq!(*b.0.lock().unwrap(), 1, "a read reaches the backend");
        let mut writes = Vec::new();
        for f in [
            (|o| {
                o.create(true);
            }) as fn(&mut ObjectOperation),
            |o| {
                o.write_full(Bytes::new());
            },
            |o| {
                o.setxattr("a", Bytes::new());
            },
            |o| {
                o.remove();
            },
        ] {
            let mut alone = ObjectOperation::new();
            f(&mut alone);
            let mut mixed = read.clone();
            f(&mut mixed);
            writes.extend([alone, mixed]);
        }
        writes.push(ObjectOperation::new());
        for w in writes {
            assert_eq!(read_op(&b, "o", w).await, Err(StoreError::WrongFormat));
        }
        assert_eq!(*b.0.lock().unwrap(), 1, "a write reached the backend");
    }

    #[test]
    fn a_record_that_changes_anything_is_refused() {
        use engine::journal::{JournalRecord, RecordKind};
        let mut tail = 0;
        let ok = JournalRecord::new(RecordKind::Create);
        assert!(matches!(
            accept(&mut tail, 1, std::slice::from_ref(&ok)),
            EventKind::Committed(1)
        ));
        for first in [1, 3] {
            assert!(matches!(
                accept(&mut tail, first, std::slice::from_ref(&ok)),
                EventKind::Failed(StoreError::Corrupt)
            ));
        }
        let core = InodeCore::new(D, FILE, 0, 0, Timestamp::ZERO);
        for change in [
            (|r, _| r.purged.push(D)) as fn(&mut JournalRecord, &InodeCore),
            |r, _| r.allocated.push(D),
            |r, c| r.inodes.push(c.clone()),
            |r, _| {
                r.dentries.push(engine::journal::DentryUpdate {
                    dir: 1,
                    name: b"x".to_vec(),
                    link: None,
                })
            },
        ] {
            let mut r = JournalRecord::new(RecordKind::Create);
            change(&mut r, &core);
            if !r.inodes.is_empty() {
                r.inode_locations
                    .push(engine::journal::InodeLocation::Stray);
            }
            // Also behind an innocent record of the same batch.
            for batch in [vec![r.clone()], vec![ok.clone(), r]] {
                assert!(matches!(
                    accept(&mut tail, 2, &batch),
                    EventKind::Failed(StoreError::WrongFormat)
                ));
                assert_eq!(tail, 1);
            }
        }
    }

    #[test]
    fn no_client_gets_a_write_cap_or_a_write() {
        use engine::{Effect, EngineInput, Op, RecordPermit, Request, types::FilePath};
        let mut e = restored(load_pool(&sample()).unwrap());
        e.finish_reconnect(&[]).unwrap();
        let permit = Some(RecordPermit {
            max_record_bytes: 1 << 20,
        });
        e.step(Some(EngineInput::RecoveryControlsDrained), permit)
            .unwrap();
        e.open_session(5);
        let file = || FilePath::child(1, "f");
        let ops = [
            Op::Unlink { path: file() },
            Op::Setattr {
                path: file(),
                args: Default::default(),
            },
            Op::Open {
                path: file(),
                flags: 2,
                mode: 0,
                mask: 0,
                old_size: 0,
            },
            Op::Open {
                path: file(),
                flags: 0,
                mode: 0,
                mask: 0,
                old_size: 0,
            },
        ];
        for (n, op) in ops.into_iter().enumerate() {
            let what = format!("{op:?}");
            let effects = e.handle_request(5, Request::new(n as u64 + 1, op));
            let result = effects
                .iter()
                .find_map(|x| match x {
                    Effect::Reply(r) => Some(r.result),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("no reply to {what}"));
            assert_eq!(result == -30, n < 3, "{what}: {result}");
            for ino in [1, D, D + 2, D + 3] {
                let issued = e.cap(ino, 5).map_or(0, |c| c.issued());
                let write = engine::consts::CEPH_CAP_ANY_WR;
                assert_eq!(issued & write, 0, "{what}: inode {ino:x} {issued:#x}");
            }
        }
        // The kernel may ask for a writable range when it already holds a cap.
        let cp = e.cap(D + 2, 5).unwrap().clone();
        e.handle_cap_update(
            5,
            engine::CapUpdate {
                op: engine::consts::CEPH_CAP_OP_UPDATE,
                ino: D + 2,
                cap_id: cp.cap_id,
                seq: cp.last_sent,
                issue_seq: cp.last_issue,
                caps: cp.issued(),
                wanted: engine::consts::CEPH_CAP_ANY_FILE_WR,
                max_size: 1 << 30,
                ..Default::default()
            },
        );
        assert!(e.journal().records().is_empty(), "nothing was journaled");
    }
}
