//! Build journal events that change the namespace, as `Server` and
//! `MDCache::predirty_journal_parents` of the C++ MDS do.
//!
//! It supports create, mkdir, symlink, setattr, link, unlink, rmdir and rename
//! in directories with one fragment and outside snapshots. Everything else is
//! refused. It only builds bytes: the caller appends them at
//! [`Writer::position`] and must own the rank. The caller also checks access
//! and the limits on directory sizes.

use std::collections::{BTreeMap, BTreeSet};

use denc::{Bytes, BytesMut, Decode, Encode, UTime, encode_versioned};

use crate::dentry::Fnode;
use crate::inode::{FragInfo, InodeStore, Layout, NOSNAP, NestInfo};
use crate::journal::{DirLump, Event, FullBit, MetaBlob, NullBit, RemoteBit};
use crate::load::{Entry, Error, Journal, Link, Namespace, Source};
use crate::snap::{SnapInfo, SnapRealm};
use crate::tables::Tables;
use crate::wire::{framed, list, put_blob};
use crate::{Inode, journal};

const ROOT: u64 = 1;
/// `MDS_INO_MDSDIR(0)`, the parent of the stray directories.
const MDSDIR: u64 = 0x100;
/// `MDS_INO_STRAY(0, 0)`, and `NUM_STRAY`.
const STRAY: u64 = 0x600;
const STRAYS: u64 = 10;
/// `EMetaBlob::fullbit` states.
const DIRTY: u8 = 1;
const DIRTY_PARENT: u8 = 2;
/// The data object gets its `layout` and backtrace in the data pool.
const DIRTY_POOL: u8 = 4;
/// `EMetaBlob::dirlump` states.
const DIR_DIRTY: u32 = 4;
const DIR_NEW: u32 = 8;

const S_IFMT: u32 = 0o170000;
const S_IFDIR: u32 = 0o040000;
const S_IFLNK: u32 = 0o120000;
const S_IFREG: u32 = 0o100000;

pub const ENOENT: i32 = 2;
pub const EPERM: i32 = 1;
pub const EEXIST: i32 = 17;
pub const EXDEV: i32 = 18;
pub const ENOTDIR: i32 = 20;
pub const EISDIR: i32 = 21;
pub const EINVAL: i32 = 22;
pub const ENAMETOOLONG: i32 = 36;
pub const ENOTEMPTY: i32 = 39;

type Out<T> = Result<T, Error>;

fn refuse<T>(what: impl Into<String>) -> Out<T> {
    Err(Error::Unsupported(what.into()))
}

/// Who asks, and when.
#[derive(Debug, Clone, Copy)]
pub struct Caller {
    pub uid: u32,
    pub gid: u32,
    pub stamp: UTime,
}

/// The attributes `setattr` changes.
#[derive(Debug, Clone, Default)]
pub struct Attrs {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub mtime: Option<UTime>,
}

/// The flags of `MDCache::predirty_journal_parents`.
#[derive(Clone, Copy)]
struct Predirty {
    /// The inode's primary name is in this directory: its rstat counts here.
    primary: bool,
    /// The directory's mtime changes.
    dir: bool,
    /// Names added to (1) or removed from (-1) the directory.
    link: i64,
}

/// What one event says besides the directories it changes.
#[derive(Default)]
struct Parts {
    /// Directories to open, in the order of replay.
    dirs: Vec<u64>,
    /// Inodes to write at their primary name.
    full: Vec<u64>,
    /// Names of hard links: directory, name, dentry version.
    remote: Vec<(u64, Vec<u8>, u64)>,
    /// Removed names: directory, name, dentry version.
    null: Vec<(u64, Vec<u8>, u64)>,
    new_dir: Option<u64>,
    renamed_dir: u64,
}

/// The state of a rank, and the events that changed it since loading.
pub struct Writer {
    pub ns: Namespace,
    pub tables: Tables,
    header: journal::Header,
    /// Journal position of the next entry.
    position: u64,
    /// Primary name of each inode.
    names: BTreeMap<u64, (u64, Vec<u8>)>,
    /// First snapshot id that sees new dentries.
    first: u64,
    /// Every snapshot of the file system.
    snaps: BTreeSet<u64>,
    /// Index of the stray directory that gets unlinked inodes.
    pub stray: u64,
    /// Inodes and directories the current event changed.
    dirty: BTreeSet<u64>,
    dirty_dirs: BTreeSet<u64>,
}

impl Writer {
    pub fn new(src: &dyn Source, ns: Namespace, tables: Tables, journal: &Journal) -> Out<Self> {
        if journal.torn != 0 {
            return refuse("appending after an incomplete entry");
        }
        // A snapshot table change that only the journal holds.
        if journal
            .events
            .iter()
            .any(|(_, e)| matches!(e, Event::Other(42 | 43)))
        {
            return refuse("snapshot table events in the journal");
        }
        if journal.header.stream_format != 1 {
            return refuse("the legacy journal format");
        }
        let name = "mds_snaptable";
        let mut b = src.data(name)?.ok_or_else(|| Error::Missing(name.into()))?;
        let (last, snaps) = (|| {
            let _version = u64::decode(&mut b)?;
            framed(&mut b, 5, 3, 3, "SnapServer", |_, b| {
                let last = u64::decode(b)?;
                let snaps = list(b, |b| Ok((u64::decode(b)?, SnapInfo::decode(b)?)))?;
                Ok((last, snaps.into_iter().map(|(id, _)| id).collect()))
            })
        })()
        .map_err(|e| Error::Decode(name.into(), e))?;
        let mut names = BTreeMap::new();
        for (dir, entries) in &ns.dirs {
            for ((n, snap), e) in entries {
                if let Link::Primary(s) = &e.link
                    && *snap == NOSNAP
                {
                    names.insert(s.inode.ino, (*dir, n.clone()));
                }
            }
        }
        Ok(Writer {
            ns,
            tables,
            header: journal.header.clone(),
            position: journal.end,
            names,
            first: last + 1,
            snaps,
            stray: 0,
            dirty: BTreeSet::new(),
            dirty_dirs: BTreeSet::new(),
        })
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    /// Object number and offset of the next entry.
    pub fn locate(&self) -> Out<(u64, u64)> {
        self.header
            .locate(self.position)
            .map_err(|e| Error::Decode("journal layout".into(), e))
    }

    /// The directory at a path below the root.
    pub fn lookup(&self, path: &str) -> Option<u64> {
        let mut at = ROOT;
        for part in path.split('/').filter(|p| !p.is_empty()) {
            let key = (part.as_bytes().to_vec(), NOSNAP);
            match &self.ns.dirs.get(&at)?.get(&key)?.link {
                Link::Primary(s) => at = s.inode.ino,
                _ => return None,
            }
        }
        Some(at)
    }

    fn store(&self, ino: u64) -> Out<&InodeStore> {
        if let Some(s) = self.ns.roots.get(&ino) {
            return Ok(s);
        }
        let found = self.names.get(&ino).and_then(|(dir, name)| {
            match &self.ns.dirs.get(dir)?.get(&(name.clone(), NOSNAP))?.link {
                Link::Primary(s) => Some(&**s),
                _ => None,
            }
        });
        found.ok_or_else(|| Error::Missing(format!("inode {ino:x}")))
    }

    fn store_mut(&mut self, ino: u64) -> Out<&mut InodeStore> {
        let missing = || Error::Missing(format!("inode {ino:x}"));
        let Some((dir, name)) = self.names.get(&ino) else {
            return self.ns.roots.get_mut(&ino).ok_or_else(missing);
        };
        let key = (name.clone(), NOSNAP);
        match self.ns.dirs.get_mut(dir).and_then(|d| d.get_mut(&key)) {
            Some(Entry {
                link: Link::Primary(s),
                ..
            }) => Ok(s),
            _ => Err(missing()),
        }
    }

    fn fnode_mut(&mut self, dir: u64) -> Out<&mut Fnode> {
        let f = self.ns.fnodes.get_mut(&(dir, 0));
        f.ok_or_else(|| Error::Missing(format!("fnode of {dir:x}")))
    }

    /// The directory that holds the primary name of `ino`.
    fn parent(&self, ino: u64) -> Option<u64> {
        self.names.get(&ino).map(|(dir, _)| *dir)
    }

    fn entry_mut(&mut self, dir: u64, name: &[u8]) -> Out<&mut Entry> {
        let key = (name.to_vec(), NOSNAP);
        let e = self.ns.dirs.get_mut(&dir).and_then(|d| d.get_mut(&key));
        e.ok_or_else(|| Error::Missing(format!("a name in {dir:x}")))
    }

    fn link_at(&self, dir: u64, name: &[u8]) -> Option<&Link> {
        let key = (name.to_vec(), NOSNAP);
        Some(&self.ns.dirs.get(&dir)?.get(&key)?.link)
    }

    /// The snap realm that starts at `ino`. The base inodes always have one.
    fn own_realm(&self, ino: u64) -> Out<Option<SnapRealm>> {
        let s = self.store(ino)?;
        if s.snap_blob.is_empty() {
            return Ok(is_base(ino).then(|| new_realm(1)));
        }
        SnapRealm::decode(&mut Bytes::from(s.snap_blob.clone()))
            .map(Some)
            .map_err(|e| Error::Decode(format!("realm of {ino:x}"), e))
    }

    /// `CInode::find_snaprealm`: the inode where the realm of `ino` starts.
    fn find_realm(&self, mut ino: u64) -> Out<(u64, SnapRealm)> {
        loop {
            if let Some(r) = self.own_realm(ino)? {
                return Ok((ino, r));
            }
            ino = match self.parent(ino) {
                Some(dir) => dir,
                None => return Err(Error::Missing(format!("name of inode {ino:x}"))),
            };
        }
    }

    /// `SnapRealm::get_newest_seq` of a realm without snapshots.
    fn newest_seq(&self, (ino, r): &(u64, SnapRealm)) -> Out<u64> {
        if r.flags & PARENT_GLOBAL != 0 {
            return Ok(self.first - 1);
        }
        let parent = match self.parent(*ino) {
            Some(dir) => self.newest_seq(&self.find_realm(dir)?)?,
            None => 0,
        };
        Ok(match parent >= r.current_parent_since {
            true => r.seq.max(parent),
            false => r.seq,
        })
    }

    /// `SnapRealm::get_subvolume_ino`: the topmost one, 0 without one.
    fn subvolume(&self, dir: u64) -> Out<u64> {
        let mut found = 0;
        for ino in self.chain(dir)? {
            if self
                .own_realm(ino)?
                .is_some_and(|r| r.flags & SUBVOLUME != 0)
            {
                found = ino;
            }
        }
        Ok(found)
    }

    /// Refuse an inode that snapshots can see.
    fn no_snapshot(&self, ino: u64) -> Out<()> {
        let refused = || refuse(format!("inode {ino:x} in a snapshot"));
        let Some(r) = self.own_realm(ino)? else {
            return Ok(());
        };
        // Removed snapshots stay in this list until the next change.
        if !r.snaps.is_empty() || r.past_parent_snaps.iter().any(|x| self.snaps.contains(x)) {
            return refused();
        }
        // Every snapshot of the file system may see an inode with hard links.
        if r.flags & PARENT_GLOBAL != 0 && self.snaps.range(self.first_of(ino)?..).next().is_some()
        {
            return refused();
        }
        Ok(())
    }

    /// The first snapshot id this version of an inode belongs to
    /// (`CInode::first`).
    fn first_of(&self, ino: u64) -> Out<u64> {
        let first = match self.names.get(&ino) {
            Some((dir, name)) => self.ns.dirs[dir][&(name.clone(), NOSNAP)].first,
            None => 2,
        };
        let old = self.store(ino)?.old_inodes.last().map_or(0, |o| o.last + 1);
        Ok(first.max(old))
    }

    /// `ino` and its directories up to the base, each one writable here.
    fn chain(&self, mut ino: u64) -> Out<Vec<u64>> {
        let mut out = Vec::new();
        loop {
            let s = self.store(ino)?;
            if s.inode.is_dir() {
                if !s.dirfragtree.is_empty() {
                    return refuse(format!("directory {ino:x} with fragments"));
                }
                if !self.ns.fnodes.contains_key(&(ino, 0)) {
                    return Err(Error::Missing(format!("fnode of {ino:x}")));
                }
            }
            self.no_snapshot(ino)?;
            out.push(ino);
            if is_base(ino) {
                return Ok(out);
            }
            ino = match self.parent(ino) {
                Some(dir) => dir,
                None => return Err(Error::Missing(format!("name of inode {ino:x}"))),
            };
        }
    }

    /// `CDir::pre_dirty`: the next version of a directory, above `min`.
    fn dir_version(&mut self, dir: u64, min: u64) -> Out<u64> {
        let f = self.fnode_mut(dir)?;
        f.version = f.version.max(min) + 1;
        let v = f.version;
        self.dirty_dirs.insert(dir);
        Ok(v)
    }

    /// `CInode::pre_dirty`: give `ino` the next version of its directory.
    fn dirty(&mut self, ino: u64) -> Out<()> {
        let old = self.store(ino)?.inode.version;
        let version = match self.parent(ino) {
            Some(dir) => self.dir_version(dir, old)?,
            None => old + 1,
        };
        self.dirty.insert(ino);
        let i = &mut self.store_mut(ino)?.inode;
        i.version = version;
        // An inode of an old format gets its first backtrace.
        if i.backtrace_version == 0 {
            i.backtrace_version = version;
        }
        Ok(())
    }

    /// `MDCache::predirty_journal_parents`: account a change of `ino` in
    /// `dir`, and up to the base. The C++ MDS may delay the upper levels; doing
    /// all of them now leaves nothing pending.
    fn predirty(&mut self, ino: u64, dir: u64, mut how: Predirty, stamp: UTime) -> Out<()> {
        let (mut cur, mut dir) = (ino, dir);
        let is_dir = self.store(ino)?.inode.is_dir();
        loop {
            self.dir_version(dir, 0)?;
            let pin = self.store(dir)?.inode.clone();
            let child = self.store(cur)?.inode.clone();
            let f = self.fnode_mut(dir)?;
            // `CDir::resync_accounted_fragstat`, `resync_accounted_rstat`.
            if how.dir || how.link != 0 {
                if f.accounted_fragstat.version != pin.dirstat.version {
                    f.fragstat.version = pin.dirstat.version;
                    f.accounted_fragstat = f.fragstat.clone();
                }
                if how.dir {
                    f.fragstat.mtime = stamp;
                    f.fragstat.change_attr += 1;
                }
                match is_dir {
                    true => f.fragstat.nsubdirs += how.link,
                    false => f.fragstat.nfiles += how.link,
                }
            }
            if f.accounted_rstat.version != pin.rstat.version {
                f.rstat.version = pin.rstat.version;
                f.accounted_rstat = f.rstat.clone();
            }
            if how.dir {
                f.rstat.rctime = f.rstat.rctime.max_of(stamp);
            }
            // `project_rstat_inode_to_frag`.
            if how.primary {
                if how.link >= 0 {
                    add(&mut f.rstat, &child.rstat, 1);
                }
                if how.link <= 0 {
                    add(&mut f.rstat, &child.accounted_rstat, -1);
                }
                let i = &mut self.store_mut(cur)?.inode;
                i.accounted_rstat = i.rstat.clone();
            }
            // The fragment, to the inode of the directory.
            self.dirty(dir)?;
            let f = self.fnode_mut(dir)?;
            let (frag, acc) = (f.fragstat.clone(), f.accounted_fragstat.clone());
            let (rstat, racc) = (f.rstat.clone(), f.accounted_rstat.clone());
            f.accounted_rstat = f.rstat.clone();
            let stat = how.dir || how.link != 0;
            if stat {
                f.accounted_fragstat = f.fragstat.clone();
            }
            let i = &mut self.store_mut(dir)?.inode;
            if stat {
                let d = &mut i.dirstat;
                if frag.mtime.max_of(d.mtime) != d.mtime {
                    d.mtime = frag.mtime;
                    (i.mtime, i.ctime) = (frag.mtime, frag.mtime);
                }
                if frag.change_attr > d.change_attr {
                    d.change_attr = frag.change_attr;
                    i.change_attr += 1;
                }
                d.nfiles += frag.nfiles - acc.nfiles;
                d.nsubdirs += frag.nsubdirs - acc.nsubdirs;
                // The only fragment is right when the two differ.
                if d.nfiles + d.nsubdirs != frag.nfiles + frag.nsubdirs {
                    *d = frag;
                }
            }
            add(&mut i.rstat, &rstat, 1);
            add(&mut i.rstat, &racc, -1);
            if i.rstat.rbytes != rstat.rbytes {
                i.rstat = rstat;
            }
            match self.parent(dir) {
                Some(up) => (cur, dir) = (dir, up),
                None => return Ok(()),
            }
            how = Predirty {
                primary: true,
                dir: false,
                link: 0,
            };
        }
    }

    fn bit(&self, ino: u64) -> Out<FullBit> {
        let s = self.store(ino)?;
        let mut state = match self.dirty.contains(&ino) {
            true => DIRTY,
            false => 0,
        };
        // `inode_t::is_backtrace_updated`.
        if state != 0 && !is_base(ino) && s.inode.backtrace_version == s.inode.version {
            state |= DIRTY_PARENT;
        }
        let (name, first, alternate_name, version) = match self.names.get(&ino) {
            Some((dir, name)) => {
                let e = &self.ns.dirs[dir][&(name.clone(), NOSNAP)];
                (
                    name.clone(),
                    e.first,
                    e.alternate_name.clone(),
                    s.inode.version,
                )
            }
            _ => (Vec::new(), 2, Vec::new(), 0),
        };
        Ok(FullBit {
            name,
            alternate_name,
            first,
            last: NOSNAP,
            version,
            inode: s.inode.clone(),
            xattrs: s.xattrs.clone(),
            symlink: s.symlink.clone(),
            dirfragtree: s.dirfragtree.clone(),
            snap_blob: s.snap_blob.clone(),
            state,
            old_inodes: s.old_inodes.clone(),
            oldest_snap: s.oldest_snap,
        })
    }

    /// The blob of one event. It opens every directory from the base down, and
    /// holds the inodes and names the event changed.
    fn metablob(&self, parts: &Parts) -> Out<MetaBlob> {
        let mut m = MetaBlob {
            lump_order: Vec::new(),
            lumps: Vec::new(),
            roots: Vec::new(),
            table_tids: Vec::new(),
            opened_ino: 0,
            allocated_ino: 0,
            used_preallocated_ino: 0,
            preallocated_inos: Vec::new(),
            client: (0, 0),
            inotablev: 0,
            sessionmapv: 0,
            truncate_start: Vec::new(),
            truncate_finish: Vec::new(),
            destroyed_inodes: Vec::new(),
            client_reqs: Vec::new(),
            renamed_dirino: parts.renamed_dir,
            renamed_dir_frags: Vec::new(),
            client_flushes: Vec::new(),
        };
        let mut lumps: BTreeMap<(u64, u32), DirLump> = BTreeMap::new();
        let mut written = BTreeSet::new();
        let mut open = |m: &mut MetaBlob, dir: u64| {
            lumps.entry((dir, 0)).or_insert_with(|| {
                m.lump_order.push((dir, 0));
                let dirty = self.dirty_dirs.contains(&dir);
                DirLump {
                    fnode: self.ns.fnodes[&(dir, 0)].clone(),
                    state: if dirty { DIR_DIRTY } else { 0 },
                    full: Vec::new(),
                    remote: Vec::new(),
                    null: Vec::new(),
                }
            });
        };
        let mut full = Vec::new();
        for dir in &parts.dirs {
            let mut chain = self.chain(*dir)?;
            chain.reverse();
            for (n, ino) in chain.iter().enumerate() {
                if n == 0 && written.insert(*ino) {
                    m.roots.push(self.bit(*ino)?);
                } else if n > 0 && written.insert(*ino) {
                    full.push((chain[n - 1], self.bit(*ino)?));
                }
                open(&mut m, *ino);
            }
        }
        for ino in &parts.full {
            if let Some(dir) = self.parent(*ino)
                && written.insert(*ino)
            {
                full.push((dir, self.bit(*ino)?));
            }
        }
        let missing = || Error::Missing("a directory of the event".into());
        for (dir, bit) in full {
            lumps.get_mut(&(dir, 0)).ok_or_else(missing)?.full.push(bit);
        }
        for (dir, name, version) in &parts.remote {
            let e = &self.ns.dirs[dir][&(name.clone(), NOSNAP)];
            let Link::Remote { ino, d_type } = e.link else {
                return Err(missing());
            };
            let bit = RemoteBit {
                name: name.clone(),
                alternate_name: e.alternate_name.clone(),
                first: e.first,
                last: NOSNAP,
                version: *version,
                ino,
                d_type,
                dirty: true,
            };
            lumps
                .get_mut(&(*dir, 0))
                .ok_or_else(missing)?
                .remote
                .push(bit);
        }
        for (dir, name, version) in &parts.null {
            let bit = NullBit {
                name: name.clone(),
                first: self.first,
                last: NOSNAP,
                version: *version,
                dirty: true,
            };
            lumps
                .get_mut(&(*dir, 0))
                .ok_or_else(missing)?
                .null
                .push(bit);
        }
        if let Some(ino) = parts.new_dir {
            let lump = DirLump {
                fnode: self.ns.fnodes[&(ino, 0)].clone(),
                state: DirLump::COMPLETE | DIR_DIRTY | DIR_NEW,
                full: Vec::new(),
                remote: Vec::new(),
                null: Vec::new(),
            };
            m.lump_order.push((ino, 0));
            lumps.insert((ino, 0), lump);
        }
        // The map is ordered by directory, the order is by depth.
        m.lumps = lumps.into_iter().collect();
        Ok(m)
    }

    /// Start an event: nothing has changed yet.
    fn begin(&mut self) {
        self.dirty.clear();
        self.dirty_dirs.clear();
    }

    /// Frame an `EUpdate` as a journal entry and move past it.
    fn entry(&mut self, kind: &str, stamp: UTime, m: &MetaBlob) -> Bytes {
        let mut event = BytesMut::new();
        0u32.encode(&mut event, 0);
        encode_versioned(&mut event, 1, 1, |b| {
            20u32.encode(b, 0);
            encode_versioned(b, 4, 4, |b| {
                stamp.encode(b, 0);
                put_blob(b, kind.as_bytes());
                m.encode(b, 0);
                put_blob(b, &[]);
                0u64.encode(b, 0);
                // No client request: entity name and tid.
                0u8.encode(b, 0);
                0i64.encode(b, 0);
                0u64.encode(b, 0);
                false.encode(b, 0);
            });
        });
        let out = journal::frame_entry(&event, self.position);
        self.position += out.len() as u64;
        out
    }

    /// Create a file, directory or symlink. Returns its inode and the entry.
    /// On an error nothing is changed.
    pub fn create(
        &mut self,
        dir: u64,
        name: &[u8],
        mode: u32,
        target: &[u8],
        layout: &Layout,
        who: Caller,
    ) -> Out<(u64, Bytes)> {
        let kind = match mode & S_IFMT {
            S_IFDIR => "mkdir",
            S_IFLNK => "symlink",
            S_IFREG => "openc",
            _ => return refuse(format!("creating mode {mode:o}")),
        };
        if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') {
            return Err(Error::Damaged("bad name".into()));
        }
        let parent = self.store(dir)?.inode.clone();
        if !parent.is_dir() {
            return Err(Error::Damaged(format!("{dir:x} is not a directory")));
        }
        let entries = self.ns.dirs.get(&dir).into_iter().flatten();
        if entries.clone().any(|((n, s), _)| n == name && *s == NOSNAP) {
            return Err(Error::Damaged("the name exists".into()));
        }
        // Check everything that can fail before the first change.
        self.chain(dir)?;
        self.begin();
        let Some((&ino, _)) = self.tables.free.0.first_key_value() else {
            return refuse("allocating an inode: none is free");
        };
        let is_dir = mode & S_IFMT == S_IFDIR;
        let setgid = parent.mode & 0o2000 != 0;
        let mut inode = Inode::empty(ino, layout.clone(), who.stamp);
        inode.mode = mode | if setgid && is_dir { 0o2000 } else { 0 };
        inode.uid = who.uid;
        inode.gid = if setgid { parent.gid } else { who.gid };
        if is_dir {
            // CEPH_STR_HASH_RJENKINS; a directory has no layout of its own.
            inode.dir_layout[0] = 2;
            inode.layout = Layout::none();
            inode.rstat.rsubdirs = 1;
            inode.accounted_rstat = inode.rstat.clone();
        } else {
            inode.rstat.rfiles = 1;
            inode.size = target.len() as u64;
            inode.rstat.rbytes = inode.size as i64;
            inode.accounted_rstat = inode.rstat.clone();
        }
        self.tables.free.erase(ino, 1);
        self.tables.ino_version += 1;
        let store = InodeStore {
            inode,
            symlink: target.to_vec(),
            dirfragtree: Vec::new(),
            xattrs: Vec::new(),
            snap_blob: Vec::new(),
            old_inodes: Vec::new(),
            oldest_snap: NOSNAP,
            damage_flags: 0,
        };
        let entry = Entry {
            first: self.first,
            alternate_name: Vec::new(),
            link: Link::Primary(Box::new(store)),
        };
        self.ns
            .dirs
            .entry(dir)
            .or_default()
            .insert((name.to_vec(), NOSNAP), entry);
        self.names.insert(ino, (dir, name.to_vec()));
        self.dirty(ino)?;
        self.backtrace(ino)?;
        self.predirty(ino, dir, Predirty::ADD, who.stamp)?;
        if is_dir {
            self.ns.dirs.insert(ino, BTreeMap::new());
            self.ns.fnodes.insert((ino, 0), Fnode::empty());
        }
        let mut m = self.metablob(&Parts {
            dirs: vec![dir],
            full: vec![ino],
            new_dir: is_dir.then_some(ino),
            ..Parts::default()
        })?;
        // `add_primary_dentry(dn, newi, true, true, true)` for a file.
        if mode & S_IFMT == S_IFREG {
            let bits = m.lumps.iter_mut().flat_map(|(_, l)| &mut l.full);
            for b in bits.filter(|b| b.inode.ino == ino) {
                b.state |= DIRTY_POOL;
            }
        }
        m.allocated_ino = ino;
        m.inotablev = self.tables.ino_version;
        Ok((ino, self.entry(kind, who.stamp, &m)))
    }

    /// `inode_t::update_backtrace`: the backtrace on the data object is out of
    /// date. The MDS stores it before the event expires.
    fn backtrace(&mut self, ino: u64) -> Out<()> {
        let i = &mut self.store_mut(ino)?.inode;
        i.backtrace_version = i.version;
        Ok(())
    }

    /// Change attributes of an inode below the root
    /// (`Server::handle_client_setattr`).
    pub fn setattr(&mut self, ino: u64, a: &Attrs, stamp: UTime) -> Out<Bytes> {
        self.change(ino, "setattr", stamp, |s| {
            let i = &mut s.inode;
            let owner = a.uid.is_some() || a.gid.is_some();
            i.uid = a.uid.unwrap_or(i.uid);
            i.gid = a.gid.unwrap_or(i.gid);
            if let Some(m) = a.mode {
                i.mode = i.mode & !0o7777 | m & 0o7777;
            } else if owner && i.is_file() && i.mode & 0o111 != 0 {
                // A new owner of a program takes setuid and setgid away.
                i.mode &= !0o6000;
            }
            if let Some(t) = a.mtime {
                i.mtime = t;
                i.time_warp_seq += 1;
            }
        })
    }

    /// Set one extended attribute (`Server::handle_client_setxattr`).
    pub fn setxattr(&mut self, ino: u64, name: &[u8], value: &[u8], stamp: UTime) -> Out<Bytes> {
        self.change(ino, "setxattr", stamp, |s| {
            s.inode.xattr_version += 1;
            s.xattrs.retain(|(x, _)| x != name);
            s.xattrs.push((name.to_vec(), value.to_vec()));
            s.xattrs.sort();
        })
    }

    fn change(
        &mut self,
        ino: u64,
        kind: &str,
        stamp: UTime,
        f: impl FnOnce(&mut InodeStore),
    ) -> Out<Bytes> {
        let Some(dir) = self.parent(ino) else {
            return refuse("changing a base inode");
        };
        self.changeable(ino, false)?;
        self.begin();
        self.dirty(ino)?;
        f(self.store_mut(ino)?);
        self.touch(ino, 0, stamp)?;
        self.cow(ino)?;
        self.predirty(ino, dir, Predirty::INODE, stamp)?;
        let m = self.metablob(&Parts {
            dirs: vec![dir],
            full: vec![ino],
            ..Parts::default()
        })?;
        Ok(self.entry(kind, stamp, &m))
    }

    /// A directory that a client may change names in.
    fn writable_dir(&self, dir: u64) -> Out<()> {
        if !self.store(dir)?.inode.is_dir() {
            return Err(Error::Errno(ENOTDIR));
        }
        match self.chain(dir)?.last() {
            Some(&ROOT) => Ok(()),
            _ => Err(Error::Errno(EPERM)),
        }
    }

    fn new_name(&self, name: &[u8]) -> Out<()> {
        if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') {
            return Err(Error::Errno(EINVAL));
        }
        if name.len() > 255 {
            return Err(Error::Errno(ENAMETOOLONG));
        }
        Ok(())
    }

    /// The inode a name leads to, and whether it is the primary name.
    fn target(&self, dir: u64, name: &[u8]) -> Out<Option<(u64, bool)>> {
        let key = (name.to_vec(), NOSNAP);
        let Some(e) = self.ns.dirs.get(&dir).and_then(|d| d.get(&key)) else {
            return Ok(None);
        };
        if !e.alternate_name.is_empty() {
            return refuse("a name with an alternate name");
        }
        Ok(match &e.link {
            Link::Primary(s) => Some((s.inode.ino, true)),
            Link::Remote { ino, .. } => Some((*ino, false)),
            Link::Null => None,
        })
    }

    /// Check that the inode of a name can change, with its directories.
    fn changeable(&self, ino: u64, primary: bool) -> Out<()> {
        self.no_snapshot(ino)?;
        match self.parent(ino) {
            _ if primary => Ok(()),
            Some(dir) => self.chain(dir).map(|_| ()),
            None => Err(Error::Missing(format!("name of inode {ino:x}"))),
        }
    }

    /// `Server::_dir_is_nonempty`.
    fn empty_dir(&self, ino: u64) -> Out<()> {
        let names = self.ns.dirs.get(&ino).into_iter().flatten();
        if names.clone().any(|((_, snap), _)| *snap == NOSNAP) {
            return Err(Error::Errno(ENOTEMPTY));
        }
        if names.count() != 0 {
            return refuse(format!("removing {ino:x}, with names in snapshots"));
        }
        let frags = self.ns.fnodes.range((ino, 0)..=(ino, u32::MAX));
        let left = |s: &FragInfo| s.nfiles + s.nsubdirs;
        if frags.map(|(_, f)| left(&f.fragstat)).sum::<i64>() != 0
            || left(&self.store(ino)?.inode.dirstat) != 0
        {
            return Err(Error::Damaged(format!("statistics of {ino:x}")));
        }
        Ok(())
    }

    /// `CDentry::make_path_string`.
    fn path(&self, dir: u64, name: &[u8]) -> Vec<u8> {
        let mut out = match self.names.get(&dir) {
            Some((up, n)) => self.path(*up, n),
            None if dir == MDSDIR => b"~mds0".to_vec(),
            None => Vec::new(),
        };
        out.push(b'/');
        out.extend_from_slice(name);
        out
    }

    /// `CInode::prepare_new_srnode`: a copy of the realm of `ino`, or a new
    /// one. `snapid` is the newest snapshot a new one follows.
    fn prepare_realm(&self, ino: u64, snapid: u64) -> Out<SnapRealm> {
        if let Some(r) = self.own_realm(ino)? {
            return Ok(r);
        }
        let mut r = new_realm(snapid);
        r.created = snapid;
        r.current_parent_since = self.oldest(ino)?;
        r.change_attr = self.find_realm(ino)?.1.change_attr;
        Ok(r)
    }

    /// `CInode::get_oldest_snap`.
    fn oldest(&self, ino: u64) -> Out<u64> {
        let s = self.store(ino)?;
        let old = s.old_inodes.first().map(|o| o.first);
        Ok(old.unwrap_or(self.first_of(ino)?).min(s.oldest_snap))
    }

    fn is_global(&self, ino: u64) -> Out<bool> {
        let r = self.own_realm(ino)?;
        Ok(r.is_some_and(|r| r.flags & PARENT_GLOBAL != 0))
    }

    /// The realm an inode gets when one of its names moves
    /// (`handle_client_unlink`, `handle_client_rename`). `to` is the directory
    /// its primary name goes to, without one the name is removed.
    fn realm_after(
        &self,
        ino: u64,
        primary: bool,
        to: Option<u64>,
        drop: bool,
    ) -> Out<Option<SnapRealm>> {
        if self.is_global(ino)? {
            let mut r = self.prepare_realm(ino, self.first - 1)?;
            // `record_snaprealm_parent_dentry`. There is no snapshot to keep.
            if primary {
                r.last_destroyed = self.first;
            }
            let s = self.store(ino)?;
            let stray = self.parent(ino).is_some_and(is_stray);
            let last = s.inode.nlink == 1 || s.inode.nlink == 2 && !primary && !stray;
            if drop && last {
                // `clear_snaprealm_global`.
                r.current_parent_since = r.last_destroyed;
                r.last_destroyed = 0;
                r.seq = self.first - 1;
                r.flags &= !PARENT_GLOBAL;
            }
            return Ok(Some(r));
        }
        let (Some(to), Some(from)) = (to.filter(|_| primary), self.parent(ino)) else {
            return Ok(None);
        };
        let own = self.own_realm(ino)?.is_some();
        let (old, new) = (self.find_realm(from)?, self.find_realm(to)?);
        let follows = self.newest_seq(&old)?;
        if !(drop || old.0 != new.0) || !(own || follows + 1 > self.oldest(ino)?) {
            return Ok(None);
        }
        let mut r = self.prepare_realm(ino, follows)?;
        // `record_snaprealm_past_parent`.
        if old.0 != new.0 {
            let seq = self.newest_seq(&old)?;
            if seq + 1 > r.current_parent_since {
                r.seq = r.seq.max(seq);
            }
            r.current_parent_since = self.first;
        }
        Ok(Some(r))
    }

    fn set_realm(&mut self, ino: u64, realm: Option<SnapRealm>) -> Out<()> {
        if let Some(r) = realm {
            self.store_mut(ino)?.snap_blob = denc::encode_to_bytes(&r, 0).to_vec();
        }
        Ok(())
    }

    /// `MDCache::journal_cow_dentry` without a snapshot to copy for.
    fn cow(&mut self, ino: u64) -> Out<()> {
        let s = self.store(ino)?;
        let multiversion = s.inode.is_dir()
            || s.inode.nlink > 1
            || !s.snap_blob.is_empty()
            || !s.old_inodes.is_empty();
        if !multiversion && let Some((dir, name)) = self.names.get(&ino).cloned() {
            let first = self.first;
            let e = self.entry_mut(dir, &name)?;
            e.first = e.first.max(first);
        }
        Ok(())
    }

    /// The change every link operation makes to its inode.
    fn touch(&mut self, ino: u64, links: i32, stamp: UTime) -> Out<()> {
        let i = &mut self.store_mut(ino)?.inode;
        i.ctime = stamp;
        i.rstat.rctime = i.rstat.rctime.max_of(stamp);
        i.change_attr += 1;
        i.nlink += links;
        Ok(())
    }

    /// Move the primary name of an inode, with its state.
    fn move_primary(&mut self, ino: u64, dir: u64, name: &[u8]) -> Out<()> {
        let missing = || Error::Missing(format!("name of inode {ino:x}"));
        let (from, old) = self.names.get(&ino).cloned().ok_or_else(missing)?;
        let entries = self.ns.dirs.get_mut(&from).ok_or_else(missing)?;
        let mut e = entries.remove(&(old, NOSNAP)).ok_or_else(missing)?;
        e.first = self.first;
        let entries = self.ns.dirs.entry(dir).or_default();
        entries.insert((name.to_vec(), NOSNAP), e);
        self.names.insert(ino, (dir, name.to_vec()));
        Ok(())
    }

    fn remove_name(&mut self, dir: u64, name: &[u8]) {
        if let Some(d) = self.ns.dirs.get_mut(&dir) {
            d.remove(&(name.to_vec(), NOSNAP));
        }
    }

    /// The stray directory, and the name of `ino` in it.
    fn stray_name(&self, ino: u64) -> Out<(u64, Vec<u8>)> {
        let dir = STRAY + self.stray % STRAYS;
        self.chain(dir)?;
        let name = format!("{ino:x}").into_bytes();
        if self.link_at(dir, &name).is_some() {
            return Err(Error::Damaged(format!("stray {ino:x} exists")));
        }
        Ok((dir, name))
    }

    /// Add a hard link (`Server::_link_local`).
    pub fn link(&mut self, ino: u64, dir: u64, name: &[u8], stamp: UTime) -> Out<Bytes> {
        self.new_name(name)?;
        self.writable_dir(dir)?;
        let s = self.store(ino)?;
        if s.inode.is_dir() {
            return Err(Error::Errno(EINVAL));
        }
        if s.inode.nlink <= 0 {
            return Err(Error::Errno(ENOENT));
        }
        let d_type = (s.inode.mode >> 12) as u8;
        if self.target(dir, name)?.is_some() {
            return Err(Error::Errno(EEXIST));
        }
        self.changeable(ino, false)?;
        let at = self.parent(ino).unwrap_or(ROOT);
        let sub = self.subvolume(at)?;
        if at != dir && sub != self.subvolume(dir)? && !is_stray(at) {
            return Err(Error::Errno(EXDEV));
        }
        let realm = match sub == 0 && !self.is_global(ino)? {
            false => None,
            true => {
                let mut r = self.prepare_realm(ino, self.first - 1)?;
                // `mark_snaprealm_global`, `record_snaprealm_parent_dentry`.
                r.current_parent_since = self.first;
                r.last_destroyed = self.first;
                r.flags |= PARENT_GLOBAL;
                Some(r)
            }
        };

        self.begin();
        let version = self.dir_version(dir, 0)?;
        self.dirty(ino)?;
        // Before the link count changes: the C++ MDS looks at the old inode.
        self.cow(ino)?;
        self.touch(ino, 1, stamp)?;
        self.set_realm(ino, realm)?;
        let entry = Entry {
            first: self.first,
            alternate_name: Vec::new(),
            link: Link::Remote { ino, d_type },
        };
        let entries = self.ns.dirs.entry(dir).or_default();
        entries.insert((name.to_vec(), NOSNAP), entry);
        self.predirty(ino, dir, Predirty::ADD.remote(), stamp)?;
        self.predirty(ino, at, Predirty::INODE, stamp)?;
        let m = self.metablob(&Parts {
            dirs: vec![dir, at],
            full: vec![ino],
            remote: vec![(dir, name.to_vec(), version)],
            ..Parts::default()
        })?;
        Ok(self.entry("link_local", stamp, &m))
    }

    /// Remove a name that is not a directory.
    pub fn unlink(&mut self, dir: u64, name: &[u8], stamp: UTime) -> Out<Bytes> {
        self.remove(dir, name, false, stamp)
    }

    /// Remove an empty directory.
    pub fn rmdir(&mut self, dir: u64, name: &[u8], stamp: UTime) -> Out<Bytes> {
        self.remove(dir, name, true, stamp)
    }

    /// `Server::_unlink_local`.
    fn remove(&mut self, dir: u64, name: &[u8], rmdir: bool, stamp: UTime) -> Out<Bytes> {
        self.writable_dir(dir)?;
        let Some((ino, primary)) = self.target(dir, name)? else {
            return Err(Error::Errno(ENOENT));
        };
        let is_dir = self.store(ino)?.inode.is_dir();
        match (is_dir, rmdir) {
            (true, false) => return Err(Error::Errno(EISDIR)),
            (false, true) => return Err(Error::Errno(ENOTDIR)),
            (true, true) => self.empty_dir(ino)?,
            (false, false) => {}
        }
        self.changeable(ino, primary)?;
        let stray = match primary {
            true => Some(self.stray_name(ino)?),
            false => None,
        };
        let to = stray.as_ref().map(|(d, _)| *d);
        let realm = self.realm_after(ino, primary, to, true)?;
        let path = self.path(dir, name);

        self.begin();
        let version = self.dir_version(dir, 0)?;
        let at = match &stray {
            Some((to, stray_name)) => {
                self.move_primary(ino, *to, stray_name)?;
                *to
            }
            None => {
                self.remove_name(dir, name);
                self.parent(ino).unwrap_or(ROOT)
            }
        };
        self.dirty(ino)?;
        if !primary {
            self.cow(ino)?;
        }
        self.touch(ino, -1, stamp)?;
        self.store_mut(ino)?.inode.stray_prior_path = path;
        self.set_realm(ino, realm)?;
        if primary {
            self.predirty(ino, dir, Predirty::DROP, stamp)?;
            self.predirty(ino, at, Predirty::ADD, stamp)?;
            self.backtrace(ino)?;
        } else {
            self.predirty(ino, dir, Predirty::DROP.remote(), stamp)?;
            self.predirty(ino, at, Predirty::INODE, stamp)?;
        }
        let m = self.metablob(&Parts {
            dirs: vec![dir, at],
            full: vec![ino],
            null: vec![(dir, name.to_vec(), version)],
            renamed_dir: if is_dir { ino } else { 0 },
            ..Parts::default()
        })?;
        Ok(self.entry("unlink_local", stamp, &m))
    }

    /// Rename, over an existing name too (`Server::_rename_prepare`). `None`
    /// when there is nothing to do.
    pub fn rename(
        &mut self,
        src: (u64, &[u8]),
        dst: (u64, &[u8]),
        stamp: UTime,
    ) -> Out<Option<Bytes>> {
        let ((sdir, sname), (ddir, dname)) = (src, dst);
        self.new_name(dname)?;
        self.writable_dir(sdir)?;
        self.writable_dir(ddir)?;
        let Some((ino, primary)) = self.target(sdir, sname)? else {
            return Err(Error::Errno(ENOENT));
        };
        if src == dst {
            return Ok(None);
        }
        let is_dir = self.store(ino)?.inode.is_dir();
        if is_dir && self.chain(ddir)?.contains(&ino) {
            return Err(Error::Errno(EINVAL));
        }
        let old = self.target(ddir, dname)?;
        if let Some((oldin, _)) = old {
            let old_is_dir = self.store(oldin)?.inode.is_dir();
            if old_is_dir {
                self.empty_dir(oldin)?;
            }
            match (is_dir, old_is_dir) {
                (false, true) => return Err(Error::Errno(EISDIR)),
                (true, false) => return Err(Error::Errno(ENOTDIR)),
                _ if oldin == ino => return Ok(None),
                _ => {}
            }
        }
        self.changeable(ino, primary)?;
        if self.subvolume(sdir)? != self.subvolume(ddir)? {
            return Err(Error::Errno(EXDEV));
        }
        let realm = self.realm_after(ino, primary, Some(ddir), false)?;
        let (mut old_realm, mut stray) = (None, None);
        if let Some((oldin, old_primary)) = old {
            self.changeable(oldin, old_primary)?;
            if old_primary {
                stray = Some(self.stray_name(oldin)?);
            }
            let to = stray.as_ref().map(|(d, _)| *d);
            old_realm = self.realm_after(oldin, old_primary, to, true)?;
        }
        let path = self.path(ddir, dname);

        self.begin();
        let mut p = Parts {
            renamed_dir: if is_dir { ino } else { 0 },
            ..Parts::default()
        };
        // The target, then the new name, then the old name.
        if let Some((oldin, _)) = old {
            match &stray {
                Some((to, name)) => {
                    self.move_primary(oldin, *to, name)?;
                    p.dirs.push(*to);
                }
                None => self.remove_name(ddir, dname),
            }
            self.dirty(oldin)?;
            if stray.is_some() {
                self.backtrace(oldin)?;
            } else {
                self.cow(oldin)?;
            }
            p.full.push(oldin);
        }
        if primary {
            self.move_primary(ino, ddir, dname)?;
            self.dirty(ino)?;
            self.backtrace(ino)?;
        } else {
            let version = self.dir_version(ddir, 0)?;
            self.remove_name(sdir, sname);
            let d_type = (self.store(ino)?.inode.mode >> 12) as u8;
            let entry = Entry {
                first: self.first,
                alternate_name: Vec::new(),
                link: Link::Remote { ino, d_type },
            };
            let entries = self.ns.dirs.entry(ddir).or_default();
            entries.insert((dname.to_vec(), NOSNAP), entry);
            p.remote.push((ddir, dname.to_vec(), version));
            self.dirty(ino)?;
            self.cow(ino)?;
        }
        p.full.push(ino);
        let version = self.dir_version(sdir, 0)?;
        p.null.push((sdir, sname.to_vec(), version));
        self.touch(ino, 0, stamp)?;
        if let Some((oldin, _)) = old {
            self.touch(oldin, -1, stamp)?;
            self.store_mut(oldin)?.inode.stray_prior_path = path;
        }
        // A name that only refers to an inode changes the inode elsewhere.
        let elsewhere = |w: &Self, i: u64| w.parent(i).filter(|d| *d != sdir && *d != ddir);
        if let Some((oldin, old_primary)) = old {
            if !old_primary && let Some(d) = elsewhere(self, oldin) {
                self.predirty(oldin, d, Predirty::INODE, stamp)?;
                p.dirs.push(d);
            }
            match &stray {
                Some((to, _)) => {
                    self.predirty(oldin, ddir, Predirty::DROP, stamp)?;
                    self.predirty(oldin, *to, Predirty::ADD, stamp)?;
                }
                None => self.predirty(oldin, ddir, Predirty::DROP.remote(), stamp)?,
            }
        }
        if !primary && let Some(d) = elsewhere(self, ino) {
            self.predirty(ino, d, Predirty::INODE, stamp)?;
            p.dirs.push(d);
        }
        let moved = primary && sdir != ddir;
        self.predirty(
            ino,
            sdir,
            Predirty {
                primary: moved,
                ..Predirty::DROP
            },
            stamp,
        )?;
        self.predirty(
            ino,
            ddir,
            Predirty {
                primary: moved,
                ..Predirty::ADD
            },
            stamp,
        )?;
        p.dirs.extend([sdir, ddir]);
        self.set_realm(ino, realm)?;
        if let Some((oldin, _)) = old {
            self.set_realm(oldin, old_realm)?;
        }
        let m = self.metablob(&p)?;
        Ok(Some(self.entry("rename", stamp, &m)))
    }
}

impl Predirty {
    const ADD: Self = Predirty {
        primary: true,
        dir: true,
        link: 1,
    };
    const DROP: Self = Predirty {
        primary: true,
        dir: true,
        link: -1,
    };
    /// Only the inode changed.
    const INODE: Self = Predirty {
        primary: true,
        dir: false,
        link: 0,
    };
    /// The name is a hard link: the rstat of the inode counts elsewhere.
    const fn remote(self) -> Self {
        Predirty {
            primary: false,
            ..self
        }
    }
}

/// `sr_t::PARENT_GLOBAL` and `sr_t::SUBVOLUME`.
const PARENT_GLOBAL: u32 = 1;
const SUBVOLUME: u32 = 2;

/// `sr_t()`, which is visible by default.
fn new_realm(seq: u64) -> SnapRealm {
    SnapRealm {
        seq,
        created: 0,
        last_created: 0,
        last_destroyed: 0,
        current_parent_since: 1,
        snaps: Vec::new(),
        past_parents: Vec::new(),
        past_parent_snaps: Vec::new(),
        flags: 4,
        last_modified: UTime::default(),
        change_attr: 0,
    }
}

fn is_base(ino: u64) -> bool {
    ino == ROOT || ino == MDSDIR
}

fn is_stray(ino: u64) -> bool {
    (STRAY..STRAY + STRAYS).contains(&ino)
}

/// `nest_info_t::add`, and `sub` with -1.
fn add(to: &mut NestInfo, n: &NestInfo, fac: i64) {
    to.rctime = to.rctime.max_of(n.rctime);
    to.rbytes += fac * n.rbytes;
    to.rfiles += fac * n.rfiles;
    to.rsubdirs += fac * n.rsubdirs;
    to.rsnaps += fac * n.rsnaps;
}

/// `utime_t` order.
trait MaxOf {
    fn max_of(self, o: Self) -> Self;
}
impl MaxOf for UTime {
    fn max_of(self, o: Self) -> Self {
        if (o.sec, o.nsec) > (self.sec, self.nsec) {
            o
        } else {
            self
        }
    }
}
