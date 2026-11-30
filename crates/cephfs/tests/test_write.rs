//! The events of `Writer` on a small file system that the test builds. The
//! proof against the C++ MDS is in `current/ceph-ondisk-compat.md`.

use std::collections::BTreeMap;

use cephfs::dentry::make_key;
use cephfs::inode::{Layout, MAGIC, NOSNAP, OldInode};
use cephfs::journal::{Event, Header, MetaBlob, decode_event, entries};
use cephfs::load::{Error, Link, Omap, Source, load};
use cephfs::snap::SnapRealm;
use cephfs::tables::{Intervals, Tables};
use cephfs::write::*;
use cephfs::{Dentry, DentryValue, Fnode, Inode, InodeStore};
use denc::{Bytes, BytesMut, Decode, Encode, UTime, encode_to_bytes, encode_versioned};

const JOURNAL: &str = "200.00000001";
const GLOBAL: u32 = 1;
const SUBVOLUME: u32 = 2;

#[derive(Default)]
struct Pool(BTreeMap<String, (Bytes, Omap, Bytes)>);

impl Source for Pool {
    fn data(&self, o: &str) -> Result<Option<Bytes>, Error> {
        Ok(self.0.get(o).map(|o| o.0.clone()))
    }
    fn omap(&self, o: &str) -> Result<Option<Omap>, Error> {
        Ok(self.0.get(o).map(|o| o.1.clone()))
    }
    fn omap_header(&self, o: &str) -> Result<Option<Bytes>, Error> {
        Ok(self.0.get(o).map(|o| o.2.clone()).filter(|h| !h.is_empty()))
    }
}

fn layout() -> Layout {
    Layout {
        stripe_unit: 1 << 22,
        stripe_count: 1,
        object_size: 1 << 22,
        pool_id: 1,
        pool_ns: vec![],
    }
}

fn stamp(sec: u32) -> UTime {
    UTime { sec, nsec: 5 }
}

fn who(sec: u32) -> Caller {
    Caller {
        uid: 1,
        gid: 2,
        stamp: stamp(sec),
    }
}

fn directory(ino: u64) -> InodeStore {
    let mut i = Inode::empty(ino, Layout::none(), stamp(10));
    i.mode = 0o040755;
    i.rstat.rsubdirs = 1;
    i.accounted_rstat = i.rstat.clone();
    i.backtrace_version = 1;
    InodeStore {
        inode: i,
        symlink: vec![],
        dirfragtree: vec![],
        xattrs: vec![],
        snap_blob: vec![],
        old_inodes: vec![],
        oldest_snap: NOSNAP,
        damage_flags: 0,
    }
}

fn realm(flags: u32, snaps: &[u64]) -> Vec<u8> {
    let r = SnapRealm {
        seq: 1,
        created: 1,
        last_created: 0,
        last_destroyed: 0,
        current_parent_since: 1,
        snaps: vec![],
        past_parents: vec![],
        past_parent_snaps: snaps.to_vec(),
        flags: flags | 4,
        last_modified: UTime::default(),
        change_attr: 0,
    };
    encode_to_bytes(&r, 0).to_vec()
}

/// An empty file system, with one snapshot 5 that no realm refers to.
fn pool() -> Pool {
    let mut p = Pool::default();
    let header = Header {
        magic: MAGIC.to_vec(),
        trimmed_pos: 1 << 22,
        expire_pos: 1 << 22,
        unused: 0,
        write_pos: 1 << 22,
        layout: layout(),
        stream_format: 1,
    };
    let data = |p: &mut Pool, o: &str, b: Bytes| p.0.entry(o.into()).or_default().0 = b;
    data(&mut p, "200.00000000", encode_to_bytes(&header, 0));
    data(&mut p, JOURNAL, Bytes::new());
    let mut b = BytesMut::new();
    1u64.encode(&mut b, 0);
    encode_versioned(&mut b, 5, 3, |b| {
        7u64.encode(b, 0);
        1u32.encode(b, 0);
        5u64.encode(b, 0);
        encode_versioned(b, 4, 2, |b| {
            5u64.encode(b, 0);
            1u64.encode(b, 0);
            stamp(1).encode(b, 0);
            0u32.encode(b, 0);
            0u32.encode(b, 0);
            0u32.encode(b, 0);
        });
    });
    data(&mut p, "mds_snaptable", b.freeze());
    for (ino, children) in [(1, 0..0), (0x100, 0..10u64)] {
        let mut s = directory(ino);
        let n = children.end as i64;
        s.inode.dirstat.nsubdirs = n;
        s.inode.rstat.rsubdirs += n;
        let mut b = BytesMut::new();
        (MAGIC.len() as u32).encode(&mut b, 0);
        b.extend_from_slice(MAGIC);
        s.encode(&mut b, 0);
        data(&mut p, &format!("{ino:x}.00000000.inode"), b.freeze());
        let mut f = Fnode::empty();
        f.fragstat.nsubdirs = n;
        f.accounted_fragstat.nsubdirs = n;
        f.rstat.rsubdirs = n;
        f.rstat.rctime = stamp(10);
        f.accounted_rstat = f.rstat.clone();
        let omap = children.map(|i| {
            let d = Dentry {
                first: 2,
                alternate_name: vec![],
                value: DentryValue::Primary(Box::new(directory(0x600 + i))),
            };
            let k = make_key(format!("stray{i}").as_bytes(), NOSNAP);
            (k, encode_to_bytes(&d, 0))
        });
        let o = (Bytes::new(), omap.collect(), encode_to_bytes(&f, 0));
        p.0.insert(format!("{ino:x}.00000000"), o);
    }
    for i in 0x600..0x60a {
        let o = (Bytes::new(), vec![], encode_to_bytes(&Fnode::empty(), 0));
        p.0.insert(format!("{i:x}.00000000"), o);
    }
    p
}

fn writer(p: &Pool) -> Writer {
    let (ns, journal, _) = load(p).unwrap();
    let mut free = Intervals::default();
    assert!(free.insert(0x1000, 0x1000));
    let tables = Tables {
        session_version: 0,
        sessions: BTreeMap::new(),
        ino_version: 1,
        free,
    };
    Writer::new(p, ns, tables, &journal).unwrap()
}

fn append(p: &mut Pool, b: &Bytes) {
    let o = &mut p.0.get_mut(JOURNAL).unwrap().0;
    let mut all = o.to_vec();
    all.extend_from_slice(b);
    *o = all.into();
}

/// A reload of the journal gives the state of the writer.
fn same_as_reload(p: &Pool, w: &Writer) {
    let (ns, journal, _) = load(p).unwrap();
    assert_eq!(journal.end, w.position());
    assert_eq!(ns.roots, w.ns.roots);
    assert_eq!(ns.dirs, w.ns.dirs);
    assert_eq!(ns.fnodes, w.ns.fnodes);
}

/// Recompute every statistic and link count from the names.
fn check(w: &Writer) {
    let mut links: BTreeMap<u64, i32> = BTreeMap::new();
    let mut nlink = BTreeMap::new();
    for (dir, names) in &w.ns.dirs {
        let f = &w.ns.fnodes[&(*dir, 0)];
        let (mut files, mut dirs, mut r) = (0, 0, (0, 0, 0));
        for ((_, snap), e) in names {
            assert_eq!(*snap, NOSNAP);
            match &e.link {
                Link::Primary(s) => {
                    let i = &s.inode;
                    assert!(i.version <= f.version, "version of {:x}", i.ino);
                    // `nest_info_t::same_sums`: a rename inside a directory leaves
                    // the new rctime of the inode pending, as in the C++ MDS.
                    let mut sums = i.accounted_rstat.clone();
                    sums.rctime = i.rstat.rctime;
                    assert_eq!(sums, i.rstat, "pending in {:x}", i.ino);
                    r.0 += i.rstat.rfiles;
                    r.1 += i.rstat.rsubdirs;
                    r.2 += i.rstat.rbytes;
                    assert_eq!(i.rstat.rctime.max(f.rstat.rctime), f.rstat.rctime);
                    match i.is_dir() {
                        true => dirs += 1,
                        false => files += 1,
                    }
                    if !(0x600..0x60a).contains(dir) {
                        *links.entry(i.ino).or_default() += 1;
                    }
                    nlink.insert(i.ino, i.nlink);
                }
                Link::Remote { ino, d_type } => {
                    assert_eq!(*d_type, 8);
                    *links.entry(*ino).or_default() += 1;
                    files += 1;
                }
                Link::Null => panic!("null"),
            }
        }
        let s = &f.fragstat;
        assert_eq!((s.nfiles, s.nsubdirs), (files, dirs), "fragstat of {dir:x}");
        let n = &f.rstat;
        assert_eq!((n.rfiles, n.rsubdirs, n.rbytes), r, "rstat of {dir:x}");
        assert_eq!(f.accounted_fragstat, f.fragstat);
        assert_eq!(f.accounted_rstat, f.rstat);
        let of = |ino: &u64| match w.ns.roots.get(ino) {
            Some(s) => s.inode.clone(),
            None => inode(w, *ino),
        };
        let i = of(dir);
        assert_eq!((i.dirstat.nfiles, i.dirstat.nsubdirs), (files, dirs));
        let n = &i.rstat;
        assert_eq!(
            (n.rfiles, n.rsubdirs - 1, n.rbytes),
            r,
            "rstat of inode {dir:x}"
        );
    }
    for (ino, n) in nlink {
        let want = links.get(&ino).copied().unwrap_or(0);
        assert_eq!(n, want, "nlink of {ino:x}");
    }
}

fn inode(w: &Writer, ino: u64) -> Inode {
    let all = w.ns.dirs.values().flat_map(|d| d.values());
    let mut found = all.filter_map(|e| match &e.link {
        Link::Primary(s) if s.inode.ino == ino => Some(s.inode.clone()),
        _ => None,
    });
    let i = found.next().unwrap();
    assert!(found.next().is_none(), "{ino:x} has two primary names");
    i
}

fn event(b: &Bytes) -> MetaBlob {
    let at = u64::decode(&mut b.slice(b.len() - 8..)).unwrap();
    let (list, _) = entries(1, at, b.clone()).unwrap();
    match decode_event(list[0].1.clone()).unwrap() {
        Event::Update { blob, .. } => blob,
        e => panic!("{e:?}"),
    }
}

fn errno<T: std::fmt::Debug>(r: Result<T, Error>) -> i32 {
    match r {
        Err(Error::Errno(e)) => e,
        r => panic!("{r:?}"),
    }
}

fn refused<T: std::fmt::Debug>(r: Result<T, Error>) -> String {
    match r {
        Err(Error::Unsupported(e)) => e,
        r => panic!("{r:?}"),
    }
}

/// Rules of replay that the C++ MDS asserts.
fn replayable(m: &MetaBlob) {
    let pos = |d: u64| m.lump_order.iter().position(|(x, _)| *x == d);
    assert_eq!(m.lump_order.len(), m.lumps.len());
    for ((dir, _), l) in &m.lumps {
        for b in &l.full {
            // A directory is opened after its inode.
            if let Some(child) = pos(b.inode.ino) {
                assert!(pos(*dir).unwrap() < child);
            }
        }
    }
    let nulls: usize = m.lumps.iter().map(|(_, l)| l.null.len()).sum();
    assert!(nulls <= 1);
    for ((d, _), _) in &m.lumps {
        let named = m
            .lumps
            .iter()
            .any(|(_, l)| l.full.iter().any(|b| b.inode.ino == *d));
        assert!(named || *d == 1 || *d == 0x100, "{d:x} without an inode");
    }
}

/// `xorshift64`.
struct Random(u64);
impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// What a file system should do, as names only.
#[derive(Clone, Default)]
struct Model {
    names: BTreeMap<(u64, Vec<u8>), u64>,
    dirs: BTreeMap<u64, u64>,
}

impl Model {
    fn empty(&self, ino: u64) -> bool {
        !self.names.keys().any(|(d, _)| *d == ino)
    }
    fn below(&self, mut dir: u64, ino: u64) -> bool {
        while dir != 1 && dir != ino {
            dir = self.dirs[&dir];
        }
        dir == ino
    }
    fn remove(&mut self, at: &(u64, Vec<u8>), rmdir: bool) -> Result<(), i32> {
        let ino = *self.names.get(at).ok_or(ENOENT)?;
        match (self.dirs.contains_key(&ino), rmdir) {
            (true, false) => return Err(EISDIR),
            (false, true) => return Err(ENOTDIR),
            (true, true) if !self.empty(ino) => return Err(ENOTEMPTY),
            _ => {}
        }
        self.names.remove(at);
        self.dirs.remove(&ino);
        Ok(())
    }
    fn rename(&mut self, a: &(u64, Vec<u8>), b: &(u64, Vec<u8>)) -> Result<bool, i32> {
        let ino = *self.names.get(a).ok_or(ENOENT)?;
        let dir = self.dirs.contains_key(&ino);
        if a == b {
            return Ok(false);
        }
        if dir && self.below(b.0, ino) {
            return Err(EINVAL);
        }
        if let Some(old) = self.names.get(b).copied() {
            let old_dir = self.dirs.contains_key(&old);
            match (dir, old_dir) {
                (_, true) if !self.empty(old) => return Err(ENOTEMPTY),
                (false, true) => return Err(EISDIR),
                (true, false) => return Err(ENOTDIR),
                _ if old == ino => return Ok(false),
                _ => {}
            }
            self.dirs.remove(&old);
        }
        self.names.remove(a);
        self.names.insert(b.clone(), ino);
        if dir {
            self.dirs.insert(ino, b.0);
        }
        Ok(true)
    }
}

#[test]
fn random_operations_keep_every_count_and_a_reload_gives_the_same_state() {
    let mut done: BTreeMap<&str, usize> = BTreeMap::new();
    for seed in 1..=24u64 {
        let mut r = Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut p = pool();
        let mut w = writer(&p);
        let mut m = Model::default();
        for n in 0..220 {
            let mut dirs: Vec<u64> = m.dirs.keys().copied().collect();
            dirs.push(1);
            let at = |r: &mut Random| (dirs[r.below(dirs.len())], vec![b'a' + r.below(4) as u8]);
            let (a, b) = (at(&mut r), at(&mut r));
            let t = stamp(100 + n);
            w.stray = r.below(10) as u64;
            let before = (w.position(), w.ns.dirs.clone(), w.ns.fnodes.clone());
            let (what, bytes) = match r.below(10) {
                0..=3 => {
                    let mode = [0o100644, 0o040755, 0o100600][r.below(3)];
                    let taken = m.names.contains_key(&a) || m.dirs.len() > 7;
                    if taken {
                        continue;
                    }
                    let (ino, bytes) = w
                        .create(a.0, &a.1, mode, b"", &layout(), who(100 + n))
                        .unwrap();
                    if mode == 0o040755 {
                        m.dirs.insert(ino, a.0);
                    }
                    m.names.insert(a, ino);
                    ("create", bytes)
                }
                4 | 5 => {
                    let Some(ino) = m.names.get(&a).copied() else {
                        continue;
                    };
                    let want = match (m.dirs.contains_key(&ino), m.names.contains_key(&b)) {
                        (true, _) => Err(EINVAL),
                        (_, true) => Err(EEXIST),
                        _ => Ok(()),
                    };
                    match (w.link(ino, b.0, &b.1, t), want) {
                        (Ok(bytes), Ok(())) => {
                            m.names.insert(b, ino);
                            ("link", bytes)
                        }
                        (got, Err(e)) => {
                            assert_eq!(errno(got), e);
                            ("link error", Bytes::new())
                        }
                        (got, want) => panic!("{got:?} {want:?}"),
                    }
                }
                k @ 6..=7 => {
                    let want = m.remove(&a, k == 7);
                    let got = match k == 7 {
                        true => w.rmdir(a.0, &a.1, t),
                        false => w.unlink(a.0, &a.1, t),
                    };
                    match (got, want) {
                        (Ok(b), Ok(())) if k == 7 => ("rmdir", b),
                        (Ok(b), Ok(())) => ("unlink", b),
                        (got, Err(e)) => {
                            assert_eq!(errno(got), e);
                            ("remove error", Bytes::new())
                        }
                        (got, want) => panic!("{got:?} {want:?}"),
                    }
                }
                _ => {
                    let over = m.names.contains_key(&b);
                    let want = m.rename(&a, &b);
                    let got = w.rename((a.0, &a.1), (b.0, &b.1), t);
                    match (got, want) {
                        (Ok(Some(b)), Ok(true)) if over => ("rename over", b),
                        (Ok(Some(b)), Ok(true)) => ("rename", b),
                        (Ok(None), Ok(false)) => ("rename of nothing", Bytes::new()),
                        (got, Err(e)) => {
                            assert_eq!(errno(got), e);
                            ("rename error", Bytes::new())
                        }
                        (got, want) => panic!("{got:?} {want:?}"),
                    }
                }
            };
            *done.entry(what).or_default() += 1;
            if bytes.is_empty() {
                assert_eq!(
                    before,
                    (w.position(), w.ns.dirs.clone(), w.ns.fnodes.clone())
                );
                continue;
            }
            replayable(&event(&bytes));
            append(&mut p, &bytes);
            check(&w);
            let mut names = BTreeMap::new();
            for (dir, d) in
                w.ns.dirs
                    .iter()
                    .filter(|(d, _)| m.dirs.contains_key(d) || **d == 1)
            {
                for ((n, _), e) in d {
                    let ino = match &e.link {
                        Link::Primary(s) => s.inode.ino,
                        Link::Remote { ino, .. } => *ino,
                        Link::Null => panic!("null"),
                    };
                    names.insert((*dir, n.clone()), ino);
                }
            }
            assert_eq!(names, m.names);
            same_as_reload(&p, &w);
        }
    }
    // Every kind of operation happened.
    assert_eq!(done.len(), 10, "{done:?}");
    assert!(done.values().all(|n| *n >= 10), "{done:?}");
}

#[test]
fn unlink_moves_the_inode_to_the_stray_directory() {
    let p = pool();
    let mut w = writer(&p);
    let (d, _) = w
        .create(1, b"d", 0o040755, b"", &layout(), who(20))
        .unwrap();
    let (f, _) = w
        .create(d, b"f", 0o100644, b"", &layout(), who(21))
        .unwrap();
    w.stray = 3;
    let m = event(&w.unlink(d, b"f", stamp(30)).unwrap());
    let i = inode(&w, f);
    assert_eq!(i.nlink, 0);
    assert_eq!(i.stray_prior_path, b"/d/f");
    assert_eq!(i.ctime, stamp(30));
    assert_eq!(i.backtrace_version, i.version);
    assert!(w.ns.dirs[&0x603].contains_key(&(b"1001".to_vec(), NOSNAP)));
    assert_eq!(m.renamed_dirino, 0);
    let order: Vec<u64> = m.lump_order.iter().map(|(d, _)| *d).collect();
    assert_eq!(order, [1, d, 0x100, 0x603]);
    // An empty directory, which the replay must know as renamed.
    let m = event(&w.rmdir(1, b"d", stamp(31)).unwrap());
    assert_eq!(m.renamed_dirino, d);
}

#[test]
fn a_rename_opens_the_stray_directory_first() {
    let p = pool();
    let mut w = writer(&p);
    for n in [b"a", b"b"] {
        w.create(1, n, 0o040755, b"", &layout(), who(20)).unwrap();
    }
    let m = event(&w.rename((1, b"a"), (1, b"b"), stamp(30)).unwrap().unwrap());
    let order: Vec<u64> = m.lump_order.iter().map(|(d, _)| *d).collect();
    assert_eq!(order, [0x100, 0x600, 1]);
    assert_eq!(m.renamed_dirino, 0x1000);
    assert_eq!(inode(&w, 0x1001).stray_prior_path, b"/b");
}

/// Change an inode below the root, wherever its name is.
fn edit(w: &mut Writer, ino: u64, f: impl FnOnce(&mut InodeStore)) {
    for e in w.ns.dirs.values_mut().flat_map(|d| d.values_mut()) {
        match &mut e.link {
            Link::Primary(s) if s.inode.ino == ino => return f(s),
            _ => {}
        }
    }
    panic!("{ino:x}");
}

#[test]
fn hard_links_belong_to_the_global_realm_until_the_last_one() {
    let p = pool();
    let mut w = writer(&p);
    let (f, _) = w
        .create(1, b"f", 0o100644, b"", &layout(), who(20))
        .unwrap();
    let realm = |w: &mut Writer| {
        let mut b = Vec::new();
        edit(w, f, |s| b = s.snap_blob.clone());
        SnapRealm::decode(&mut b.into()).ok()
    };
    assert_eq!(realm(&mut w), None);
    w.link(f, 1, b"g", stamp(21)).unwrap();
    let r = realm(&mut w).unwrap();
    assert_eq!((r.flags & GLOBAL, r.current_parent_since), (GLOBAL, 8));
    assert_eq!(inode(&w, f).nlink, 2);
    // The primary name goes, the link count stays above zero: still global.
    w.unlink(1, b"f", stamp(22)).unwrap();
    assert_eq!(realm(&mut w).unwrap().flags & GLOBAL, GLOBAL);
    w.unlink(1, b"g", stamp(23)).unwrap();
    let r = realm(&mut w).unwrap();
    assert_eq!((r.flags & GLOBAL, r.seq, r.last_destroyed), (0, 7, 0));
    assert_eq!(inode(&w, f).nlink, 0);
    assert_eq!(errno(w.link(f, 1, b"h", stamp(24))), ENOENT);
}

#[test]
fn a_directory_with_a_realm_takes_it_to_the_new_place() {
    let p = pool();
    let mut w = writer(&p);
    let (q, _) = w
        .create(1, b"q", 0o040755, b"", &layout(), who(20))
        .unwrap();
    let (d, _) = w
        .create(1, b"d", 0o040755, b"", &layout(), who(20))
        .unwrap();
    // A quota makes a realm without snapshots.
    edit(&mut w, q, |s| s.snap_blob = realm(0, &[]));
    edit(&mut w, d, |s| s.snap_blob = realm(0, &[]));
    w.rename((1, b"d"), (q, b"d"), stamp(30)).unwrap().unwrap();
    let mut r = None;
    edit(&mut w, d, |s| {
        r = SnapRealm::decode(&mut s.snap_blob.clone().into()).ok()
    });
    assert_eq!(r.unwrap().current_parent_since, 8);
}

#[test]
fn inodes_that_a_snapshot_can_see_are_refused() {
    let change = |f: &dyn Fn(&mut InodeStore)| {
        let p = pool();
        let mut w = writer(&p);
        let (d, _) = w
            .create(1, b"d", 0o040755, b"", &layout(), who(20))
            .unwrap();
        w.create(d, b"f", 0o100644, b"", &layout(), who(21))
            .unwrap();
        w.create(d, b"x", 0o040755, b"", &layout(), who(21))
            .unwrap();
        edit(&mut w, d, f);
        w
    };
    let all = |w: &mut Writer| {
        let d = 0x1000;
        vec![
            w.unlink(d, b"f", stamp(30)).map(|_| ()),
            w.rmdir(d, b"x", stamp(31)).map(|_| ()),
            w.rename((d, b"f"), (1, b"f"), stamp(32)).map(|_| ()),
            w.link(0x1001, 1, b"g", stamp(33)).map(|_| ()),
        ]
    };
    // A snapshot above, and a directory in fragments.
    for f in [
        (&|s: &mut InodeStore| s.snap_blob = realm(0, &[5])) as &dyn Fn(&mut InodeStore),
        &|s: &mut InodeStore| s.dirfragtree = vec![(0, 1)],
    ] {
        let mut w = change(f);
        let before = (w.position(), w.ns.dirs.clone(), w.ns.fnodes.clone());
        for r in all(&mut w) {
            refused(r);
        }
        assert_eq!(
            before,
            (w.position(), w.ns.dirs.clone(), w.ns.fnodes.clone())
        );
    }
    // A removed snapshot, and a version that only removed snapshots could see.
    let old = OldInode {
        last: 6,
        first: 2,
        inode: directory(0x1000).inode,
        xattrs: vec![],
    };
    for f in [
        (&|s: &mut InodeStore| s.snap_blob = realm(0, &[6])) as &dyn Fn(&mut InodeStore),
        &|s: &mut InodeStore| s.old_inodes = vec![old.clone()],
    ] {
        let mut w = change(f);
        let m = event(&w.unlink(0x1000, b"f", stamp(30)).unwrap());
        let mut bits = m.lumps.iter().flat_map(|(_, l)| &l.full);
        let d = bits.rfind(|b| b.inode.ino == 0x1000).unwrap();
        let mut now = (vec![], vec![]);
        edit(&mut w, 0x1000, |s| {
            now = (s.old_inodes.clone(), s.snap_blob.clone())
        });
        assert_eq!((d.old_inodes.clone(), d.snap_blob.clone()), now);
        assert!(!now.0.is_empty() || !now.1.is_empty());
    }
    // A hard link older than a snapshot anywhere in the file system.
    let mut w = change(&|_| ());
    w.link(0x1001, 1, b"g", stamp(29)).unwrap();
    for e in w.ns.dirs.get_mut(&0x1000).unwrap().values_mut() {
        e.first = 5;
    }
    refused(w.unlink(1, b"g", stamp(30)));
    for e in w.ns.dirs.get_mut(&0x1000).unwrap().values_mut() {
        e.first = 6;
    }
    w.unlink(1, b"g", stamp(30)).unwrap();
}

#[test]
fn names_do_not_cross_subvolumes_or_leave_the_tree() {
    let p = pool();
    let mut w = writer(&p);
    let (s, _) = w
        .create(1, b"s", 0o040755, b"", &layout(), who(20))
        .unwrap();
    let (f, _) = w
        .create(1, b"f", 0o100644, b"", &layout(), who(20))
        .unwrap();
    let (in_s, _) = w
        .create(s, b"in", 0o100644, b"", &layout(), who(20))
        .unwrap();
    edit(&mut w, s, |s| s.snap_blob = realm(SUBVOLUME, &[]));
    assert_eq!(errno(w.rename((1, b"f"), (s, b"f"), stamp(30))), EXDEV);
    assert_eq!(errno(w.link(f, s, b"f", stamp(30))), EXDEV);
    // Inside a subvolume a hard link does not make the inode global.
    w.link(in_s, s, b"in2", stamp(31)).unwrap();
    edit(&mut w, in_s, |s| assert!(s.snap_blob.is_empty()));
    // The stray directories are not for clients.
    w.unlink(1, b"f", stamp(32)).unwrap();
    assert_eq!(errno(w.unlink(0x600, b"1001", stamp(33))), EPERM);
    assert_eq!(
        errno(w.rename((0x600, b"1001"), (1, b"f"), stamp(33))),
        EPERM
    );
    assert_eq!(errno(w.rename((1, b"s"), (0x100, b"s"), stamp(33))), EPERM);
    assert_eq!(errno(w.link(in_s, 0x600, b"x", stamp(33))), EPERM);
    let long = [b'x'; 256];
    for (name, e) in [
        (&b""[..], EINVAL),
        (b"..", EINVAL),
        (b"a/b", EINVAL),
        (&long, ENAMETOOLONG),
    ] {
        assert_eq!(errno(w.link(in_s, s, name, stamp(34))), e);
        assert_eq!(errno(w.rename((s, b"in"), (s, name), stamp(34))), e);
    }
    assert_eq!(errno(w.unlink(in_s, b"x", stamp(35))), ENOTDIR);
}

#[test]
fn pending_statistics_are_accounted_with_the_next_change() {
    let p = pool();
    let mut w = writer(&p);
    let (d, _) = w
        .create(1, b"d", 0o040755, b"", &layout(), who(20))
        .unwrap();
    for n in [b"f", b"g"] {
        w.create(d, n, 0o100644, b"", &layout(), who(21)).unwrap();
    }
    // As the C++ MDS leaves it: the directory has not told its inode.
    edit(&mut w, d, |s| {
        s.inode.dirstat.nfiles = 0;
        s.inode.rstat.rfiles = 0;
        s.inode.accounted_rstat.rfiles = 0;
    });
    let f = w.ns.fnodes.get_mut(&(d, 0)).unwrap();
    f.accounted_fragstat.nfiles = 0;
    f.accounted_rstat.rfiles = 0;
    let root = w.ns.fnodes.get_mut(&(1, 0)).unwrap();
    root.rstat.rfiles = 0;
    root.accounted_rstat.rfiles = 0;
    w.ns.roots.get_mut(&1).unwrap().inode.rstat.rfiles = 0;
    w.unlink(d, b"f", stamp(30)).unwrap();
    check(&w);
    // The inode has a later sum than the fragment: the fragment's difference
    // was counted already.
    edit(&mut w, d, |s| {
        s.inode.dirstat.version = 9;
        s.inode.rstat.version = 9;
    });
    let f = w.ns.fnodes.get_mut(&(d, 0)).unwrap();
    f.accounted_fragstat.nfiles = 7;
    f.accounted_rstat.rfiles = 7;
    w.unlink(d, b"g", stamp(31)).unwrap();
    check(&w);
    let f = &w.ns.fnodes[&(d, 0)];
    assert_eq!((f.fragstat.version, f.rstat.version), (9, 9));
}

#[test]
fn a_version_never_goes_back_when_an_inode_moves() {
    let p = pool();
    let mut w = writer(&p);
    let (a, _) = w
        .create(1, b"a", 0o040755, b"", &layout(), who(20))
        .unwrap();
    let (b, _) = w
        .create(1, b"b", 0o040755, b"", &layout(), who(20))
        .unwrap();
    for i in 0..9u8 {
        w.create(a, &[b'0' + i], 0o100644, b"", &layout(), who(21))
            .unwrap();
    }
    let last = w.lookup("/a").map(|_| 0x100a).unwrap();
    let v = inode(&w, last).version;
    w.rename((a, b"8"), (b, b"8"), stamp(30)).unwrap().unwrap();
    let i = inode(&w, last);
    assert!(i.version > v);
    assert_eq!(i.backtrace_version, i.version);
    assert!(w.ns.fnodes[&(b, 0)].version >= i.version);
}

/// Names older than the removed snapshots 6 and 7.
#[test]
fn a_changed_name_belongs_to_the_time_after_the_last_snapshot() {
    let p = pool();
    let mut w = writer(&p);
    let (d, _) = w
        .create(1, b"d", 0o040755, b"", &layout(), who(20))
        .unwrap();
    for n in [b"f", b"g", b"h", b"i"] {
        w.create(1, n, 0o100644, b"", &layout(), who(21)).unwrap();
    }
    for e in w.ns.dirs.get_mut(&1).unwrap().values_mut() {
        e.first = 2;
    }
    let first = |w: &Writer, dir: u64, n: &[u8]| w.ns.dirs[&dir][&(n.to_vec(), NOSNAP)].first;
    // A removed name, and the stray.
    let m = event(&w.unlink(1, b"f", stamp(30)).unwrap());
    let null = m.lumps.iter().find(|(_, l)| !l.null.is_empty()).unwrap();
    assert_eq!(null.1.null[0].first, 8);
    assert_eq!(first(&w, 0x600, b"1001"), 8);
    // A new name.
    w.rename((1, b"g"), (d, b"g"), stamp(31)).unwrap().unwrap();
    assert_eq!(first(&w, d, b"g"), 8);
    // The target of a link was not multiversion, so its name starts again.
    w.link(0x1003, 1, b"h2", stamp(32)).unwrap();
    assert_eq!((first(&w, 1, b"h"), first(&w, 1, b"h2")), (8, 8));
    // A directory keeps its old versions in the inode: its name stays.
    assert_eq!(first(&w, 1, b"d"), 2);
    // The realm of the linked inode remembers since when it has its parent.
    let mut r = None;
    edit(&mut w, 0x1003, |s| {
        r = SnapRealm::decode(&mut s.snap_blob.clone().into()).ok()
    });
    let r = r.unwrap();
    assert_eq!((r.seq, r.created), (7, 7));
    assert_eq!((r.current_parent_since, r.last_destroyed), (8, 8));
    w.rename((1, b"h"), (d, b"h"), stamp(33)).unwrap().unwrap();
    // A multiversion inode keeps the first of its name.
    for e in w.ns.dirs.get_mut(&d).unwrap().values_mut() {
        e.first = 6;
    }
    w.unlink(1, b"h2", stamp(34)).unwrap();
    assert_eq!(first(&w, d, b"h"), 6);
}

/// Names that a hard link gives away: the inode is somewhere else.
#[test]
fn renames_of_and_over_hard_links_change_the_inode_at_its_primary_name() {
    let p = pool();
    let mut w = writer(&p);
    let mut dirs = Vec::new();
    for n in [b"a", b"b", b"c", b"e"] {
        dirs.push(w.create(1, n, 0o040755, b"", &layout(), who(20)).unwrap().0);
    }
    let [a, b, c, e] = dirs[..] else { panic!() };
    let (f, _) = w
        .create(a, b"f", 0o100644, b"", &layout(), who(21))
        .unwrap();
    let (g, _) = w
        .create(b, b"g", 0o100644, b"", &layout(), who(21))
        .unwrap();
    w.link(f, c, b"f2", stamp(22)).unwrap();
    w.link(g, e, b"g2", stamp(22)).unwrap();
    // Remote over remote: four directories.
    let m = event(
        &w.rename((c, b"f2"), (e, b"g2"), stamp(30))
            .unwrap()
            .unwrap(),
    );
    let order: Vec<u64> = m.lump_order.iter().map(|(d, _)| *d).collect();
    assert_eq!(order, [1, b, a, c, e]);
    check(&w);
    assert_eq!((inode(&w, f).nlink, inode(&w, g).nlink), (2, 1));
    assert_eq!(inode(&w, g).stray_prior_path, b"/e/g2");
    // The last hard link went: the inode is not global any more.
    let flags = |w: &mut Writer, ino: u64| {
        let mut b = vec![];
        edit(w, ino, |s| b = s.snap_blob.clone());
        SnapRealm::decode(&mut b.into()).unwrap().flags & GLOBAL
    };
    assert_eq!((flags(&mut w, f), flags(&mut w, g)), (GLOBAL, 0));
    // Primary over remote, then over a name of itself: nothing to do.
    w.rename((b, b"g"), (e, b"g2"), stamp(31)).unwrap().unwrap();
    check(&w);
    assert_eq!((inode(&w, f).nlink, flags(&mut w, f)), (1, 0));
    w.link(g, a, b"g3", stamp(32)).unwrap();
    assert!(
        w.rename((e, b"g2"), (a, b"g3"), stamp(33))
            .unwrap()
            .is_none()
    );
    // Over a primary name that has another link: it stays alive as a stray.
    w.rename((a, b"f"), (e, b"g2"), stamp(34)).unwrap().unwrap();
    check(&w);
    let i = inode(&w, g);
    assert_eq!((i.nlink, i.backtrace_version), (1, i.version));
    assert!(w.ns.dirs[&0x600].contains_key(&(format!("{g:x}").into_bytes(), NOSNAP)));
    assert_eq!(flags(&mut w, g), GLOBAL);
}

fn realm_of(w: &mut Writer, ino: u64) -> Option<SnapRealm> {
    let mut b = vec![];
    edit(w, ino, |s| b = s.snap_blob.clone());
    SnapRealm::decode(&mut b.into()).ok()
}

/// Removed snapshots of the root leave a sequence number in its realm.
#[test]
fn realms_follow_the_removed_snapshots_of_their_old_parent() {
    let p = pool();
    let mut w = writer(&p);
    let mut r = SnapRealm::decode(&mut realm(0, &[]).into()).unwrap();
    r.seq = 6;
    w.ns.roots.get_mut(&1).unwrap().snap_blob = encode_to_bytes(&r, 0).to_vec();
    let (q, _) = w
        .create(1, b"q", 0o040755, b"", &layout(), who(20))
        .unwrap();
    let (d, _) = w
        .create(1, b"d", 0o040755, b"", &layout(), who(20))
        .unwrap();
    for n in [b"a", b"b", b"c"] {
        w.create(1, n, 0o100644, b"", &layout(), who(20)).unwrap();
    }
    edit(&mut w, q, |s| s.snap_blob = realm(0, &[]));
    edit(&mut w, d, |s| s.snap_blob = realm(0, &[]));
    // A directory with a realm.
    w.rename((1, b"d"), (q, b"d"), stamp(30)).unwrap().unwrap();
    let r = realm_of(&mut w, d).unwrap();
    assert_eq!((r.seq, r.created, r.current_parent_since), (6, 1, 8));
    // A file that is newer than the snapshots gets no realm, an older one does.
    w.unlink(1, b"a", stamp(31)).unwrap();
    assert_eq!(realm_of(&mut w, 0x1002), None);
    for (first, n, ino, moved) in [(6, b"b", 0x1003, true), (7, b"c", 0x1004, false)] {
        let key = (n.to_vec(), NOSNAP);
        w.ns.dirs.get_mut(&1).unwrap().get_mut(&key).unwrap().first = first;
        w.rename((1, n), (q, n), stamp(32)).unwrap().unwrap();
        let got = realm_of(&mut w, ino).map(|r| (r.seq, r.created, r.current_parent_since));
        assert_eq!(got, moved.then_some((6, 6, 8)));
    }
}

#[test]
fn an_inode_leaves_the_global_realm_with_its_last_name() {
    let p = pool();
    let mut w = writer(&p);
    let (f, _) = w
        .create(1, b"f", 0o100644, b"", &layout(), who(20))
        .unwrap();
    let mut r = SnapRealm::decode(&mut realm(GLOBAL, &[]).into()).unwrap();
    (r.seq, r.current_parent_since, r.last_destroyed) = (2, 3, 2);
    edit(&mut w, f, |s| s.snap_blob = encode_to_bytes(&r, 0).to_vec());
    w.unlink(1, b"f", stamp(30)).unwrap();
    let r = realm_of(&mut w, f).unwrap();
    assert_eq!((r.seq, r.current_parent_since), (7, 8));
    assert_eq!((r.last_destroyed, r.flags & GLOBAL), (0, 0));
}

#[test]
fn attribute_changes_follow_the_c_plus_plus_rules() {
    let p = pool();
    let mut w = writer(&p);
    let (f, b) = w
        .create(1, b"f", 0o104755, b"", &layout(), who(20))
        .unwrap();
    let bit = |m: &MetaBlob| m.lumps[0].1.full.iter().find(|b| b.inode.ino == f).cloned();
    // A new file: dirty, with a new backtrace and a new data pool.
    assert_eq!(bit(&event(&b)).unwrap().state, 7);
    let attrs = |uid, mode| Attrs {
        uid,
        mode,
        ..Attrs::default()
    };
    let m = event(&w.setattr(f, &attrs(Some(9), None), stamp(30)).unwrap());
    let i = bit(&m).unwrap().inode;
    assert_eq!((i.mode, i.uid, i.ctime), (0o100755, 9, stamp(30)));
    assert_eq!(i.rstat.rctime, stamp(30));
    assert_eq!(w.ns.fnodes[&(1, 0)].rstat.rctime, stamp(30));
    assert_eq!(bit(&m).unwrap().state, 1);
    w.setattr(f, &attrs(Some(1), Some(0o6755)), stamp(31))
        .unwrap();
    assert_eq!(inode(&w, f).mode, 0o106755);
    let v = inode(&w, f).xattr_version;
    w.setxattr(f, b"user.a", b"1", stamp(32)).unwrap();
    assert_eq!(inode(&w, f).xattr_version, v + 1);
    check(&w);
    refused(w.setattr(1, &attrs(None, None), stamp(33)));
}

/// An inode is written as Ceph 20.2 writes it, also when it was read from an
/// older version.
#[test]
fn inodes_are_written_in_version_20() {
    let i = Inode::empty(0x1000, layout(), stamp(1));
    let b = encode_to_bytes(&i, 0);
    assert_eq!(b[0], 20);
    assert_eq!(b[b.len() - 10..], [1, 1, 4, 0, 0, 0, 0, 0, 0, 0]);
    // The same value as a version 19 MDS stores it.
    let mut old = b[..b.len() - 10].to_vec();
    old[0] = 19;
    let n = u32::from_le_bytes(old[2..6].try_into().unwrap()) - 10;
    old[2..6].copy_from_slice(&n.to_le_bytes());
    let read = Inode::decode(&mut Bytes::from(old)).unwrap();
    assert_eq!(encode_to_bytes(&read, 0), b);
}
