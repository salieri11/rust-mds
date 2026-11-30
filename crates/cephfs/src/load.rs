//! Read the namespace of an existing file system: journal and directory
//! objects together, as a starting MDS does. Read-only.
//!
//! The order follows the C++ MDS. Replay builds an overlay from the journal
//! without reading directory objects (`EMetaBlob::replay`). The objects of the
//! replayed fragment trees then fill in what the overlay does not name
//! (`CDir::_omap_fetched`: a cached dentry wins). Anything this loader does
//! not support is an error.

use std::collections::{BTreeMap, BTreeSet};

use denc::{Buf, Bytes, BytesMut, Decode, decode_exact};

use crate::dentry::{Dentry, DentryValue, Fnode, parse_key};
use crate::inode::{InodeStore, NOSNAP, decode_inode_object};
use crate::journal::{DirLump, Event, FullBit, Header, JournalPointer, MetaBlob};
use crate::journal::{decode_event, entries};
use crate::tables::Tables;

/// Every omap entry of an object.
pub type Omap = Vec<(Vec<u8>, Bytes)>;

/// The objects of a metadata pool.
pub trait Source {
    /// Object data. `None` when the object does not exist.
    fn data(&self, object: &str) -> Result<Option<Bytes>, Error>;
    /// Every omap entry. `None` when the object does not exist.
    fn omap(&self, object: &str) -> Result<Option<Omap>, Error>;
    /// The omap header.
    fn omap_header(&self, object: &str) -> Result<Option<Bytes>, Error>;
}

#[derive(Debug)]
pub enum Error {
    Decode(String, denc::DecodeError),
    Missing(String),
    Damaged(String),
    /// Valid data that this loader cannot handle yet.
    Unsupported(String),
    Io(String),
    /// The request is not allowed: a POSIX error number, for the client.
    Errno(i32),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

fn at(what: impl Into<String>) -> impl FnOnce(denc::DecodeError) -> Error {
    move |e| Error::Decode(what.into(), e)
}

/// A dentry key: name and last snapshot.
type Key = (Vec<u8>, u64);

#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub first: u64,
    pub alternate_name: Vec<u8>,
    pub link: Link,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Link {
    Primary(Box<InodeStore>),
    Remote { ino: u64, d_type: u8 },
    Null,
}

/// What the journal says, before any directory object is read.
#[derive(Debug, Default)]
pub struct Overlay {
    dirs: BTreeMap<u64, BTreeMap<Key, Entry>>,
    roots: BTreeMap<u64, InodeStore>,
    /// Where each inode version is linked.
    primary: BTreeMap<(u64, u64), (u64, Key)>,
    /// Fragments whose every dentry is in the overlay.
    complete: BTreeSet<(u64, u32)>,
    prepared: BTreeSet<(u64, u32)>,
    mapped: bool,
    fnodes: BTreeMap<(u64, u32), Fnode>,
    pub events: BTreeMap<String, usize>,
}

fn store(b: &FullBit) -> InodeStore {
    InodeStore {
        inode: b.inode.clone(),
        symlink: b.symlink.clone(),
        dirfragtree: b.dirfragtree.clone(),
        xattrs: b.xattrs.clone(),
        snap_blob: b.snap_blob.clone(),
        old_inodes: b.old_inodes.clone(),
        oldest_snap: b.oldest_snap,
        damage_flags: 0,
    }
}

impl Overlay {
    fn put(&mut self, dir: u64, key: Key, entry: Entry) {
        // The name may have held another inode.
        if let Some(old) = self.dirs.get(&dir).and_then(|d| d.get(&key))
            && let Link::Primary(s) = &old.link
            && self.primary.get(&(s.inode.ino, key.1)) == Some(&(dir, key.clone()))
        {
            self.primary.remove(&(s.inode.ino, key.1));
        }
        if let Link::Primary(s) = &entry.link {
            // The inode may have had another name: that name is now null.
            let here = (dir, key.clone());
            if let Some(old) = self
                .primary
                .insert((s.inode.ino, key.1), here.clone())
                .filter(|old| *old != here)
                && let Some(e) = self.dirs.get_mut(&old.0).and_then(|d| d.get_mut(&old.1))
            {
                e.link = Link::Null;
            }
        }
        self.dirs.entry(dir).or_default().insert(key, entry);
    }

    fn blob(&mut self, m: &MetaBlob) -> Result<(), Error> {
        for r in &m.roots {
            self.roots.insert(r.inode.ino, store(r));
        }
        for id in &m.lump_order {
            let Some((_, lump)) = m.lumps.iter().find(|(d, _)| d == id) else {
                return Err(Error::Damaged(format!("dirlump {id:x?} is missing")));
            };
            if lump.state & DirLump::IMPORTING != 0 {
                return Err(Error::Unsupported("importing dirlump".into()));
            }
            if lump.state & DirLump::COMPLETE != 0 {
                self.complete.insert(*id);
            }
            self.dirs.entry(id.0).or_default();
            self.fnodes.insert(*id, lump.fnode.clone());
            for b in &lump.full {
                let i = &b.inode;
                if i.is_file() && (i.layout.pool_id == -1 || !i.layout.is_valid()) {
                    return Err(Error::Damaged(format!("layout of inode {:x}", i.ino)));
                }
                let entry = Entry {
                    first: b.first,
                    alternate_name: b.alternate_name.clone(),
                    link: Link::Primary(Box::new(store(b))),
                };
                self.put(id.0, (b.name.clone(), b.last), entry);
            }
            for b in &lump.remote {
                let entry = Entry {
                    first: b.first,
                    alternate_name: b.alternate_name.clone(),
                    link: Link::Remote {
                        ino: b.ino,
                        d_type: b.d_type,
                    },
                };
                self.put(id.0, (b.name.clone(), b.last), entry);
            }
            for b in &lump.null {
                let entry = Entry {
                    first: b.first,
                    alternate_name: Vec::new(),
                    link: Link::Null,
                };
                self.put(id.0, (b.name.clone(), b.last), entry);
            }
        }
        Ok(())
    }

    fn replay(&mut self, e: &Event) -> Result<(), Error> {
        let name = match e {
            Event::SubtreeMap { .. } => "subtree map".to_string(),
            Event::Update { kind, .. } => {
                format!("update {}", String::from_utf8_lossy(kind))
            }
            Event::Open(_) => "open".into(),
            Event::Fragment(f) => format!("fragment op {}", f.op),
            Event::Session(s) => format!("session open={}", s.open),
            Event::Purged(_) => "purged".into(),
            Event::Other(t) | Event::Unsupported(t) => format!("type {t}"),
        };
        *self.events.entry(name).or_default() += 1;
        match e {
            Event::SubtreeMap {
                blob,
                subtrees,
                ambiguous,
                ..
            } => {
                let bounded = subtrees.iter().any(|(_, bounds)| !bounds.is_empty());
                if !ambiguous.is_empty() || bounded {
                    return Err(Error::Unsupported("subtrees of other ranks".into()));
                }
                // Only the first one is replayed, the others are checks.
                if !self.mapped {
                    self.mapped = true;
                    self.blob(blob)?;
                }
                Ok(())
            }
            Event::Update {
                blob, had_peers, ..
            } => {
                if *had_peers {
                    return Err(Error::Unsupported("update with peer ranks".into()));
                }
                self.blob(blob)
            }
            Event::Open(blob) => self.blob(blob),
            Event::Fragment(f) => {
                match f.op {
                    1 => {
                        self.prepared.insert((f.ino, f.basefrag));
                    }
                    // Commit: the old fragments are no longer used.
                    2 | 4 => {
                        self.prepared.remove(&(f.ino, f.basefrag));
                    }
                    op => return Err(Error::Unsupported(format!("fragment op {op}"))),
                }
                self.blob(&f.blob)
            }
            Event::Session(_) | Event::Purged(_) | Event::Other(_) => Ok(()),
            Event::Unsupported(t) => Err(Error::Unsupported(format!("journal event type {t}"))),
        }
    }
}

/// `ceph_frag_t`: bits in the top byte, value in the low 24 bits.
fn contains(frag: u32, sub: u32) -> bool {
    let bits = frag >> 24;
    let mask = (0xff_ffff_u32 << (24 - bits)) & 0xff_ffff;
    sub >> 24 >= bits && sub & 0xff_ffff & mask == frag & 0xff_ffff
}

/// `fragtree_t::get_leaves`.
pub fn leaves(tree: &[(u32, i32)]) -> Result<Vec<u32>, Error> {
    let (mut todo, mut out) = (vec![0u32], Vec::new());
    while let Some(f) = todo.pop() {
        let nb = match tree.iter().find(|(x, _)| *x == f) {
            Some((_, nb)) if *nb != 0 => *nb as u32,
            _ => {
                out.push(f);
                continue;
            }
        };
        let bits = f >> 24;
        // A large split count would be damage, not a real directory.
        if nb > 24 || bits + nb > 24 {
            return Err(Error::Damaged(format!("fragment split {f:#x} by {nb}")));
        }
        for i in 0..1u32 << nb {
            todo.push((bits + nb) << 24 | (f & 0xff_ffff) | i << (24 - bits - nb));
        }
    }
    Ok(out)
}

pub struct Journal {
    pub header: Header,
    pub events: Vec<(u64, Event)>,
    /// Position after the last whole entry.
    pub end: u64,
    /// Bytes of an incomplete entry after it.
    pub torn: u64,
    /// Raw entries, for format checks.
    pub raw: Vec<Bytes>,
}

pub fn read_journal(src: &dyn Source, rank: u64) -> Result<Journal, Error> {
    let name = format!("{:x}.00000000", 0x400 + rank);
    let ino = match src.data(&name)? {
        Some(b) => {
            let p = JournalPointer::decode(&mut b.clone()).map_err(at(name))?;
            if p.back != 0 {
                return Err(Error::Unsupported("journal rewrite in progress".into()));
            }
            p.front
        }
        // Older than the pointer object.
        None => 0x200 + rank,
    };
    let name = format!("{ino:x}.00000000");
    let mut b = src
        .data(&name)?
        .ok_or_else(|| Error::Missing(name.clone()))?;
    let header = Header::decode(&mut b).map_err(at(name.clone()))?;
    header.check().map_err(at(name))?;
    // Read to the end of the data: the header lags behind the real end.
    let mut stream = BytesMut::new();
    let mut pos = header.expire_pos;
    let unit = u64::from(header.layout.stripe_unit);
    let mut cached: Option<(u64, Option<Bytes>)> = None;
    loop {
        let (object, offset) = header.locate(pos).map_err(at("journal layout"))?;
        if cached.as_ref().is_none_or(|(n, _)| *n != object) {
            cached = Some((object, src.data(&format!("{ino:x}.{object:08x}"))?));
        }
        let Some((_, Some(data))) = &cached else {
            break;
        };
        let want = (unit - pos % unit) as usize;
        let have = data.len().saturating_sub(offset as usize);
        let n = want.min(have);
        stream.extend_from_slice(&data[offset as usize..][..n]);
        pos += n as u64;
        if n < want {
            break;
        }
    }
    if pos < header.write_pos {
        return Err(Error::Damaged(format!(
            "journal ends at {pos:#x}, before {:#x}",
            header.write_pos
        )));
    }
    let (list, end) = entries(header.stream_format, header.expire_pos, stream.freeze())
        .map_err(at("journal stream"))?;
    if end < header.write_pos {
        return Err(Error::Damaged("incomplete entry before write_pos".into()));
    }
    let mut events = Vec::new();
    let mut raw = Vec::new();
    for (p, b) in list {
        raw.push(b.clone());
        events.push((
            p,
            decode_event(b).map_err(at(format!("journal event at {p:#x}")))?,
        ));
    }
    Ok(Journal {
        header,
        events,
        end,
        torn: pos - end,
        raw,
    })
}

/// The tables of a rank after replay of its journal.
pub fn load_tables(src: &dyn Source, rank: u64, journal: &Journal) -> Result<Tables, Error> {
    let mut t = Tables::read(src, rank)?;
    let mut mapped = false;
    for (pos, e) in &journal.events {
        let done = match e {
            Event::SubtreeMap { blob, .. } if !mapped => {
                mapped = true;
                t.blob(blob)
            }
            Event::Update { blob, .. } | Event::Open(blob) => t.blob(blob),
            Event::Fragment(f) => t.blob(&f.blob),
            Event::Session(s) => t.session(s),
            Event::Purged(p) => t.purged(p),
            Event::Unsupported(ty) => Err(Error::Unsupported(format!("event type {ty}"))),
            Event::SubtreeMap { .. } | Event::Other(_) => Ok(()),
        };
        done.map_err(|e| Error::Damaged(format!("at {pos:#x}: {e}")))?;
    }
    Ok(t)
}

/// The namespace: every directory reachable from the base inodes.
pub struct Namespace {
    pub roots: BTreeMap<u64, InodeStore>,
    pub dirs: BTreeMap<u64, BTreeMap<Key, Entry>>,
    /// Fragment headers. Absent when the source gives no omap headers.
    pub fnodes: BTreeMap<(u64, u32), Fnode>,
    pub overlay_dentries: usize,
    pub object_dentries: usize,
    pub fragments: usize,
}

fn dir_objects(
    src: &dyn Source,
    inode: &InodeStore,
    overlay: &Overlay,
    ns: &mut Namespace,
) -> Result<BTreeMap<Key, Entry>, Error> {
    let ino = inode.inode.ino;
    let mut out = BTreeMap::new();
    for frag in leaves(&inode.dirfragtree)? {
        ns.fragments += 1;
        if let Some(f) = overlay.fnodes.get(&(ino, frag)) {
            ns.fnodes.insert((ino, frag), f.clone());
        } else if let Some(h) = src.omap_header(&format!("{ino:x}.{frag:08x}"))? {
            let f = decode_exact(h, "fnode_t").map_err(at(format!("{ino:x}.{frag:08x} header")))?;
            ns.fnodes.insert((ino, frag), f);
        }
        if overlay
            .complete
            .iter()
            .any(|(i, f)| *i == ino && contains(*f, frag))
        {
            continue;
        }
        let name = format!("{ino:x}.{frag:08x}");
        let Some(entries) = src.omap(&name)? else {
            return Err(Error::Missing(name));
        };
        for (key, value) in entries {
            let (n, snap) = parse_key(&key).map_err(at(name.clone()))?;
            let what = || format!("{name} {}", String::from_utf8_lossy(&key));
            let d: Dentry = decode_exact(value.clone(), "dentry").map_err(at(what()))?;
            ns.object_dentries += 1;
            out.insert(
                (n.to_vec(), snap),
                Entry {
                    first: d.first,
                    alternate_name: d.alternate_name,
                    link: match d.value {
                        DentryValue::Primary(s) => Link::Primary(s),
                        DentryValue::Remote { ino, d_type } => Link::Remote { ino, d_type },
                    },
                },
            );
        }
    }
    Ok(out)
}

/// Load rank 0 of a file system with one rank.
pub fn load(src: &dyn Source) -> Result<(Namespace, Journal, Overlay), Error> {
    let journal = read_journal(src, 0)?;
    let mut overlay = Overlay::default();
    for (pos, e) in &journal.events {
        overlay.replay(e).map_err(|e| match e {
            Error::Unsupported(w) => Error::Unsupported(format!("{w} at {pos:#x}")),
            e => e,
        })?;
    }
    if let Some(p) = overlay.prepared.first() {
        return Err(Error::Unsupported(format!(
            "uncommitted fragmentation of {p:x?}"
        )));
    }
    let mut ns = Namespace {
        roots: BTreeMap::new(),
        dirs: BTreeMap::new(),
        fnodes: BTreeMap::new(),
        overlay_dentries: 0,
        object_dentries: 0,
        fragments: 0,
    };
    let mut todo = Vec::new();
    // The root, and the directory that holds the stray directories.
    for base in [1u64, 0x100] {
        let s = match overlay.roots.get(&base) {
            Some(s) => s.clone(),
            None => {
                let name = format!("{base:x}.00000000.inode");
                let b = src
                    .data(&name)?
                    .ok_or_else(|| Error::Missing(name.clone()))?;
                decode_inode_object(b).map_err(at(name))?
            }
        };
        ns.roots.insert(base, s.clone());
        todo.push(s);
    }
    while let Some(s) = todo.pop() {
        let ino = s.inode.ino;
        if ns.dirs.contains_key(&ino) {
            return Err(Error::Damaged(format!("directory {ino:x} has two names")));
        }
        let mut entries = dir_objects(src, &s, &overlay, &mut ns)?;
        for (k, e) in overlay.dirs.get(&ino).into_iter().flatten() {
            ns.overlay_dentries += 1;
            entries.insert(k.clone(), e.clone());
        }
        entries.retain(|_, e| e.link != Link::Null);
        for ((_, last), e) in &entries {
            if let Link::Primary(c) = &e.link
                && c.inode.is_dir()
                && *last == NOSNAP
            {
                todo.push((**c).clone());
            }
        }
        ns.dirs.insert(ino, entries);
    }
    Ok((ns, journal, overlay))
}

/// Bytes of the first `EMetaBlob` in `raw`, when it encodes to itself.
pub fn blob_is_exact(event: &Event, raw: &Bytes) -> Option<bool> {
    let m = match event {
        Event::SubtreeMap { blob, .. } | Event::Update { blob, .. } => blob,
        Event::Open(blob) => blob,
        Event::Fragment(f) => &f.blob,
        _ => return None,
    };
    let e = denc::encode_to_bytes(m, 0);
    let mut hay = raw.clone();
    while hay.remaining() >= e.len() {
        if hay.starts_with(&e) {
            return Some(true);
        }
        hay.advance(1);
    }
    Some(false)
}
