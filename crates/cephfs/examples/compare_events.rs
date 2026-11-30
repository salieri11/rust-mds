//! For every link, unlink, rmdir and rename that a C++ MDS left in the journal
//! of a dump: load the state before the event, do the same operation with
//! `Writer`, and compare the two events. Upper directories are not compared:
//! the C++ MDS delays their statistics.
//!
//! Usage: compare_events <dump> [-v]

use cephfs::inode::NOSNAP;
use cephfs::journal::{DirLump, Event, FullBit, Header, MetaBlob, decode_event, entries};
use cephfs::load::{Error, Link, Omap, Source, load, load_tables, read_journal};
use cephfs::tables::{Intervals, Tables};
use cephfs::write::{Caller, Writer};
use denc::{Bytes, UTime, encode_to_bytes};
use std::collections::BTreeMap;

#[derive(Default)]
struct Dump(BTreeMap<String, (Bytes, Omap)>, BTreeMap<String, Bytes>);

impl Source for Dump {
    fn data(&self, object: &str) -> Result<Option<Bytes>, Error> {
        Ok(self.0.get(object).map(|o| o.0.clone()))
    }
    fn omap(&self, object: &str) -> Result<Option<Omap>, Error> {
        Ok(self.0.get(object).map(|o| o.1.clone()))
    }
    fn omap_header(&self, object: &str) -> Result<Option<Bytes>, Error> {
        Ok(self.1.get(object).cloned())
    }
}

/// The dump with a journal that ends at `end`.
struct Prefix<'a>(&'a Dump, &'a Header, u64);

impl Source for Prefix<'_> {
    fn data(&self, object: &str) -> Result<Option<Bytes>, Error> {
        let Some(mut b) = self.0.data(object)? else {
            return Ok(None);
        };
        if object == "200.00000000" {
            let mut h = self.1.clone();
            h.write_pos = h.expire_pos;
            return Ok(Some(encode_to_bytes(&h, 0)));
        }
        if let Some(n) = object.strip_prefix("200.") {
            let n = u64::from_str_radix(n, 16).unwrap();
            let (last, offset) = self.1.locate(self.2).unwrap();
            if n > last {
                return Ok(None);
            }
            if n == last {
                b.truncate(offset as usize);
            }
        }
        Ok(Some(b))
    }
    fn omap(&self, object: &str) -> Result<Option<Omap>, Error> {
        self.0.omap(object)
    }
    fn omap_header(&self, object: &str) -> Result<Option<Bytes>, Error> {
        self.0.omap_header(object)
    }
}

fn is_stray(dir: u64) -> bool {
    (0x600..0x60a).contains(&dir)
}

fn lump(m: &MetaBlob, dir: u64) -> Option<&DirLump> {
    m.lumps.iter().find(|((d, _), _)| *d == dir).map(|(_, l)| l)
}

/// Every inode an event wrote as changed, with its directory.
fn changed(m: &MetaBlob) -> impl Iterator<Item = (u64, &FullBit)> {
    m.lumps
        .iter()
        .flat_map(|((d, _), l)| l.full.iter().map(move |b| (*d, b)))
        .filter(|(_, b)| b.state & 1 != 0)
}

fn diff(what: &str, a: &impl std::fmt::Debug, b: &impl std::fmt::Debug, out: &mut Vec<String>) {
    let (a, b) = (format!("{a:#?}"), format!("{b:#?}"));
    for (x, y) in a.lines().zip(b.lines()).filter(|(x, y)| x != y) {
        out.push(format!("{what}: C++ {} rust {}", x.trim(), y.trim()));
    }
    if a.lines().count() != b.lines().count() {
        out.push(format!("{what}: different length"));
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let verbose = args.get(2).is_some_and(|a| a == "-v");
    let mut dump = Dump::default();
    for l in std::fs::read_to_string(&args[1])?.lines() {
        let f: Vec<&str> = l.split(' ').collect();
        let hex = |s: &str| Bytes::from(hex::decode(s).unwrap());
        if f[0] == "H" {
            dump.1.insert(f[1].into(), hex(f[2]));
            continue;
        }
        let o = dump.0.entry(f[1].into()).or_default();
        match f[0] {
            "D" => o.1.push((hex(f[2]).to_vec(), hex(f[3]))),
            "B" => o.0 = hex(f.get(2).unwrap_or(&"")),
            other => return Err(format!("line {other}").into()),
        }
    }
    let journal = read_journal(&dump, 0)?;
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let (mut differences, mut creates) = (0, 0);
    for (pos, e) in &journal.events {
        let Event::Update {
            kind, blob: cpp, ..
        } = e
        else {
            continue;
        };
        let kind = String::from_utf8_lossy(kind).into_owned();
        let create = ["openc", "mkdir", "symlink"].contains(&&*kind);
        if !create && !["link_local", "unlink_local", "rename"].contains(&&*kind) {
            continue;
        }
        // Creates are many.
        creates += usize::from(create);
        if create && creates > 150 {
            continue;
        }
        let src = Prefix(&dump, &journal.header, *pos);
        let (ns, before, _) = load(&src)?;
        assert_eq!(before.end, *pos);
        // Older dumps have no omap headers. The tables are not compared.
        let tables = load_tables(&src, 0, &before).unwrap_or(Tables {
            session_version: 0,
            sessions: BTreeMap::new(),
            ino_version: 0,
            free: Intervals::default(),
        });
        let mut w = match Writer::new(&src, ns, tables, &before) {
            Ok(w) => w,
            Err(e) => {
                *seen.entry(format!("{kind}: no writer: {e}")).or_default() += 1;
                continue;
            }
        };
        if let Some(((d, _), _)) = cpp.lumps.iter().find(|((d, _), _)| is_stray(*d)) {
            w.stray = d - 0x600;
        }
        if create {
            let new = cpp.allocated_ino.max(cpp.used_preallocated_ino);
            let (d, b) = changed(cpp)
                .find(|(_, b)| b.inode.ino == new)
                .ok_or("no new inode")?;
            let i = &b.inode;
            let who = Caller {
                uid: i.uid,
                gid: i.gid,
                stamp: i.ctime,
            };
            w.tables.free = Intervals::default();
            assert!(w.tables.free.insert(new, 1));
            let label = match w.create(d, &b.name, i.mode, &b.symlink, &i.layout, who) {
                Err(e) => format!("{kind}: refused: {e}"),
                Ok((_, bytes)) => {
                    let (list, _) = entries(1, *pos, bytes)?;
                    let Event::Update { blob: rust, .. } = decode_event(list[0].1.clone())? else {
                        return Err("not an update".into());
                    };
                    let mut out = Vec::new();
                    let header = |m: &MetaBlob| lump(m, d).map(|l| l.fnode.clone());
                    diff("directory header", &header(cpp), &header(&rust), &mut out);
                    // The whole new inode, without the range its client may write.
                    let mut want = b.clone();
                    want.inode.client_ranges.clear();
                    let got = changed(&rust).find(|(_, b)| b.inode.ino == new);
                    let got = got.map(|(_, b)| b.clone()).ok_or("no new inode")?;
                    diff("new inode", &want, &got, &mut out);
                    diff(
                        "new directory",
                        &lump(cpp, new),
                        &lump(&rust, new),
                        &mut out,
                    );
                    differences += out.len();
                    if verbose && !out.is_empty() {
                        println!("{kind} at {pos:#x}: {out:#?}");
                    }
                    let same = if out.is_empty() { "equal" } else { "DIFFERENT" };
                    format!("{kind}: {same}")
                }
            };
            *seen.entry(label).or_default() += 1;
            continue;
        }
        let null = cpp.lumps.iter().find(|(_, l)| !l.null.is_empty());
        let null = null.map(|((d, _), l)| (*d, l.null[0].name.clone()));
        let remote = cpp.lumps.iter().find(|(_, l)| !l.remote.is_empty());
        let remote = remote.map(|((d, _), l)| (*d, l.remote[0].name.clone(), l.remote[0].ino));
        // The inode the operation names, and whether it was the primary name.
        let (ino, primary) = match (&null, &remote) {
            (Some((d, n)), _) => match &w.ns.dirs[d][&(n.clone(), NOSNAP)].link {
                Link::Primary(s) => (s.inode.ino, true),
                Link::Remote { ino, .. } => (*ino, false),
                Link::Null => panic!("null"),
            },
            (None, Some((_, _, ino))) => (*ino, true),
            _ => panic!("{kind} at {pos:#x} without a name"),
        };
        let stamp: UTime = changed(cpp)
            .find(|(_, b)| b.inode.ino == ino)
            .map(|(_, b)| b.inode.ctime)
            .ok_or("no inode")?;
        let mut label = kind.clone();
        let mut over = None;
        let done = match &*kind {
            "link_local" => {
                let (d, n, _) = remote.clone().ok_or("no remote")?;
                w.link(ino, d, &n, stamp)
            }
            "unlink_local" => {
                let (d, n) = null.clone().ok_or("no null")?;
                let dir = w.ns.dirs.contains_key(&ino);
                label += match (dir, primary) {
                    (true, _) => " rmdir",
                    (_, true) => " primary",
                    _ => " remote",
                };
                match dir {
                    true => w.rmdir(d, &n, stamp),
                    false => w.unlink(d, &n, stamp),
                }
            }
            _ => {
                let (d, n) = null.clone().ok_or("no null")?;
                if is_stray(d) {
                    *seen
                        .entry("rename: out of stray, by the MDS".into())
                        .or_default() += 1;
                    continue;
                }
                let to = match &remote {
                    Some((d, n, _)) => (*d, n.clone()),
                    None => changed(cpp)
                        .find(|(_, b)| b.inode.ino == ino)
                        .map(|(d, b)| (d, b.name.clone()))
                        .ok_or("no new name")?,
                };
                over = w.ns.dirs[&to.0].get(&(to.1.clone(), NOSNAP)).cloned();
                label += if primary { " primary" } else { " remote" };
                label += if d == to.0 { " here" } else { " away" };
                label += match over.as_ref().map(|e| &e.link) {
                    None => "",
                    Some(Link::Primary(_)) => " over primary",
                    Some(_) => " over remote",
                };
                w.rename((d, &n), (to.0, &to.1), stamp)
                    .map(|b| b.expect("nothing to do"))
            }
        };
        let bytes = match done {
            Ok(b) => b,
            Err(e) => {
                let e = match e {
                    // Without the inode number, to count equal reasons.
                    Error::Unsupported(w) => format!("{} ...", &w[..w.len().min(9)]),
                    e => e.to_string(),
                };
                *seen.entry(format!("{label}: refused: {e}")).or_default() += 1;
                continue;
            }
        };
        let (list, _) = entries(1, *pos, bytes)?;
        let Event::Update {
            kind: k,
            blob: rust,
            ..
        } = decode_event(list[0].1.clone())?
        else {
            return Err("not an update".into());
        };
        assert_eq!(k, kind.as_bytes());
        let mut out = Vec::new();
        // The inodes of the operation, and the directories of their names.
        let mut inos = vec![ino];
        match over.map(|e| e.link) {
            Some(Link::Primary(s)) => inos.push(s.inode.ino),
            Some(Link::Remote { ino, .. }) => inos.push(ino),
            _ => {}
        }
        let mut dirs: Vec<u64> = null.iter().map(|(d, _)| *d).collect();
        dirs.extend(remote.iter().map(|(d, ..)| *d));
        for i in inos {
            let a: Vec<_> = changed(cpp).filter(|(_, b)| b.inode.ino == i).collect();
            let b: Vec<_> = changed(&rust).filter(|(_, b)| b.inode.ino == i).collect();
            // C++ may write an inode twice; the last one counts.
            match (a.last(), b.as_slice()) {
                (Some((d1, x)), [(d2, y)]) => {
                    diff("directory", d1, d2, &mut out);
                    diff("inode", x, y, &mut out);
                    dirs.push(*d1);
                }
                (a, b) => out.push(format!("inode {i:x}: {} and {}", a.is_some(), b.len())),
            }
        }
        dirs.sort();
        dirs.dedup();
        for d in dirs {
            let (Some(a), Some(b)) = (lump(cpp, d), lump(&rust, d)) else {
                out.push(format!("directory {d:x} in one event only"));
                continue;
            };
            let what = if is_stray(d) { "stray" } else { "directory" };
            diff(&format!("{what} header"), &a.fnode, &b.fnode, &mut out);
            diff(&format!("{what} remote"), &a.remote, &b.remote, &mut out);
            diff(&format!("{what} null"), &a.null, &b.null, &mut out);
        }
        diff(
            "renamed",
            &cpp.renamed_dirino,
            &rust.renamed_dirino,
            &mut out,
        );
        let result = if out.is_empty() { "equal" } else { "DIFFERENT" };
        *seen.entry(format!("{label}: {result}")).or_default() += 1;
        differences += out.len();
        if verbose && !out.is_empty() {
            println!("{label} at {pos:#x} inode {ino:x}");
            for l in out {
                println!("    {l}");
            }
        }
    }
    for (k, n) in seen {
        println!("{n:5} {k}");
    }
    println!("{differences} differences");
    Ok(())
}
