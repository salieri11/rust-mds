//! Do the operations of a file on top of a dump of a metadata pool, reload the
//! result and check that it is the state the writer expects. Prints where to
//! write the bytes: `<object> <offset> <hex>`. It writes nothing itself.
//!
//! One operation on each line, with paths that have no spaces: `create <path>`,
//! `mkdir <path>`, `unlink <path>`, `rmdir <path>`, `link <path> <new path>`,
//! `rename <path> <new path>`.
//!
//! Usage: ops_probe <dump> <operations> <data pool id>

use cephfs::inode::{Layout, NOSNAP};
use cephfs::load::{Error, Link, Omap, Source, load, load_tables};
use cephfs::write::{Caller, Writer};
use denc::{Bytes, UTime};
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

/// The directory and the name of a path.
fn split<'a>(w: &Writer, path: &'a str) -> Result<(u64, &'a [u8]), String> {
    let (dir, name) = path.rsplit_once('/').ok_or("not a path")?;
    let dir = w.lookup(dir).ok_or(format!("no directory {dir}"))?;
    Ok((dir, name.as_bytes()))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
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
    let (ns, journal, _) = load(&dump)?;
    let tables = load_tables(&dump, 0, &journal)?;
    let mut w = Writer::new(&dump, ns, tables, &journal)?;
    let layout = Layout {
        stripe_unit: 1 << 22,
        stripe_count: 1,
        object_size: 1 << 22,
        pool_id: args[3].parse()?,
        pool_ns: vec![],
    };
    let (object, offset) = w.locate()?;
    let mut out = Vec::new();
    let mut count = 0;
    for (sec, l) in (1_795_995_000..).zip(std::fs::read_to_string(&args[2])?.lines()) {
        let f: Vec<&str> = l.split(' ').collect();
        let stamp = UTime { sec, nsec: 11 };
        let who = Caller {
            uid: 1000,
            gid: 1001,
            stamp,
        };
        let (dir, name) = split(&w, f[1])?;
        let bytes = match f[0] {
            "create" => w
                .create(dir, name, 0o100640, b"", &layout, who)
                .map(|x| x.1),
            "mkdir" => w
                .create(dir, name, 0o040755, b"", &layout, who)
                .map(|x| x.1),
            "unlink" => w.unlink(dir, name, stamp),
            "rmdir" => w.rmdir(dir, name, stamp),
            "link" => {
                let ino = match &w.ns.dirs[&dir][&(name.to_vec(), NOSNAP)].link {
                    Link::Primary(s) => s.inode.ino,
                    Link::Remote { ino, .. } => *ino,
                    Link::Null => return Err("null".into()),
                };
                let (dir, name) = split(&w, f[2])?;
                w.link(ino, dir, name, stamp)
            }
            "rename" => {
                let to = split(&w, f[2])?;
                w.rename((dir, name), to, stamp)
                    .map(|b| b.expect("nothing to do"))
            }
            other => return Err(format!("operation {other}").into()),
        };
        out.extend_from_slice(&bytes.map_err(|e| format!("{l}: {e}"))?);
        count += 1;
        // The strays spread over every stray directory.
        w.stray += 1;
    }
    if offset + out.len() as u64 > u64::from(journal.header.layout.object_size) {
        return Err("the entries do not fit in one journal object".into());
    }
    let name = format!("200.{object:08x}");
    let o = dump.0.get_mut(&name).ok_or("no journal object")?;
    assert_eq!(o.0.len() as u64, offset, "the journal ends elsewhere");
    let mut data = o.0.to_vec();
    data.extend_from_slice(&out);
    o.0 = data.into();
    let (ns, journal, _) = load(&dump)?;
    assert_eq!((journal.end, journal.torn), (w.position(), 0));
    assert_eq!(load_tables(&dump, 0, &journal)?, w.tables, "tables");
    assert_eq!(ns.dirs, w.ns.dirs, "directories");
    assert_eq!(ns.roots, w.ns.roots, "base inodes");
    assert_eq!(ns.fnodes, w.ns.fnodes, "fragment headers");
    eprintln!(
        "reload equals the writer; {count} events, {} bytes",
        out.len()
    );
    println!("{name} {offset} {}", hex::encode(&out));
    Ok(())
}
