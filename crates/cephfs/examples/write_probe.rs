//! Build journal entries on top of a dump of a metadata pool, reload the result
//! and check that it is the state the writer expects. Prints where to write the
//! bytes: `<object> <offset> <hex>`. It writes nothing itself.
//!
//! Usage: write_probe <dump> <directory path> <data pool id> [--wrong-stats]

use cephfs::inode::{Layout, NOSNAP};
use cephfs::load::{Error, Omap, Source, load, load_tables};
use cephfs::write::{Attrs, Caller, Writer};
use denc::{Bytes, UTime};
use std::collections::BTreeMap;

#[derive(Default, Clone)]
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
    let top = w.lookup(&args[2]).ok_or("no such directory")?;
    // A control for the checks that read the result: wrong statistics.
    if args.get(4).is_some_and(|a| a == "--wrong-stats") {
        let f = w.ns.fnodes.get_mut(&(top, 0)).ok_or("no fragment header")?;
        f.fragstat.nfiles += 5;
        f.accounted_fragstat.nfiles += 5;
    }
    let layout = Layout {
        stripe_unit: 1 << 22,
        stripe_count: 1,
        object_size: 1 << 22,
        pool_id: args[3].parse()?,
        pool_ns: vec![],
    };
    let mut clock = 1_795_990_000;
    let mut who = || {
        clock += 1;
        Caller {
            uid: 1000,
            gid: 1001,
            stamp: UTime {
                sec: clock,
                nsec: 7,
            },
        }
    };
    let (object, offset) = w.locate()?;
    let mut out = Vec::new();
    let mut add = |b: Bytes| out.extend_from_slice(&b);
    let (d, b) = w.create(top, b"rust", 0o040755, b"", &layout, who())?;
    add(b);
    let (sub, b) = w.create(d, b"sub", 0o042775, b"", &layout, who())?;
    add(b);
    for i in 0..20 {
        let dir = if i % 2 == 0 { d } else { sub };
        let name = format!("f{i}");
        let (f, b) = w.create(dir, name.as_bytes(), 0o100640, b"", &layout, who())?;
        add(b);
        if i % 5 == 0 {
            let a = Attrs {
                mode: Some(0o4751),
                uid: Some(42),
                gid: Some(43),
                mtime: Some(UTime {
                    sec: 1_600_000_000 + i,
                    nsec: 9,
                }),
            };
            add(w.setattr(f, &a, who().stamp)?);
            let v = format!("v{i}").into_bytes();
            add(w.setxattr(f, b"user.rust", &v, who().stamp)?);
        }
    }
    let (_, b) = w.create(d, b"link", 0o120777, b"sub/f1", &layout, who())?;
    add(b);
    let (deep, b) = w.create(sub, b"deep", 0o040700, b"", &layout, who())?;
    add(b);
    let (_, b) = w.create(
        deep,
        "\u{fc}n\u{ef}_head".as_bytes(),
        0o100600,
        b"",
        &layout,
        who(),
    )?;
    add(b);
    // Refusals leave the state alone.
    let before = (w.position(), w.tables.clone());
    assert!(w.create(d, b"sub", 0o040755, b"", &layout, who()).is_err());
    assert!(w.create(d, b"a/b", 0o040755, b"", &layout, who()).is_err());
    assert_eq!(before, (w.position(), w.tables.clone()));
    if offset + out.len() as u64 > u64::from(journal.header.layout.object_size) {
        return Err("the entries do not fit in one journal object".into());
    }

    let mut after = dump.clone();
    let name = format!("200.{object:08x}");
    let o = after.0.get_mut(&name).ok_or("no journal object")?;
    assert_eq!(o.0.len() as u64, offset, "the journal ends elsewhere");
    let mut data = o.0.to_vec();
    data.extend_from_slice(&out);
    o.0 = data.into();
    let (ns, journal, _) = load(&after)?;
    assert_eq!(journal.end, w.position());
    assert_eq!(journal.torn, 0);
    assert_eq!(load_tables(&after, 0, &journal)?, w.tables, "tables");
    for (dir, entries) in &w.ns.dirs {
        assert_eq!(ns.dirs.get(dir), Some(entries), "directory {dir:x}");
    }
    assert_eq!(ns.dirs.len(), w.ns.dirs.len());
    assert_eq!(ns.roots[&1], w.ns.roots[&1], "root");
    assert_eq!(ns.fnodes, w.ns.fnodes, "fragment headers");
    let added = ns.dirs[&d].keys().filter(|(_, s)| *s == NOSNAP).count();
    eprintln!(
        "reload equals the writer; {} bytes, {added} names in /rust",
        out.len()
    );
    println!("{name} {offset} {}", hex::encode(&out));
    Ok(())
}
