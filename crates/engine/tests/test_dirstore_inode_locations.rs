//! Where each image of a record lives in the namespace.
//!
//! Every inode image in a journal record names where its primary dentry
//! lives after the record: `(dir, name)`, the root, or the stray set. The
//! writeback worker folds an image into that directory object without
//! reading engine memory. This test recomputes the primary link of each
//! inode from the dentry updates of the records alone and compares.

mod common;

use std::collections::BTreeMap;

use common::{C1, C2, Fs, ROOT};
use engine::journal::{InodeLocation, JournalRecord};
use engine::types::Ino;

/// Apply each record's dentry updates in order and check its locations.
fn check_locations(records: &[(u64, JournalRecord)]) -> usize {
    // (dir, name) -> (ino, primary)
    let mut names: BTreeMap<(Ino, Vec<u8>), (Ino, bool)> = BTreeMap::new();
    let mut checked = 0;
    for (seq, rec) in records {
        for d in &rec.dentries {
            match d.link {
                Some(link) => {
                    names.insert((d.dir, d.name.clone()), (link.ino, link.primary));
                }
                None => {
                    names.remove(&(d.dir, d.name.clone()));
                }
            }
        }
        if rec.inodes.is_empty() {
            continue;
        }
        assert_eq!(
            rec.inode_locations.len(),
            rec.inodes.len(),
            "record {seq} ({:?}) must locate every image",
            rec.kind
        );
        for (image, location) in rec.inodes.iter().zip(&rec.inode_locations) {
            let primary = names
                .iter()
                .find(|(_, (ino, primary))| *ino == image.ino && *primary)
                .map(|((dir, name), _)| (*dir, name.clone()));
            let expected = if image.ino == ROOT {
                InodeLocation::Root
            } else if let Some((dir, name)) = primary {
                InodeLocation::Primary { dir, name }
            } else {
                InodeLocation::Stray
            };
            assert_eq!(
                *location, expected,
                "record {seq} ({:?}) ino {:#x}",
                rec.kind, image.ino
            );
            checked += 1;
        }
    }
    checked
}

#[test]
fn every_image_names_its_primary_dentry() {
    let mut fs = Fs::new();
    let a = fs.mkdir(C1, ROOT, "a").unwrap();
    let b = fs.mkdir(C1, ROOT, "b").unwrap();
    fs.mkdir(C1, a, "sub").unwrap();
    let f = fs.mkfile(C1, a, "f").unwrap();
    let sub = fs.lookup(C1, a, "sub").unwrap();
    let g = fs.mkfile(C2, sub, "g").unwrap();
    // A hard link keeps the primary where it is.
    fs.link(C1, b, "f-link", f).unwrap();
    // Rename in one directory, across directories, and over a target.
    fs.rename(C1, a, "f", a, "f2").unwrap();
    fs.rename(C1, a, "f2", b, "f3").unwrap();
    fs.mkfile(C1, b, "victim").unwrap();
    fs.rename(C2, sub, "g", b, "victim").unwrap();
    // A directory moves with its subtree.
    fs.rename(C1, a, "sub", b, "sub2").unwrap();
    // Attribute change on an inode that keeps its place.
    fs.setattr(
        C2,
        g,
        engine::SetattrArgs {
            mask: engine::consts::CEPH_SETATTR_MODE,
            mode: 0o100600,
            ..Default::default()
        },
    )
    .unwrap();
    // Removing the primary name of a hard-linked inode.
    fs.unlink(C1, b, "f3").unwrap();
    // An unlinked file still held by its creator's caps becomes a stray.
    let h = fs.mkfile(C1, b, "held").unwrap();
    fs.unlink(C1, b, "held").unwrap();
    assert!(fs.e.inode(h).is_some(), "held file stays alive as a stray");
    fs.rmdir(C1, b, "sub2").unwrap();

    let records = fs.e.journal().records().to_vec();
    let checked = check_locations(&records);
    assert!(checked >= 20, "checked {checked} images");
    // The stray case was exercised.
    assert!(records.iter().any(|(_, r)| {
        r.inodes
            .iter()
            .zip(&r.inode_locations)
            .any(|(i, l)| i.ino == h && *l == InodeLocation::Stray)
    }));
}
