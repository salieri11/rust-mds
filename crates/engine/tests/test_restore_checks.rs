//! A whole state needs its root, and every directory a parent that names it.

mod common;

use common::{C1, Fs, ROOT};
use engine::journal::{JournalRecord, MemJournal, RecordKind};
use engine::{Engine, EngineCheckpoint, EngineConfig};

fn accepted(cp: EngineCheckpoint) -> bool {
    let journal = MemJournal::at_seq(cp.covered_seq, true);
    Engine::restore(EngineConfig::default(), journal, cp).is_ok()
}

#[test]
fn an_incomplete_state_is_refused() {
    let mut fs = Fs::new();
    let d = fs.mkdir(C1, ROOT, "d").unwrap();
    let mut sound = fs.e.checkpoint().unwrap();
    sound.sessions.clear();
    assert!(accepted(sound.clone()), "control");
    let mut cp = sound.clone();
    cp.inodes.retain(|i| i.core.ino != ROOT);
    assert!(!accepted(cp), "no root");
    let mut cp = sound.clone();
    let dir = cp.inodes.iter_mut().find(|i| i.core.ino == d).unwrap();
    dir.parent = Some((ROOT, b"other".to_vec()));
    assert!(!accepted(cp), "parent and dentry disagree");
    let mut cp = sound.clone();
    cp.ino_alloc.free.clear();
    cp.ino_alloc.delegated.clear();
    cp.ino_alloc.floor = d;
    assert!(!accepted(cp), "inode beyond the allocator floor");
    let mut cp = sound;
    let root = cp.inodes.iter_mut().find(|i| i.core.ino == ROOT).unwrap();
    root.entries.clear();
    root.core.dirstat.nsubdirs = 0;
    let dir = cp.inodes.iter_mut().find(|i| i.core.ino == d).unwrap();
    dir.parent = Some((d - 1, b"d".to_vec()));
    assert!(!accepted(cp), "absent parent");
}

/// The session still holds the reply that names the file.
#[test]
fn a_purge_of_a_retained_reply_target_is_refused() {
    let mut fs = Fs::new();
    let f = fs.mkfile(C1, ROOT, "f").unwrap();
    let d = fs.mkdir(C1, ROOT, "d").unwrap();
    let cp = fs.e.checkpoint().unwrap();
    assert!(cp.sessions[0].completed_requests.len() >= 2, "control");
    for ino in [f, d] {
        let journal = MemJournal::at_seq(cp.covered_seq, false);
        let mut e = Engine::restore(EngineConfig::default(), journal, cp.clone()).unwrap();
        let mut record = JournalRecord::new(RecordKind::Purge);
        record.purged.push(ino);
        let error = e.replay_record(cp.covered_seq + 1, &record).unwrap_err();
        assert!(
            error.to_string().contains("reference retirement"),
            "{error}"
        );
    }
}
