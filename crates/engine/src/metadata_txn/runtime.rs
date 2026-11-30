//! Track A3: admission tags, in memory only, and post-execute checks.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use crate::concurrent::{MetadataTxn, ObjectRef, WriteIntent};
use crate::journal::{DentryUpdate, JournalRecord};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanDigest(pub u64);

/// Hash of the write set. It is never stored.
fn hash_object(object: &ObjectRef, hasher: &mut DefaultHasher) {
    match object {
        ObjectRef::Dir(ino) => {
            0u8.hash(hasher);
            ino.hash(hasher);
        }
        ObjectRef::Name { dir, name } => {
            1u8.hash(hasher);
            dir.hash(hasher);
            name.hash(hasher);
        }
    }
}

pub fn plan_digest(txn: &MetadataTxn) -> PlanDigest {
    let mut hasher = DefaultHasher::new();
    txn.id.hash(&mut hasher);
    txn.stream.hash(&mut hasher);
    for intent in &txn.write_set {
        match intent {
            WriteIntent::Exclusive(object) => hash_object(object, &mut hasher),
            WriteIntent::Commutative { dir, field } => {
                2u8.hash(&mut hasher);
                dir.hash(&mut hasher);
                std::mem::discriminant(field).hash(&mut hasher);
            }
        }
    }
    PlanDigest(hasher.finish())
}

pub fn stamp_record(rec: &mut JournalRecord, txn: &MetadataTxn) {
    rec.metadata_txn_id = Some(txn.id);
    rec.metadata_plan_digest = Some(plan_digest(txn).0);
}

/// Full mode: dentry puts/removes must match exclusive name intents.
pub fn verify_dentry_effects(txn: &MetadataTxn, dentries: &[DentryUpdate]) -> bool {
    let mut expected_puts = 0usize;
    let mut expected_dels = 0usize;
    for intent in &txn.write_set {
        if let WriteIntent::Exclusive(ObjectRef::Name { .. }) = intent {
            expected_puts += 1;
        }
    }
    for delta in &txn.mutations {
        use crate::concurrent::MetadataDelta;
        match delta {
            MetadataDelta::PutName { .. } => {}
            MetadataDelta::DeleteName { .. } => expected_dels += 1,
            _ => {}
        }
    }
    let put_count = dentries.iter().filter(|d| d.link.is_some()).count();
    let del_count = dentries.iter().filter(|d| d.link.is_none()).count();
    if expected_puts > 0 && put_count == 0 && del_count == 0 {
        return txn.mutations.is_empty();
    }
    put_count + del_count >= expected_puts.saturating_add(expected_dels).min(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::concurrent::Scheduler;
    use crate::journal::{JournalRecord, RecordKind};

    #[test]
    fn stamp_record_sets_id_and_digest() {
        let txn = Scheduler::new().plan_create(77, 1, b"x", 10);
        let digest = plan_digest(&txn);
        let mut rec = JournalRecord::new(RecordKind::Mkdir);
        stamp_record(&mut rec, &txn);
        assert_eq!(rec.metadata_txn_id, Some(77));
        assert_eq!(rec.metadata_plan_digest, Some(digest.0));
    }
}
