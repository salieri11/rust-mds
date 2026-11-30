//! Reserved journal slots and a pending queue, in memory. Completion advances
//! only a contiguous prefix that the storage worker confirmed.

use std::collections::VecDeque;

use engine::{Journal, JournalError, JournalRecord, RecordPermit, g5_serve};

/// Admission bound of one record (`JournalRecord::size_bound`).
pub const MAX_RECORD_BYTES: usize = 1 << 20;
/// Group commit bound: records in one write.
const BATCH_RECORDS: usize = 64;

#[derive(Debug)]
pub struct Write {
    pub seq: u64,
    pub record: JournalRecord,
}

pub struct DaemonJournal {
    submitted: u64,
    committed: u64,
    /// Holds reserved but not yet submitted.
    reserved: usize,
    pipeline_depth: usize,
    enabled: bool,
    failed: Option<JournalError>,
    pending: VecDeque<Write>,
    in_flight: bool,
    /// Last sequence of the batch now in flight.
    in_flight_last: u64,
}

impl DaemonJournal {
    pub fn closed(covered: u64) -> Self {
        Self {
            submitted: covered,
            committed: covered,
            reserved: 0,
            pipeline_depth: 1,
            enabled: false,
            failed: None,
            pending: VecDeque::new(),
            in_flight: false,
            in_flight_last: 0,
        }
    }

    pub fn set_pipeline_depth(&mut self, depth: usize) {
        self.pipeline_depth = g5_serve::clamp_pipeline_depth(depth);
    }

    /// A pipelined journal admits new requests while records are uncommitted.
    pub fn can_admit_while_waiting(&self) -> bool {
        self.pipeline_depth > 1 && self.admission_slots() > 0
    }

    fn outstanding(&self) -> usize {
        self.reserved
            + self
                .submitted
                .saturating_sub(self.committed)
                .min(usize::MAX as u64) as usize
    }

    pub fn enable(&mut self, tail: u64) -> Result<(), JournalError> {
        if self.outstanding() > 0
            || self.in_flight
            || !self.pending.is_empty()
            || tail < self.submitted
        {
            return Err(JournalError::Corrupt);
        }
        self.submitted = tail;
        self.committed = tail;
        self.enabled = true;
        Ok(())
    }

    pub fn reserve(&mut self) -> Option<RecordPermit> {
        if !self.enabled || self.failed.is_some() || self.outstanding() >= self.pipeline_depth {
            return None;
        }
        self.reserved += 1;
        Some(RecordPermit {
            max_record_bytes: MAX_RECORD_BYTES,
        })
    }

    pub fn release(&mut self, permit: Option<RecordPermit>) {
        if permit.is_some() {
            self.reserved = self.reserved.saturating_sub(1);
        }
    }

    pub fn take_write(&mut self) -> Option<Write> {
        if self.in_flight || self.pending.is_empty() {
            return None;
        }
        let write = self.pending.pop_front()?;
        self.in_flight = true;
        self.in_flight_last = write.seq;
        Some(write)
    }

    /// Group commit. Take every queued record, in order, up to the batch
    /// bound, as one write. Only one batch is in flight. Records that arrive
    /// while it is in flight form the next batch, so the batch grows with load
    /// and a lone request is not delayed.
    pub fn take_writes(&mut self) -> Vec<Write> {
        if self.in_flight || self.pending.is_empty() {
            return Vec::new();
        }
        let count = self.pending.len().min(BATCH_RECORDS);
        let batch: Vec<_> = self.pending.drain(..count).collect();
        if let Some(last) = batch.last() {
            self.in_flight = true;
            self.in_flight_last = last.seq;
        }
        batch
    }

    /// Mark the in-flight batch durable. `seq` is its last record.
    pub fn complete(&mut self, seq: u64) -> Result<(), JournalError> {
        if self.failed.is_some()
            || !self.in_flight
            || seq != self.in_flight_last
            || seq <= self.committed
            || seq > self.submitted
        {
            return Err(JournalError::Corrupt);
        }
        self.committed = seq;
        self.in_flight = false;
        Ok(())
    }

    pub fn fail(&mut self, error: JournalError) {
        self.failed = Some(error);
        self.pending.clear();
        self.reserved = 0;
        self.in_flight = false;
        self.in_flight_last = 0;
        self.enabled = false;
    }

    pub fn busy(&self) -> bool {
        self.outstanding() > 0 || self.in_flight
    }
}

impl Journal for DaemonJournal {
    fn submit(&mut self, record: JournalRecord) -> Result<u64, JournalError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        if !self.enabled || self.reserved == 0 {
            return Err(JournalError::Capacity);
        }
        self.reserved -= 1;
        let seq = self.submitted.checked_add(1).ok_or(JournalError::Corrupt)?;
        self.submitted = seq;
        self.pending.push_back(Write { seq, record });
        Ok(seq)
    }

    fn committed_seq(&self) -> u64 {
        self.committed
    }

    fn flush(&mut self) {}

    fn admission_slots(&self) -> usize {
        self.pipeline_depth.saturating_sub(self.outstanding())
    }
}

/// Builds the initial state of tests.
#[cfg(test)]
pub struct SeedJournal(u64);
#[cfg(test)]
impl SeedJournal {
    pub fn new() -> Self {
        Self(0)
    }
}
#[cfg(test)]
impl Journal for SeedJournal {
    fn submit(&mut self, _: JournalRecord) -> Result<u64, JournalError> {
        self.0 += 1;
        Ok(self.0)
    }
    fn committed_seq(&self) -> u64 {
        self.0
    }
    fn flush(&mut self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reservation_recovered_sequence_and_completion_are_not_submission() {
        let mut journal = DaemonJournal::closed(7);
        assert!(journal.reserve().is_none());
        journal.enable(9).unwrap();
        assert!(
            journal
                .submit(JournalRecord::new(engine::journal::RecordKind::Setattr))
                .is_err()
        );
        let _permit = journal.reserve().unwrap();
        assert_eq!(journal.admission_slots(), 0);
        assert_eq!(
            journal
                .submit(JournalRecord::new(engine::journal::RecordKind::Setattr))
                .unwrap(),
            10
        );
        assert_eq!(journal.committed_seq(), 9);
        let write = journal.take_write().unwrap();
        assert_eq!(write.seq, 10);
        assert!(journal.reserve().is_none());
        journal.complete(10).unwrap();
        assert_eq!(journal.committed_seq(), 10);
        assert_eq!(journal.admission_slots(), 1);
        assert!(journal.reserve().is_some());
        assert!(journal.reserve().is_none());
        journal.fail(JournalError::Fenced);
        assert!(journal.take_write().is_none());
        assert!(journal.complete(10).is_err());
        assert!(journal.reserve().is_none());
    }

    #[test]
    fn pipeline_queues_multiple_submits_before_completion() {
        let mut journal = DaemonJournal::closed(0);
        journal.set_pipeline_depth(3);
        journal.enable(0).unwrap();
        let record = || JournalRecord::new(engine::journal::RecordKind::Setattr);
        for _ in 0..3 {
            journal.reserve().unwrap();
        }
        assert!(journal.reserve().is_none());
        assert_eq!(journal.submit(record()).unwrap(), 1);
        assert_eq!(journal.submit(record()).unwrap(), 2);
        assert_eq!(journal.submit(record()).unwrap(), 3);
        assert_eq!(journal.pending.len(), 3);
        assert_eq!(journal.committed_seq(), 0);
        assert_eq!(journal.take_write().unwrap().seq, 1);
        journal.complete(1).unwrap();
        assert_eq!(journal.take_write().unwrap().seq, 2);
        journal.complete(2).unwrap();
        assert_eq!(journal.take_write().unwrap().seq, 3);
        journal.complete(3).unwrap();
        assert_eq!(journal.committed_seq(), 3);
    }

    #[test]
    fn group_commit_takes_every_queued_record_as_one_write_and_completes_together() {
        let mut journal = DaemonJournal::closed(0);
        journal.set_pipeline_depth(8);
        journal.enable(0).unwrap();
        let record = || JournalRecord::new(engine::journal::RecordKind::Setattr);
        for _ in 0..5 {
            journal.reserve().unwrap();
        }
        for _ in 0..3 {
            journal.submit(record()).unwrap();
        }
        let first = journal.take_writes();
        assert_eq!(first.iter().map(|w| w.seq).collect::<Vec<_>>(), [1, 2, 3]);
        // Records that arrive while a batch is in flight wait for the next one.
        for _ in 0..2 {
            journal.submit(record()).unwrap();
        }
        assert!(journal.take_writes().is_empty());
        assert!(
            journal.complete(2).is_err(),
            "only the batch tail completes"
        );
        journal.complete(3).unwrap();
        assert_eq!(journal.committed_seq(), 3);
        let second = journal.take_writes();
        assert_eq!(second.iter().map(|w| w.seq).collect::<Vec<_>>(), [4, 5]);
        journal.complete(5).unwrap();
        assert_eq!(journal.committed_seq(), 5);
        assert!(journal.take_writes().is_empty());
    }

    #[test]
    fn group_commit_respects_the_record_bound() {
        let mut journal = DaemonJournal::closed(0);
        journal.enable(0).unwrap();
        for seq in 1..=BATCH_RECORDS as u64 + 1 {
            journal.pending.push_back(Write {
                seq,
                record: JournalRecord::new(engine::journal::RecordKind::Setattr),
            });
            journal.submitted = seq;
        }
        for expected in [BATCH_RECORDS, 1] {
            let batch = journal.take_writes();
            assert_eq!(batch.len(), expected);
            journal.complete(batch.last().unwrap().seq).unwrap();
        }
    }
}
