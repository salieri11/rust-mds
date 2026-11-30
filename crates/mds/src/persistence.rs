//! The interface between the server and its storage worker. Both live in this
//! process: commands and events are values on a channel and have no encoding.
//! Only `crates/cephfs` reads and writes stored bytes, in the Ceph format.

use std::collections::BTreeMap;

use denc::{Bytes, Decode, EntityAddrVec};
use engine::{EngineCheckpoint, InoRange, JournalRecord, SessionKey};
use monc::{MdsMap, MdsState};
use tokio::sync::watch;

use crate::fencing::Membership;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreError {
    Io,
    Fenced,
    Corrupt,
    WrongFormat,
    MissingState,
}
impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for StoreError {}

/// The rank incarnation that a command or an event belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnerToken {
    pub rank: u64,
    pub incarnation: u64,
    pub gid: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSessionRecord {
    pub client: u64,
    /// Identifies one OPEN decision.
    pub open_id: [u8; 16],
    pub authenticated_entity: String,
    pub authorization_context: Bytes,
    pub peer_addresses: EntityAddrVec,
    pub client_features: u64,
    pub server_features: u64,
    /// Includes root, uuid and timeout.
    pub metadata: BTreeMap<Bytes, Bytes>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionLifecycle {
    Open,
    Closing,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRecord {
    pub key: SessionKey,
    pub identity: NewSessionRecord,
    pub lifecycle: SessionLifecycle,
    pub cleanup_seq: Option<u64>,
}

fn check_authority(
    rx: &watch::Receiver<Authority>,
    expected: Membership,
    creating: bool,
) -> Result<(), StoreError> {
    let now = *rx.borrow();
    if now.membership != Some(expected)
        || !now.healthy
        || (creating && now.state != MdsState::CREATING)
        || !matches!(
            now.state,
            MdsState::CREATING
                | MdsState::STARTING
                | MdsState::REPLAY
                | MdsState::RESOLVE
                | MdsState::RECONNECT
                | MdsState::REJOIN
                | MdsState::CLIENTREPLAY
                | MdsState::ACTIVE
                | MdsState::STOPPING
        )
    {
        return Err(StoreError::Fenced);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Authority {
    pub membership: Option<Membership>,
    pub state: MdsState,
    pub healthy: bool,
}
pub struct Gate {
    pub rx: watch::Receiver<Authority>,
    pub expected: Membership,
}
impl Gate {
    pub async fn wait(&mut self, creating: bool) -> Result<(), StoreError> {
        check_authority(&self.rx, self.expected, creating)
    }
}

pub struct Loaded {
    pub owner: OwnerToken,
    pub tail: u64,
    pub state: EngineCheckpoint,
    pub records: Vec<(u64, JournalRecord)>,
    pub sessions: Vec<SessionRecord>,
    pub initial_range: InoRange,
    pub barrier: u32,
}

#[derive(Clone)]
pub enum CommandKind {
    /// Group commit: consecutive records from `first`.
    Append {
        first: u64,
        records: Vec<JournalRecord>,
    },
    Open(NewSessionRecord),
    Closing(SessionKey),
    Closed {
        key: SessionKey,
        cleanup_seq: u64,
    },
}
#[derive(Clone)]
pub struct Command {
    pub owner: OwnerToken,
    pub operation: u64,
    pub kind: CommandKind,
}
pub enum EventKind {
    Loaded(Box<Loaded>),
    Committed(u64),
    Opened(SessionRecord),
    Closing(SessionKey),
    Closed { key: SessionKey, cleanup_seq: u64 },
    Failed(StoreError),
}
pub struct Event {
    pub membership: Membership,
    pub owner: Option<OwnerToken>,
    pub operation: u64,
    pub kind: EventKind,
}

pub struct Start {
    pub owner: OwnerToken,
    pub creating: bool,
    pub failure_epoch: u32,
    pub operation: u64,
}

pub fn rank_owner(membership: Membership) -> Result<OwnerToken, StoreError> {
    if membership.rank != 0 || membership.gid == 0 || membership.incarnation <= 0 {
        return Err(StoreError::Fenced);
    }
    Ok(OwnerToken {
        rank: 0,
        incarnation: membership.incarnation as u64,
        gid: membership.gid,
    })
}

pub fn operation_id(gid: u64, operation: u64) -> [u8; 16] {
    let mut id = [0; 16];
    id[..8].copy_from_slice(&gid.to_le_bytes());
    id[8..].copy_from_slice(&operation.to_le_bytes());
    id
}

pub fn decode_filesystems(mut front: Bytes) -> denc::Result<Vec<(u64, MdsMap)>> {
    let _epoch = u32::decode(&mut front)?;
    let mut frame = denc::decode_start(&mut front, 8, "FSMap")?;
    let b = &mut frame.body;
    let _epoch = u32::decode(b)?;
    let _next_id = u64::decode(b)?;
    let _legacy = i32::decode(b)?;
    let _compat = monc::CompatSet::decode(b)?;
    let _multiple = bool::decode(b)?;
    let count = u32::decode(b)?;
    let mut filesystems = Vec::new();
    // Never allocate from an unchecked wire count.
    for _ in 0..count.min(1024) {
        let mut fs = denc::decode_start(b, 2, "Filesystem")?;
        let id = i32::decode(&mut fs.body)?;
        let mut encoded = Bytes::decode(&mut fs.body)?;
        let map = MdsMap::decode(&mut encoded)?;
        if id < 0 || filesystems.iter().any(|(old, _)| *old == id as u64) {
            return Err(denc::DecodeError::Invalid {
                what: "Filesystem",
                detail: "invalid or duplicate id".into(),
            });
        }
        filesystems.push((id as u64, map));
    }
    if count > 1024 {
        return Err(denc::DecodeError::Invalid {
            what: "FSMap",
            detail: "filesystem count exceeds budget".into(),
        });
    }
    Ok(filesystems)
}

#[cfg(test)]
mod tests;
