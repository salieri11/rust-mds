//! Dispatch harness with a storage worker that keeps everything in memory. It
//! restarts from what it accepted, encodes nothing and contacts no cluster.

use crate::{
    fencing::Membership,
    persistence::*,
    server::Server,
    session::{ClientLink, SessionMap},
};
use denc::{Bytes, EntityAddr, Message, RawMessage};
use engine::{Engine, EngineCheckpoint, EngineConfig, JournalRecord, SessionKey};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, watch};

#[derive(Clone)]
pub struct Peer {
    pub connection: u64,
    pub addr: EntityAddr,
    pub auth: String,
    pub output: Arc<Mutex<Vec<RawMessage>>>,
}
impl Peer {
    pub fn new(nonce: u32) -> Self {
        Self {
            connection: u64::from(nonce),
            addr: EntityAddr::new(
                denc::AddrType::LEGACY,
                "127.0.0.1:4000".parse().unwrap(),
                nonce,
            ),
            auth: "client.test".into(),
            output: Default::default(),
        }
    }
    pub fn clear(&self) {
        self.output.lock().unwrap().clear();
    }
}
impl ClientLink for Peer {
    fn connection_id(&self) -> u64 {
        self.connection
    }
    fn send_raw(&self, raw: RawMessage) -> bool {
        self.output.lock().unwrap().push(raw);
        true
    }
    fn features(&self) -> u64 {
        denc::features::ALL
    }
    fn peer_addr(&self) -> EntityAddr {
        self.addr
    }
    fn authenticated_identity(&self) -> Option<(String, Bytes)> {
        Some((self.auth.clone(), Bytes::new()))
    }
}
pub fn send<M: Message>(
    server: &mut Server,
    sessions: &mut SessionMap,
    client: u64,
    peer: &Peer,
    msg: M,
) {
    crate::daemon::dispatch_client_raw(
        server,
        sessions,
        client,
        Box::new(peer.clone()),
        vec![],
        msg.to_raw(peer.features()),
    );
}

/// What a restart finds: the base state, the accepted records and the sessions.
#[derive(Default)]
pub struct DiskState {
    pub base: Option<EngineCheckpoint>,
    pub records: Vec<(u64, JournalRecord)>,
    pub sessions: BTreeMap<SessionKey, SessionRecord>,
    pub appends: usize,
    pub fail_append: bool,
    next_incarnation: u64,
}
#[derive(Clone, Default)]
pub struct Disk(pub Arc<Mutex<DiskState>>);
impl Disk {
    fn load(&self, owner: OwnerToken, config: &EngineConfig) -> Loaded {
        let mut d = self.0.lock().unwrap();
        let state = d
            .base
            .get_or_insert_with(|| {
                Engine::new(config.clone(), crate::journal::SeedJournal::new())
                    .checkpoint()
                    .unwrap()
            })
            .clone();
        Loaded {
            owner,
            tail: d.records.last().map_or(state.covered_seq, |r| r.0),
            state,
            records: d.records.clone(),
            sessions: d.sessions.values().cloned().collect(),
            initial_range: config.ino_lease,
            barrier: 0,
        }
    }
    fn apply(&self, kind: CommandKind) -> EventKind {
        let mut d = self.0.lock().unwrap();
        match kind {
            CommandKind::Append { first, records } => {
                if std::mem::take(&mut d.fail_append) {
                    return EventKind::Failed(StoreError::Io);
                }
                let tail = d
                    .records
                    .last()
                    .map_or(d.base.as_ref().unwrap().covered_seq, |r| r.0);
                assert_eq!(first, tail + 1);
                d.appends += 1;
                d.records.extend((first..).zip(records));
                EventKind::Committed(d.records.last().unwrap().0)
            }
            CommandKind::Open(identity) => {
                let live = d.sessions.values().find(|r| {
                    r.key.client == identity.client && r.lifecycle != SessionLifecycle::Closed
                });
                let key = match live {
                    Some(row) => row.key,
                    None => {
                        d.next_incarnation += 1;
                        SessionKey {
                            client: identity.client,
                            incarnation: d.next_incarnation,
                        }
                    }
                };
                let row = SessionRecord {
                    key,
                    identity,
                    lifecycle: SessionLifecycle::Open,
                    cleanup_seq: None,
                };
                d.sessions.insert(key, row.clone());
                EventKind::Opened(row)
            }
            CommandKind::Closing(key) => {
                d.sessions.get_mut(&key).unwrap().lifecycle = SessionLifecycle::Closing;
                EventKind::Closing(key)
            }
            CommandKind::Closed { key, cleanup_seq } => {
                let row = d.sessions.get_mut(&key).unwrap();
                row.lifecycle = SessionLifecycle::Closed;
                row.cleanup_seq = Some(cleanup_seq);
                EventKind::Closed { key, cleanup_seq }
            }
        }
    }
}

pub struct Worker {
    pub tx: mpsc::Sender<Command>,
    pub rx: mpsc::Receiver<Event>,
    pub authority: watch::Sender<Authority>,
    pub config: EngineConfig,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Worker {
    pub async fn load(disk: Disk, incarnation: u64, config: EngineConfig) -> (Loaded, Self) {
        let mut worker = Self::launch(disk, incarnation, config);
        let EventKind::Loaded(loaded) = worker.event().await.kind else {
            panic!("worker did not load");
        };
        (*loaded, worker)
    }
    pub fn launch(disk: Disk, incarnation: u64, config: EngineConfig) -> Self {
        let membership = Membership {
            rank: 0,
            incarnation: incarnation as i32,
            gid: incarnation,
        };
        let owner = rank_owner(membership).unwrap();
        let (authority, _) = watch::channel(Authority {
            membership: Some(membership),
            state: monc::MdsState::REPLAY,
            healthy: true,
        });
        let (tx, mut commands) = mpsc::channel::<Command>(64);
        let (events, rx) = mpsc::channel(64);
        let start = config.clone();
        let task = tokio::spawn(async move {
            let send = async |operation, kind| {
                let event = Event {
                    membership,
                    owner: Some(owner),
                    operation,
                    kind,
                };
                events.send(event).await.is_ok()
            };
            let loaded = disk.load(owner, &start);
            send(1, EventKind::Loaded(Box::new(loaded))).await;
            while let Some(command) = commands.recv().await {
                assert_eq!(command.owner, owner);
                let kind = disk.apply(command.kind);
                let failed = matches!(kind, EventKind::Failed(_));
                if !send(command.operation, kind).await || failed {
                    return;
                }
            }
        });
        Self {
            tx,
            rx,
            authority,
            config,
            task,
        }
    }
    pub fn server(&self, loaded: Loaded) -> Server {
        Server::from_loaded(
            "a".into(),
            self.config.default_pool(),
            1,
            loaded,
            self.config.clone(),
            self.tx.clone(),
            1,
        )
        .unwrap()
    }
    pub async fn event(&mut self) -> Event {
        tokio::time::timeout(Duration::from_secs(3), self.rx.recv())
            .await
            .unwrap()
            .unwrap()
    }
    pub fn apply(server: &mut Server, sessions: &mut SessionMap, event: Event) {
        server.on_storage_event(sessions, event.owner.unwrap(), event.operation, event.kind);
        assert!(server.fatal_error().is_none(), "{:?}", server.fatal_error());
    }
    pub async fn settle(&mut self, server: &mut Server, sessions: &mut SessionMap) {
        for _ in 0..4096 {
            server.pump(sessions, 32);
            if server.pending_storage() > 0 {
                Self::apply(server, sessions, self.event().await);
            } else if !server.has_work() {
                return;
            }
        }
        panic!("real worker did not settle");
    }
    pub async fn ready(&mut self, server: &mut Server, sessions: &mut SessionMap) {
        self.settle(server, sessions).await;
        assert!(!server.try_finish_recovery(sessions));
        self.settle(server, sessions).await;
        assert!(server.try_finish_recovery(sessions));
        server.pause_data_work(false);
    }
    pub async fn stop(&mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

pub async fn create(
    worker: &mut Worker,
    server: &mut Server,
    sessions: &mut SessionMap,
    peer: &Peer,
) -> proto::InodeStat {
    send(
        server,
        sessions,
        42,
        peer,
        proto::MClientSession::new(proto::SessionOp::REQUEST_OPEN, 0),
    );
    worker.settle(server, sessions).await;
    let mut request = proto::MClientRequest::new(1, proto::MdsOp::CREATE);
    request.path = proto::FilePath::new(1, "file");
    request.head.flags = proto::request::request_flags::WANT_DENTRY;
    request.head.args = proto::request::OpenArgs {
        flags: proto::open_flags::CREAT | proto::open_flags::RDWR,
        mode: 0o644,
        pool: worker.config.default_pool().try_into().unwrap(),
        ..Default::default()
    }
    .to_args();
    send(server, sessions, 42, peer, request);
    worker.settle(server, sessions).await;
    let reply = peer
        .output
        .lock()
        .unwrap()
        .iter()
        .filter(|raw| raw.msg_type == proto::msg_type::CLIENT_REPLY)
        .map(|raw| proto::MClientReply::from_raw(raw.clone()).unwrap())
        .find(|r| r.tid == 1)
        .unwrap();
    assert_eq!(reply.result, 0);
    reply.trace.target.unwrap()
}
