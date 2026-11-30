//! The server with a worker that answers late, fails or restarts. The worker
//! is the in-memory test double: these tests prove order, not durability.

use super::*;
use crate::{
    session::{ClientLink, SessionMap},
    test_runtime::{Disk, Peer, Worker, create, send},
};
use denc::Message;
use engine::EngineConfig;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Clone, Default)]
struct Link(std::sync::Arc<std::sync::Mutex<Vec<denc::RawMessage>>>);
impl crate::session::ClientLink for Link {
    fn send_raw(&self, raw: denc::RawMessage) -> bool {
        self.0.lock().unwrap().push(raw);
        true
    }
    fn features(&self) -> u64 {
        denc::features::ALL
    }
    fn peer_addr(&self) -> denc::EntityAddr {
        denc::EntityAddr::new(
            denc::AddrType::LEGACY,
            "127.0.0.1:4000".parse().unwrap(),
            42,
        )
    }
    fn authenticated_identity(&self) -> Option<(String, Bytes)> {
        Some(("client.42".into(), Bytes::new()))
    }
}
async fn event(rx: &mut mpsc::Receiver<Event>) -> Event {
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap()
}
fn apply(
    server: &mut crate::server::Server,
    sessions: &mut crate::session::SessionMap,
    event: Event,
) {
    server.on_storage_event(sessions, event.owner.unwrap(), event.operation, event.kind);
    assert!(server.fatal_error().is_none(), "{:?}", server.fatal_error());
}
async fn settle(
    server: &mut crate::server::Server,
    sessions: &mut crate::session::SessionMap,
    rx: &mut mpsc::Receiver<Event>,
) {
    for _ in 0..4096 {
        server.pump(sessions, 32);
        if server.pending_storage() > 0 {
            apply(server, sessions, event(rx).await);
        } else if !server.has_work() {
            return;
        }
    }
    panic!("production scheduler did not settle");
}
async fn running(disk: Disk) -> (crate::server::Server, SessionMap, Worker) {
    let (loaded, mut worker) = Worker::load(disk, 1, EngineConfig::default()).await;
    let mut server = worker.server(loaded);
    let mut sessions = SessionMap::default();
    worker.ready(&mut server, &mut sessions).await;
    (server, sessions, worker)
}

#[tokio::test]
async fn real_worker_delays_open_reply_and_cleanup_close_until_durable_completions() {
    let backend = Disk::default();
    let (mut server, mut sessions, mut task) = running(backend.clone()).await;
    let link = Link::default();
    server.handle_session(
        &mut sessions,
        42,
        Box::new(link.clone()),
        proto::MClientSession::new(proto::SessionOp::REQUEST_OPEN, 0),
        vec![],
    );
    assert!(link.0.lock().unwrap().is_empty());
    assert!(sessions.get(42).is_none());
    let opened = event(&mut task.rx).await;
    let mut stale_owner = server.owner();
    stale_owner.gid += 10;
    server.on_storage_event(
        &mut sessions,
        stale_owner,
        opened.operation,
        EventKind::Failed(StoreError::Io),
    );
    assert!(server.fatal_error().is_none());
    assert!(link.0.lock().unwrap().is_empty());
    apply(&mut server, &mut sessions, opened);
    assert_eq!(
        proto::MClientSession::from_raw(link.0.lock().unwrap()[0].clone())
            .unwrap()
            .op,
        proto::SessionOp::OPEN
    );
    link.0.lock().unwrap().clear();
    let mut request = proto::MClientRequest::new(1, proto::MdsOp::MKDIR);
    request.path = proto::FilePath::new(1, "durable");
    request.head.flags = proto::request::request_flags::WANT_DENTRY;
    server.handle(&mut sessions, 42, proto::ClientMessage::Request(request));
    assert!(link.0.lock().unwrap().is_empty());
    let committed = event(&mut task.rx).await;
    assert!(matches!(committed.kind, EventKind::Committed(_)));
    assert!(link.0.lock().unwrap().is_empty());
    apply(&mut server, &mut sessions, committed);
    assert!(
        link.0
            .lock()
            .unwrap()
            .iter()
            .any(|raw| raw.msg_type == proto::msg_type::CLIENT_REPLY)
    );
    assert_eq!(backend.0.lock().unwrap().appends, 1);
    link.0.lock().unwrap().clear();
    let seq = sessions.get(42).unwrap().push_seq();
    server.handle_session(
        &mut sessions,
        42,
        Box::new(link.clone()),
        proto::MClientSession::new(proto::SessionOp::REQUEST_CLOSE, seq),
        vec![],
    );
    assert!(link.0.lock().unwrap().is_empty());
    let closing = event(&mut task.rx).await;
    assert!(matches!(closing.kind, EventKind::Closing(_)));
    apply(&mut server, &mut sessions, closing);
    assert!(link.0.lock().unwrap().is_empty());
    let cleanup = event(&mut task.rx).await;
    assert!(matches!(cleanup.kind, EventKind::Committed(_)));
    apply(&mut server, &mut sessions, cleanup);
    assert!(link.0.lock().unwrap().is_empty());
    let closed = event(&mut task.rx).await;
    assert!(matches!(closed.kind, EventKind::Closed { .. }));
    apply(&mut server, &mut sessions, closed);
    assert!(sessions.get(42).is_none());
    assert!(link.0.lock().unwrap().iter().any(|raw| raw.msg_type
        == proto::msg_type::CLIENT_SESSION
        && proto::MClientSession::from_raw(raw.clone()).unwrap().op == proto::SessionOp::CLOSE));
    task.stop().await;
    let (loaded, next) = Worker::load(backend, 2, EngineConfig::default()).await;
    assert!(
        loaded
            .sessions
            .iter()
            .all(|r| r.lifecycle == SessionLifecycle::Closed)
    );
    let restored = next.server(loaded).checkpoint_for_test().unwrap();
    assert!(restored.inodes.len() > 1);
}

#[tokio::test]
async fn failed_real_append_discards_reply_and_stops_engine_service() {
    let backend = Disk::default();
    let (mut server, mut sessions, mut task) = running(backend.clone()).await;
    let link = Link::default();
    server.handle_session(
        &mut sessions,
        42,
        Box::new(link.clone()),
        proto::MClientSession::new(proto::SessionOp::REQUEST_OPEN, 0),
        vec![],
    );
    settle(&mut server, &mut sessions, &mut task.rx).await;
    link.0.lock().unwrap().clear();
    backend.0.lock().unwrap().fail_append = true;
    let mut request = proto::MClientRequest::new(1, proto::MdsOp::MKDIR);
    request.path = proto::FilePath::new(1, "failed");
    server.handle(&mut sessions, 42, proto::ClientMessage::Request(request));
    let failed = event(&mut task.rx).await;
    assert!(matches!(failed.kind, EventKind::Failed(StoreError::Io)));
    server.on_storage_event(
        &mut sessions,
        failed.owner.unwrap(),
        failed.operation,
        failed.kind,
    );
    assert!(server.fatal_error().is_some());
    assert!(link.0.lock().unwrap().is_empty());
    server.pump(&mut sessions, 32);
    assert!(!server.has_work());
    assert!(link.0.lock().unwrap().is_empty());
    task.stop().await;
}

#[tokio::test]
async fn paused_normal_queue_does_not_spin_and_nonempty_restart_holds_gather() {
    let backend = Disk::default();
    let (mut server, mut sessions, mut task) = running(backend.clone()).await;
    let link = Link::default();
    server.handle_session(
        &mut sessions,
        42,
        Box::new(link),
        proto::MClientSession::new(proto::SessionOp::REQUEST_OPEN, 0),
        vec![],
    );
    settle(&mut server, &mut sessions, &mut task.rx).await;
    server.pause_data_work(true);
    let mut request = proto::MClientRequest::new(1, proto::MdsOp::MKDIR);
    request.path = proto::FilePath::new(1, "paused");
    server.handle(&mut sessions, 42, proto::ClientMessage::Request(request));
    assert!(!server.has_work());
    server.pause_data_work(false);
    assert!(server.has_work());
    settle(&mut server, &mut sessions, &mut task.rx).await;
    task.stop().await;
    let (loaded, next) = Worker::load(backend, 2, EngineConfig::default()).await;
    let mut restored = next.server(loaded);
    let mut sessions = SessionMap::default();
    restored.pump(&mut sessions, 32);
    assert_eq!(restored.gather_len(), 1);
    assert!(!restored.try_finish_recovery(&mut sessions));
    assert!(!restored.recovered());
}

#[tokio::test]
async fn commit_completion_wakes_queued_work_without_new_client_input() {
    let backend = Disk::default();
    let (mut server, mut sessions, mut task) = running(backend).await;
    let link = Link::default();
    server.handle_session(
        &mut sessions,
        42,
        Box::new(link.clone()),
        proto::MClientSession::new(proto::SessionOp::REQUEST_OPEN, 0),
        vec![],
    );
    settle(&mut server, &mut sessions, &mut task.rx).await;
    link.0.lock().unwrap().clear();
    for tid in 1..=2 {
        let mut request = proto::MClientRequest::new(tid, proto::MdsOp::MKDIR);
        request.path = proto::FilePath::new(1, format!("directory{tid}"));
        request.head.flags = proto::request::request_flags::WANT_DENTRY;
        server.handle(&mut sessions, 42, proto::ClientMessage::Request(request));
    }
    assert!(link.0.lock().unwrap().is_empty());
    apply(&mut server, &mut sessions, event(&mut task.rx).await);
    assert!(
        server.pending_storage() > 0,
        "completion must schedule the next admitted record"
    );
    settle(&mut server, &mut sessions, &mut task.rx).await;
    assert_eq!(
        link.0
            .lock()
            .unwrap()
            .iter()
            .filter(|raw| raw.msg_type == proto::msg_type::CLIENT_REPLY)
            .count(),
        2
    );
    task.stop().await;
}

#[tokio::test]
async fn g3_real_worker_persists_attachment_union_before_production_reconnect_dispatch() {
    #[derive(Clone)]
    struct Reattached(Link);
    impl crate::session::ClientLink for Reattached {
        fn connection_id(&self) -> u64 {
            9001
        }
        fn send_raw(&self, raw: denc::RawMessage) -> bool {
            self.0.send_raw(raw)
        }
        fn features(&self) -> u64 {
            self.0.features()
        }
        fn peer_addr(&self) -> denc::EntityAddr {
            denc::EntityAddr {
                nonce: 43,
                ..self.0.peer_addr()
            }
        }
        fn authenticated_identity(&self) -> Option<(String, Bytes)> {
            Some((
                "client.42".into(),
                Bytes::from_static(b"fresh verified context"),
            ))
        }
    }
    use crate::session::ClientLink;
    let backend = Disk::default();
    let (mut old, mut old_sessions, mut old_task) = running(backend.clone()).await;
    let old_link = Link::default();
    old.handle_session(
        &mut old_sessions,
        42,
        Box::new(old_link.clone()),
        proto::MClientSession::new(proto::SessionOp::REQUEST_OPEN, 0),
        vec![],
    );
    settle(&mut old, &mut old_sessions, &mut old_task.rx).await;
    let mut request = proto::MClientRequest::new(1, proto::MdsOp::MKDIR);
    request.path = proto::FilePath::new(1, "kept");
    old.handle(
        &mut old_sessions,
        42,
        proto::ClientMessage::Request(request),
    );
    settle(&mut old, &mut old_sessions, &mut old_task.rx).await;
    {
        let replies = old_link.0.lock().unwrap();
        assert!(
            replies
                .iter()
                .filter(|raw| raw.msg_type == proto::msg_type::CLIENT_REPLY)
                .any(|raw| {
                    let reply = proto::MClientReply::from_raw(raw.clone()).unwrap();
                    reply.tid == 1 && reply.result == 0
                }),
            "setup must execute the production E2 release marker and commit mkdir"
        );
    }
    assert!(
        old.checkpoint_for_test()
            .unwrap()
            .sessions
            .iter()
            .any(|session| session
                .completed_requests
                .iter()
                .any(|request| request.tid == 1 && request.result == 0))
    );
    old_task.stop().await;
    let (loaded, mut task) = Worker::load(backend.clone(), 2, EngineConfig::default()).await;
    let key = loaded.sessions[0].key;
    let mut server = task.server(loaded);
    let mut sessions = SessionMap::default();
    settle(&mut server, &mut sessions, &mut task.rx).await;
    server.confirm_reconnect(std::time::Instant::now(), Duration::from_secs(45));
    let link = Reattached(Link::default());
    let msg = proto::MClientReconnect::default();
    crate::daemon::dispatch_client_raw(
        &mut server,
        &mut sessions,
        42,
        Box::new(link.clone()),
        vec![],
        msg.to_raw(denc::features::ALL),
    );
    assert!(sessions.get(42).is_none());
    assert!(link.0.0.lock().unwrap().is_empty());
    let opened = event(&mut task.rx).await;
    assert!(matches!(&opened.kind, EventKind::Opened(row) if row.key == key));
    let row = backend.0.lock().unwrap().sessions[&key].clone();
    assert_eq!(row.identity.peer_addresses.0.len(), 2);
    assert_eq!(
        row.identity.authorization_context,
        Bytes::from_static(b"fresh verified context")
    );
    assert_eq!(
        server.gather_len(),
        1,
        "durable write alone is not an applied completion"
    );
    apply(&mut server, &mut sessions, opened);
    assert_eq!(server.gather_len(), 0);
    assert_eq!(sessions.get(42).unwrap().addr, link.peer_addr());
    assert!(
        link.0.0.lock().unwrap().is_empty(),
        "collection must not publish OPEN or grants"
    );
    assert!(!server.try_finish_recovery(&mut sessions));
    task.stop().await;
}

#[test]
fn native_fsmap_identity_matches_real_capture() {
    let bytes = Bytes::from_static(include_bytes!("../../../../testdata/maps/fsmap.bin"));
    // fsmap.bin is the encoded FSMap without the MFSMap epoch prefix.
    let mut front = denc::BytesMut::new();
    front.extend_from_slice(&0u32.to_le_bytes());
    front.extend_from_slice(&bytes);
    let filesystems = decode_filesystems(front.freeze()).unwrap();
    assert!(
        filesystems
            .iter()
            .any(|(id, map)| *id == 3 && map.fs_name == "a" && map.metadata_pool == 6)
    );
}

#[tokio::test]
async fn g2_fault_closing_restart_cuts() {
    for cut in 0..3 {
        let backend = Disk::default();
        let config = EngineConfig {
            writeable_range_max_inc_objs: 2,
            ..Default::default()
        };
        let (loaded, mut worker) = Worker::load(backend.clone(), 1, config.clone()).await;
        let mut server = worker.server(loaded);
        let mut sessions = SessionMap::default();
        worker.ready(&mut server, &mut sessions).await;
        let peer = Peer::new(42);
        let file = create(&mut worker, &mut server, &mut sessions, &peer).await;
        let before = server.checkpoint_for_test().unwrap();
        let key = before.sessions[0].key;
        let bound = before
            .inodes
            .iter()
            .find(|i| i.core.ino == file.ino)
            .unwrap()
            .core
            .client_ranges[&42];
        assert!(!before.sessions[0].completed_requests.is_empty());
        assert!(bound > 0);
        let (evict, mut evictions) = mpsc::channel(4);
        server.set_evict_channel(evict);
        server.request_eviction(&mut sessions, 42);
        let target = evictions.try_recv().unwrap();
        let fence = crate::test_backend::Fence::default();
        let epoch = crate::fencing::fence(&fence, &peer.peer_addr(), 0)
            .await
            .unwrap();
        assert!(server.finish_eviction(&mut sessions, target, epoch));
        peer.clear();
        let mut event = worker.event().await;
        assert!(matches!(event.kind, EventKind::Closing(k) if k == key));
        for stage in 0..cut {
            Worker::apply(&mut server, &mut sessions, event);
            event = worker.event().await;
            assert!(
                matches!(event.kind, EventKind::Committed(_)),
                "cut={cut}, stage={stage}"
            );
        }
        worker.stop().await;
        drop(server);
        let (loaded, mut restarted) = Worker::load(backend.clone(), 2, config.clone()).await;
        assert_eq!(loaded.sessions[0].key, key);
        assert_eq!(loaded.sessions[0].lifecycle, SessionLifecycle::Closing);
        let appends = backend.0.lock().unwrap().appends;
        let mut server = restarted.server(loaded);
        let recovered = server.checkpoint_for_test().unwrap();
        if cut == 0 {
            assert_eq!(
                recovered.sessions[0].completed_requests,
                before.sessions[0].completed_requests
            );
        }
        if cut >= 1 {
            assert_eq!(recovered.jobs.len(), 1);
            assert!(
                matches!(&recovered.jobs[0].kind, engine::LifecycleKind::RecoverSize { max_size, .. } if *max_size == bound)
            );
        }
        let old_job = recovered.jobs.first().cloned();
        let mut sessions = SessionMap::default();
        assert_eq!(server.gather_len(), 0);
        restarted.settle(&mut server, &mut sessions).await;
        let image = server.checkpoint_for_test().unwrap();
        assert_eq!(image.cleanup_receipts.len(), 1);
        assert_eq!(image.cleanup_receipts[0].0, key);
        assert!(image.sessions.is_empty());
        if let Some(job) = old_job {
            assert_eq!(image.jobs, vec![job]);
        }
        assert_eq!(image.jobs.len(), 1);
        assert!(
            matches!(&image.jobs[0].kind, engine::LifecycleKind::RecoverSize { max_size, .. } if *max_size == bound)
        );
        assert!(peer.output.lock().unwrap().is_empty());
        assert_eq!(sessions.len(), 0);
        if cut == 2 {
            assert_eq!(
                backend.0.lock().unwrap().appends,
                appends,
                "terminal receipt must not be resubmitted"
            );
        }
        let receipt = image.cleanup_receipts[0];
        restarted.stop().await;
        let (loaded, third) = Worker::load(backend.clone(), 3, config).await;
        assert_eq!(loaded.sessions[0].lifecycle, SessionLifecycle::Closed);
        assert_eq!(loaded.sessions[0].cleanup_seq, Some(receipt.1));
        let server = third.server(loaded);
        assert_eq!(
            server.checkpoint_for_test().unwrap().cleanup_receipts,
            vec![receipt]
        );
        assert_eq!(server.gather_len(), 0);
    }
}

#[tokio::test]
async fn g2_fault_recovery_join_rejects_mismatches() {
    for closed in [false, true] {
        let backend = Disk::default();
        let (loaded, mut worker) = Worker::load(backend.clone(), 1, EngineConfig::default()).await;
        let mut server = worker.server(loaded);
        let mut sessions = SessionMap::default();
        worker.ready(&mut server, &mut sessions).await;
        let peer = Peer::new(42);
        create(&mut worker, &mut server, &mut sessions, &peer).await;
        if closed {
            let seq = sessions.get(42).unwrap().push_seq();
            send(
                &mut server,
                &mut sessions,
                42,
                &peer,
                proto::MClientSession::new(proto::SessionOp::REQUEST_CLOSE, seq),
            );
            worker.settle(&mut server, &mut sessions).await;
        }
        worker.stop().await;
        for variant in 0..3 {
            let (mut loaded, next) =
                Worker::load(backend.clone(), variant + 2, EngineConfig::default()).await;
            if closed {
                match variant {
                    0 => {
                        loaded.sessions[0].lifecycle = SessionLifecycle::Open;
                        loaded.sessions[0].cleanup_seq = None;
                    }
                    1 => loaded.sessions[0].cleanup_seq = Some(loaded.tail + 1),
                    _ => loaded.sessions[0].key.incarnation += 100,
                }
            } else {
                match variant {
                    0 => loaded.sessions.clear(),
                    1 => {
                        loaded.sessions[0].lifecycle = SessionLifecycle::Closed;
                        loaded.sessions[0].cleanup_seq = Some(loaded.tail);
                    }
                    _ => {
                        let mut duplicate = loaded.sessions[0].clone();
                        duplicate.key.incarnation += 100;
                        loaded.sessions.push(duplicate);
                    }
                }
            }
            let result = crate::server::Server::from_loaded(
                "a".into(),
                2,
                1,
                loaded,
                next.config.clone(),
                next.tx.clone(),
                1,
            );
            assert!(result.is_err(), "closed={closed}, variant={variant}");
            assert!(
                peer.output
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|raw| raw.msg_type != proto::msg_type::CLIENT_RECLAIM_REPLY)
            );
        }
    }
}

#[tokio::test]
async fn g3_d6_checked_restore_rejects_duplicate_live_uuid() {
    let backend = Disk::default();
    let (loaded, mut worker) = Worker::load(backend.clone(), 1, EngineConfig::default()).await;
    let mut server = worker.server(loaded);
    let mut sessions = SessionMap::default();
    worker.ready(&mut server, &mut sessions).await;
    let peer = Peer::new(42);
    create(&mut worker, &mut server, &mut sessions, &peer).await;
    worker.stop().await;
    let (mut loaded, next) = Worker::load(backend, 2, EngineConfig::default()).await;
    loaded.sessions[0].identity.metadata.insert(
        Bytes::from_static(b"uuid"),
        Bytes::from_static(b"duplicate"),
    );
    let mut other = loaded.sessions[0].clone();
    other.key.client = 43;
    other.key.incarnation += 1;
    other.identity.client = 43;
    loaded.sessions.push(other);
    assert!(
        crate::server::Server::from_loaded(
            "a".into(),
            2,
            1,
            loaded,
            next.config.clone(),
            next.tx.clone(),
            1
        )
        .is_err(),
        "checked restore must reject ambiguous live UUID ownership"
    );
}
