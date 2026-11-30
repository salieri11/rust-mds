# Rust MDS: builder workplan

> **2026-11-29: there is one format, the Ceph format.** The private `rmds.*` store, its checkpoints, its stored shard records and its options are removed (`current/ceph-ondisk-compat.md`). Only the MDS is new. Every part of this document that stores a private object, record, checkpoint, stream or shard map is withdrawn. The wire and in-memory behavior stays.

> Approved direction, 2026-10-22, base `f54d298`. This replaces the 2026-10-11 stage order. The user selected stable guarded WAL objects and immutable checkpoints. The first build cycle ends at G3. [persistence-contract.md](persistence-contract.md) fixes first-milestone interfaces; [store.md](store.md) fixes storage roles. No gate is passed by a design document alone.
>
> 2026-10-28 identity revision: a shard is not a subvolume. `SubvolumeId`, `ShardId`, `InodeId`, `OwnerEpoch` and `JournalStreamId` stay separate. G1–G3 keep the selected single-shard store. They do not wait for the concurrency proof. G4 applies the tenant boundary. G5 proves [transactions.md](transactions.md) before multi-stream and cross-shard layout changes. Inode-number leases allocate numbers. They do not own the inodes.

## Principles and evidence

- Preserve the wire-free, I/O-free engine and per-session send funnel.
- Start with one root shard, one stream, full images and ordered replay. Prefer a short execution pause over speculative visibility.
- Keep connection reads, execution, storage workers and sending separate. Bound queues and work per turn. Keep maps, beacons and completions runnable during admission pressure.
- Use plain RADOS operations through the beaconed messenger identity. No librados or object classes.
- Record gate evidence only in the canonical table in `progress_ledger.md`: commit/worktree, environment, command, result, skips and artifact path. Preserve historical evidence as historical.
- One designated QA runner owns live cluster/mount actions. Keep OSDs alive during memstore MDS-crash tests. Do not recreate the filesystem in restart/failover tests.

## Gates

### G0 — Baseline and contracts

Reconcile handover/guide/ledger. Publish the stable-WAL, engine, checkpoint, lifecycle, session and recovery contracts. Record the decision. Label historical ownership rules. Reproduce offline workspace/build/lint checks, smoke and live Objecter checks. Restore C++ reference bring-up and capture pinned peer versions and baseline workloads. Add offline CI and a serialized live lane with visible skips.

Gate: testable interface invariants, fresh baseline evidence, and a usable C++ comparison environment. Offline implementation may proceed while QA repairs the baseline. Report missing evidence; do not claim G0 complete prematurely.

Offline gate, passed 2026-11-16: workspace `cargo test --workspace` with Ceph 20.2 build `LD_LIBRARY_PATH`/`CEPH_LIB` — 770 passed, 0 failed, 2 ignored (manual corpus tools in `test_g0_captures`). Per-file Python wire/dencoder/history suites pass. C++ comparison uses `/mnt/igor/github/salieri11/ceph/build`. Live Objecter on fs `a` is not re-recorded here; see `current/g0-g4-closeout.md`.

Contract-review amendments: persist predecessor messenger identity for pre-acquisition fencing; platform owns bounded native pool listing; format Preparing/Ready and rank-session acquisition each use their own object's CAS. Engine production work uses one-record step/resume and durable terminal cleanup receipts. WAL inode images preserve stray path and stable subvolume identity before checkpoint. Independent re-review and fresh evidence remain required.

### G1 — Asynchronous commit and client safety

Fix F1 with two outstanding max_size extensions and partial commit tests. Audit READDIR, traversal/errors, ancestor state, replies, revocations, ranges and quota output. Add journal failure/admission and materialized checkpoint/job state. A full queue must not lose an applied transaction. Failure must never serve speculative reads.

Fix striped purge/truncate/probe mapping against C++ Striper semantics. Check negative overall and suboperation OSD results. Complete blocklist -> latest-map confirmation -> epoch barrier -> session cleanup. Route autoclose and external blocklists through this path. Add monitor `get_version("osdmap")` and explicit map-wait failure. Gate service on membership and beacon health.

Retain request validation context through deferred completion. Never send an invalid reply. Reject malformed metadata before mutation. Fix sessionless renewal and REQUEST_FLUSH_MDLOG. Expose minimal recovery phase, WAL positions, pending jobs, queue budgets and fencing reason.

Gate: delayed, failed, duplicate and partial completions release no invalid output or data job. Smoke and conformance regressions remain passing.

Offline gate, passed 2026-11-16: same workspace run covers engine journal/retry/recovery, daemon completion and malformed-request regressions, and send_fault offline proofs. Mounted smoke on fs `a` is exercised through the G2/G4 trials below, not a separate G1 native record.

### G2 — Durable root shard and restart

Implement guarded Preparing/Ready bootstrap, format identity validation, allocation reservation, stable WAL batches and direct completion events. Implement checked restore/replay, immutable checkpoint creation/publication, bounded trim and backlog pressure. Preserve all state in the persistence contract; a log-history-only checkpoint does not qualify. Add deterministic fault points at each durable boundary. Keep old checkpoint objects until retirement/collection has its own proof.

Platform supplies `Objecter::list_pool_page` (native PG listing, all namespaces, bounded pages and explicit map-change restart). Initial bootstrap supports only an empty pool; the shared-object allowlist is empty. Resume uses the exact persisted Preparing plan. Test partial shard/session acquisition and uncertain format/session CAS results. No control-object comparison authorizes a different object's write.

Gate: clean unmount/restart/remount on the same filesystem retains namespace, hard links, xattrs, allocator and file data. Fault tests cover success-before-callback, unknown append result, partial checkpoint writes, publication and trim. Lost replies recover committed mutations exactly once. Missing/wrong-format/corrupt/stale-owner state fails explicitly. Never substitute a new namespace.

G2 proves storage restart, not mounted-client failover.

Application gate, passed 2026-11-16: `scripts/recovery_trial.py g2` on filesystem `a` (fscid 1), kernel mount `/mnt/rmds`, `target-g4/debug/ceph-rmds`, `RMDS_RECOVERY_READY=yes`. Result `PASS`, `clean-restart-application`, sixteen future inode nonreuse checks, cold remount, five-second active. Artifacts `/var/tmp/g0-g4-closeout/g2-trial/`. October fs44 layered acceptance stays historical.

### G3 — Mounted-client single-rank failover

Drive replay/reconnect/rejoin/empty clientreplay/active from completions and legal monitor transitions. Verify prior-owner fencing and wait for last_failure_osd_epoch; zero alone proves nothing. Load durable sessions before reconnect. Accept reconnect v3/v5 chunks, caps, locks and realms while ordinary traffic waits. Answer committed retries once. Evict absent sessions through complete fencing, with no extra recovery hold.

Read predecessor addresses/nonces from durable control metadata before acquisition; confirm their blocklist entries and raise the barrier. Rejoin remains mandatory. v5 chunks can mix caps and realms; only final `more=false` completes that session's gather. Validate locks before chunk installation. Preserve restored histories on identical session-key installation and finish Closing cleanup durably. Use `current/sol-recovery-review.md` as the detailed protocol acceptance checklist.

Resume durable lifecycle work after reconnect; journal recovered size/mtime before output. Support cold standby and standby-replay as a cold follower. Complete uuid/timeout and RESET reclaim.

Native mounted gate, passed 2026-11-11: two active-MDS SIGKILL rounds preserved the kernel and ceph-fuse mounts and the externally recorded acknowledged history. Both clients passed O_EXCL, rename-over-target, hard links, positive symlinks, xattrs, truncate/grow, unlink-open, dirty write then fsync, and the exact namespace comparison. Locks stayed with the holder. Cold comparison matched. First success was about 4.5 seconds and the replacement reached active in about 5 seconds. Retries did not repeat mutations. Evidence is `/var/tmp/g3-native-r19`, result `APPLICATION_PASS`. `full_g3_qualified` stays false.

Follow-up, outside the G0–G4 close: same-tid reply loss, `FLUSH_ACK` loss, cold standby takeover, and protocol reconnect timing. See `current/g3-follow-up.md`. `full_g3_qualified` stays false. The application pass above is not reopened by those items.

### G4 — Subvolume tenancy and bounded resources

A subvolume is a tenant, not a shard. Setting `ceph.dir.subvolume` records `SubvolumeId` and a snap realm on the directory's current shard. It does not create a shard and does not copy the subtree. `EXDEV` stays at a subvolume boundary. Link and rename across shards inside one subvolume are atomic and do not change inode numbers. Use the protocol in [store.md](store.md) section 7.

Add multiple shard actors, independent budgets, indexed loading and cache accounting, boundary copies, and inode routing by home hint plus one forward. Resolve cross-boundary links before a split. Refuse clearing the subvolume flag while the subtree is non-empty. Enforce complete authenticated MDS caps, including handle lookup and strays. Complete quota pushes, bounded-lag statistics, layouts, pool validation and mgr/volumes and mgr/nfs lifecycle dependencies.

Gate: non-snapshot volumes, quota, and auth suites pass with exclusions. A stalled or damaged shard does not stop unrelated serving shards. Report rank recovery/reclaim coupling separately.

Gate, passed 2026-11-16. Offline: `rename_across` / `link_across`, bounded-lag `rstat`, quota push, auth caps, shard actors, `test_g4_volumes`. Live: `scripts/g4_scenario.py` on `/mnt/rmds-fuse` with `target-g4/debug/ceph-rmds` (subvolume adoption, EXDEV, ENOTEMPTY, client `EDQUOT`). Daemon opens `rmds.wal.0.0` only. Rank recovery/reclaim stays the G3 path. Evidence table in `current/g0-g4-closeout.md`. Do not start G5.

### G5 — Prove concurrency

This is the concurrency proof. Measure the single stream first. Introduce `MetadataTxn`: read set, write set, lock plan, mutations and dependency tokens ([transactions.md](transactions.md)). Hierarchical locks let two creates of different names in one directory overlap. Parent statistics are commutative deltas, applied once per transaction id. Capability revocation finishes before publish.

Then add per-stream commit tokens, deletion semantics and exact-stat read barriers. Replace scalar positions with per-stream receipts and checkpoint coverage vectors only after that proof. Add fixed streams, then durable routing transitions that preserve flush order. The metadata mutations themselves overlap. Overlapping journal waits around one critical section do not pass. Measure owning-task CPU limits before adding parallel preparation and state ownership.

Proof gate, passed 2026-11-16. `engine::concurrent` admits 1 to 16 creates of distinct names. Each create mutates under its own dentry lock, and the test fails if those mutations share one lock. The same name restarts. `rstat` (`rfiles`, `rbytes`, `rctime`) is applied once. One revocation generation blocks execute and publish for every conflicting create. Unlink deletes once. An exact `rfiles` read waits for unpublished commutative deltas. Streams 0 and 1 have separate tokens. Stalling stream 0 still publishes an independent flush. A reroute waits for the preserved token. Checkpoint recovery matches a full oracle. The run records ops/sec, p99, cores and scaling efficiency. The same bodies append through `StableStore::append` on two in-memory RADOS backends and replay to the same `rstat`. The daemon journal keeps stream 0 as the scalar tail on `rmds.wal.0.0` and records any other stream as a receipt. A checkpoint writes that coverage only when it is more than stream 0. `Engine::step` still submits one stream-0 record. See `current/g5-concurrency.md`.

Gate, passed 2026-11-16. One hot directory, 1 to 16 workers on distinct `create` names; mutations overlap on per-name locks. `rstat` replay is one-shot. One revocation generation blocks the directory. Streams 0 and 1 commit apart in `engine::concurrent` and in two in-memory `StableStore` backends. Namespace bodies round-trip the WAL codec. `DaemonJournal` records stream 1 without advancing stream 0; checkpoints store that coverage. Offline runner: `python3 scripts/tests/test_g5_scenario.py`. Live object `rmds.wal.0.0` unchanged. **Out of G5:** replace `Engine::step` with `MetadataTxn` on client requests (that cutover waits on an explicit assignment; it is not required to close this gate).

### G5-S — Single-rank serving concurrency

**Milestone (phases 1–3 offline landed; live gate open).** One rank, one root shard: journal pipelining (`rmds_journal_pipeline`), engine `journal_pipeline_depth`, distinct-name create overlap in one directory, cap revoke issued before journal while replies stay commit-tied. Detail: `current/single-rank-concurrency.md`. Offline: `test_g5_scenario.py` (9 tests), `test_g5_s_hot_dir`, `test_g5_live_concurrency.py` (skips without mount).

Gate: live N≥8 distinct creates (`test_g5_live_concurrency.py`); G2 after soak with pipelining; G4 unchanged on fs `a`. Safe replies only. `rmds.wal.0.0` unchanged unless QA assigns a second object.

### M0b — msgr2 parallel track

Start after G1 platform interfaces settle. Add client/server CRC then secure mode. Publish v2 then v1 with matching identity/nonce. Preserve one messenger identity.

Gate: kernel legacy/prefer-crc/secure, FUSE/libcephfs v2, reconnect/signatures and renewal/rotating-secret observation across actual renewal thresholds. Qualify deployed key types separately.

### G6 — Multiple ranks and migration

Implement placement/pins, registered-stream fencing, resumable handoff, FLUSHMSG, forced sessions, cap EXPORT/IMPORT, increasing forwarding, any-rank LOOKUPINO and max_mds grow/shrink.

Gate: crash at every handoff state. No dual authority, stale checkpoint publication, destructive old-owner I/O or forward after reply. Qualify multi-rank failure, cephadm/Rook shrink and upgrades. Stopping transfers jobs and drains obligations before STOPPED.

### G7 — Release qualification

Complete admin/tell/config/health/counters/MgrClient/packaging, bringing dependencies forward when earlier gates need them. Run selected fstests, fsstress/fsx, LTP, pynfs, Ceph QA, Rook/CSI and cephadm against pinned versions. Compare C++ on identical topology/durability; report safe-only create latency separately. Qualify OSD/host failure on disk-backed BlueStore, not memstore. Set numeric recovery, memory, queue and checkpoint limits from measured baselines. Resolve license and incompat-bit allocation before distribution.

## Coordinated run ownership and order

The parent orchestrates. Sol implementers own assigned files; separate Sol reviewers inspect contracts and changes. Do not infer ownership from the historical build brief. Current task assignments override the earlier review plan's proposed owner table. No commits, branch changes or live actions without explicit assignment.

1. Design owner publishes G0 contract. Engine starts F1 against existing APIs while this settles.
2. Engine implements visibility/failure/checkpoint/job types. Platform supplies latest-map support and checked compound results. Store implements schema and mocked guarded operations against the contract.
3. Daemon/store owners integrate real WAL, sessions and checkpoint/restart. QA supplies independent crash histories and baseline evidence.
4. Daemon integrates reconnect/jobs. Review G3 evidence before later gates.

Each owner maintains `current/<task>.md`, uses a distinct target directory, and reports exact commands/skips. Only the assigned owner edits each file. Cross-crate signature changes require agreement before consumers change. Do not require independent G4-G7 mechanisms to ship the conservative G1-G3 version.

## Verification matrix

Required deterministic cases: partial range commit; speculative READDIR/path output; capacity before mutation; failure after mutation; unknown append success; committed gap/corruption; bounded/versioned decode; checkpoint partial write/publish/trim; stale append/publish/trim/event; lifecycle crash/late result; failed blocklist/map wait; interrupted OPEN/CLOSE. Require real RADOS compound-guard evidence and unmodified-client acknowledged histories in addition to unit tests. A final namespace listing alone is not a durability oracle.

Integration commands: `cargo test --workspace`, `cargo build -p rmds`, formatting checks and `cargo clippy --workspace --all-targets`. Record existing failures separately. QA alone runs live gates. After P0, preserve the decision-log P1 order: early replies then async dirops, dentry leases, snapshots after scope decision, warm standby-replay, scrub, and metrics.
