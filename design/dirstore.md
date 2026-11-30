# Rust MDS: directory-object store

> **2026-11-29: there is one format, the Ceph format.** The private `rmds.*` store, its checkpoints, its stored shard records and its options are removed (`current/ceph-ondisk-compat.md`). Only the MDS is new. **This document is withdrawn.** It describes the removed store. Do not implement it.

> Proposed 2026-11-25 (Igor). Implemented offline 2026-11-27; filesystem `a` converted live 2026-11-28. Multi-shard naming and subtree roots: `current/subtree-shards.md` (stage 1). Section 9 records where the code differs from sections 2–7. Replaces the full-image checkpoint of [store.md](store.md) sections 4 and 6 for the multi-core single rank. Keeps the WAL of section 3, the control object, fencing, the allocator and session ordering. Not accepted yet. Decision log row: [minimum-feature-set.md](minimum-feature-set.md) section 8.1, 2026-11-25 "C++ persistence semantics".

## 1. Goal

Persistence cost follows the change rate, not the namespace size. The semantics follow the C++ MDS (`MDLog` segment expiry, `CDir::commit`, `CDir::fetch`, `SessionMap`, `InoTable`, `PurgeQueue`, `OpenFileTable`). The on-disk format stays a Rust format (D18 excludes C++ formats).

Decisions (Igor, 2026-11-25):

| Topic | Decision |
|---|---|
| Replies | Safe replies only. Early unsafe replies come after the store and shard work. |
| Cache | On-demand directory load and a cache limit from the start. |
| Order | This store first, on one shard. Multi-shard concurrency builds on it. |
| Filesystem `a` | One-time conversion of the published checkpoint and WAL tail at startup. No `newfs`. |

## 2. Objects

All objects keep the `rmds.` prefix in the metadata pool's default namespace.

| Object | Content |
|---|---|
| `rmds.wal.<shard>.0` | Unchanged: WAL omap `r/<seq>`, owner, tail, trim point. The checkpoint descriptor is replaced by the expiry point `E` (section 4). |
| `rmds.dir.<ino hex>` | One directory. Omap key: dentry key (hash24, name). Value: `{ino, primary, inode image if primary, remote links of that inode}`. Xattr `seq`: highest WAL sequence applied to this object. Xattr `inode`: unused (the directory's own inode is in its parent's dentry, like C++). |
| `rmds.dir.<ino hex>.<part>` | Later split of a large directory by hash24 range. Clients still see one frag (D5). First version: one object per directory. |
| `rmds.root.<shard>` | Root inode image and `seq`. |
| `rmds.stray.<shard>` | Stray directory: unlinked inodes still held by caps or waiting for purge. Same layout as a directory object. |
| `rmds.anchor.<shard>` | Omap ino → primary `(dir, name)` for inodes with remote links only. Lets a remote dentry load its target. |
| `rmds.sessions.<shard>` | Omap session key → completed requests, flushes, oldest tids (retry history). Xattr `seq`. |
| `rmds.jobs.<shard>` | Omap job id → lifecycle intent (purge, truncate, size recovery). Xattr `seq`. |
| `rmds.openfiles.<shard>` | Omap ino → primary `(dir, name)` for inodes with caps at expiry time. Reconnect and size recovery load from it. |
| `rmds.inoalloc` | Unchanged global range CAS. The shard's allocator state goes in `rmds.wal.<shard>.0` xattrs with `seq`. |

`rmds.checkpoint.*` objects are not written after conversion. Conversion removes them after the first expiry that covers the converted tail.

## 3. Write path

1. The engine executes a request and emits one self-contained `JournalRecord`, as today. New: each inode image carries its primary location `(dir, name)`, or root, or stray. It is a versioned optional trailer (schema 3 tail rule).
2. The WAL commits the record. The safe reply follows. Unchanged.
3. The writeback worker takes committed records in sequence order. It does not read engine memory. It folds each record into per-object dirty sets: dentry puts and removes, inode images (into the primary dentry value), session, job and allocator changes. Later changes to the same key replace earlier ones.
4. The worker flushes dirty objects in the background. One compound RADOS operation per object: owner guard (section 6.2), omap set/remove, and `seq = S_O`. Flushes of different objects run in parallel. They never pause admission.

The engine never takes a full image. Memory for dirty sets is bounded; at the bound the worker applies back-pressure to admission, as WAL pressure does today.

## 4. Expiry and trim

The expiry point `E` is the highest sequence such that every record `<= E` is in a flushed object. The worker advances `E` in the control object under the owner guard, then trims WAL keys `<= E` in bounded pages. C++ equivalent: `LogSegment` expiry after its dirty dirfrags commit.

A crash between flush and `E` advance leaves redundant WAL history. Replay skips it (section 5). A crash between `E` advance and trim leaves keys below `E`; the next trim removes them.

## 5. Replay rule

Each object records `seq`, the last WAL sequence folded into it. Startup reads `E` and the WAL tail. For each record `r > E` and each object `O` it touches: apply only if `r.seq > O.seq`. This is idempotent. One object flush is atomic, so `O` never holds a partial record.

With on-demand load, replay fetches the objects each record touches before it applies the record (C++ replays into cache and fetches dirfrags the same way). Records name every touched directory, so the prefetch set is exact.

## 6. Engine changes

### 6.1 On-demand cache

- Invariant: the cache is a connected tree from the root. A loaded inode's ancestors are loaded. rstat propagation and path checks rely on it.
- A request that reaches a directory whose entries are not loaded returns `Effect::FetchDir(ino)` and parks. The daemon reads the object and feeds `EngineInput::DirLoaded { ino, seq, entries }`. Parked requests retry. C++: `CDir::fetch` with waiters.
- Lookups of a remote dentry whose target is not loaded use `rmds.anchor`. Reconnect uses the client path and `rmds.openfiles`.
- Eviction: when the cache is above `rmds_cache_inodes`, evict clean leaf directories with no caps, holds, pending records, locks or dirty writeback. LRU order. C++: `MDCache::trim`. Never evict the root, strays, or ancestors of loaded inodes.
- `committed_inodes` stays for loaded inodes only.

### 6.2 Fencing of writeback

The WAL append compares the owner token in one operation. Directory objects have no such guard yet. First version: every flush operation also does `cmpxattr owner` on the directory object itself; acquisition stamps the new owner lazily on first flush of each object. A fenced old owner is also blocklisted by the monitor before the new owner starts (existing rule), so a late write from it fails at the OSD. Review item before acceptance.

### 6.3 Concurrency hook

Each shard owns its directory objects, WAL, writeback worker and expiry point. Workers of different shards share nothing. Cross-shard operations follow store.md section 7.

## 7. Conversion of filesystem `a`

At startup, if the control object has a checkpoint descriptor and no expiry point: load the published checkpoint and the WAL tail, as today. Write every directory, root, stray, session, job and allocator object with `seq = tail`. Then publish `E = tail` and remove the descriptor in one guarded control update. Then trim. Then delete `rmds.checkpoint.*`. Every step is restartable; a crash before the control update leaves the old format authoritative.

## 8. Stages and tests (tests first)

| Stage | Work | Offline proof |
|---|---|---|
| S1 | Object codecs: directory value, session, job, allocator; `seq` xattr. | Round trip; unknown-tail rule; byte bounds. |
| S2 | Record trailer: primary location per inode image. | Old records decode; new records round trip; engine fills it for every kind. |
| S3 | Writeback fold and flush; expiry point; trim. | Fold of a random record stream equals a direct image of engine state; crash at each step replays to the same state. |
| S4 | Startup from directory objects (load everything first), replay rule. | Engine from objects + tail equals engine from checkpoint + tail; idempotent double replay. |
| S5 | Conversion of the checkpoint format. | Converted store equals the source state; crash at each step. |
| S6 | On-demand fetch and eviction in the engine. | Every op kind on an unloaded directory parks, fetches and completes; eviction never drops pinned inodes; randomized stress with a small cache equals a full-cache run. |
| S7 | Live: restart of fs `a` (conversion), mdtest at 64 processes, big namespace populate. | Restart compares, no checkpoint objects, WAL bounded. |

Multi-shard work (subtree-shards.md stages 1–4) starts after S4.

## 9. Implementation notes (2026-11-27)

- Directory omap keys are names in byte order, as C++ dirfrag keys are. Readdir hash order is rebuilt at load.
- Retry state is `rmds.retry.<s>`: `rmds.sessions.<rank>` is the durable session table. Scalars are in `rmds.meta.<s>` (`alloc`, `next_job_id`, `last_cap_id`); cleanup receipts in `rmds.cleanup.<s>`. Remote links are derived from remote dentries at load.
- The expiry point is the published checkpoint descriptor, version 2, under the existing control-object guard. `rmds.meta.<s>` has no authority of its own.
- Section 5 replay rule: startup folds the whole WAL tail after `E` into the objects again instead of comparing per-object `seq`. Each key the tail touched ends with the last record's value; the retry state is a join and does not depend on order. The engine restores at the tail without record replay.
- Section 6.1 (on-demand load and eviction) is not built. Startup loads every directory reachable from the root.
