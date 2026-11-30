# ceph-ondisk-compat

Task: "mandatory req is that rust mds must must must be fully bckw comp with existing ceph fs data. there is NO option to convert or whatever existing fs." Then: "i dont care about exisitng a or b dev clusters, you can delete all of them [...] when ALL the job is done, this mds will work seamlessly with ANY existing ceph fs cluster. this rust mds is 1:1 replacement for the exisitng mds. all existing data MUST work"

Status: **Not a replacement yet.** Everything up to fe3278c is merged into `main` (a7a5c23), also in `Markuze/rust-mds`. The daemon serves a C++ file system read-only, always; the private store is removed (not committed). `crates/cephfs/src/write.rs` builds journal events for create, mkdir, symlink and setattr that the C++ MDS and the Ceph tools accept. On branch `ceph-format-writes`, not committed: link, unlink, rmdir and rename, equal to C++ events offline, **not yet replayed by a C++ MDS**; and the removal of an unused function in `crates/engine/src/engine/durable.rs`. The daemon does not use it. Stage 2 of `current/subtree-shards.md` is stopped.

Requirement, as read from the task: a 1:1 replacement. The Rust MDS reads and writes the Ceph format. A C++ takeover afterwards is not required (decision below). Every existing tool works unchanged. No conversion, no private object and no private compat bit.

Deployment (Igor, 2026-11-29): "we dont supoprt mixed cluister where some ranks are rust and some c++. wjen new rust mds are dep;loyed (using fs fail), i just want the cluster to start back as usual." So: `ceph fs fail`, deploy Rust on every rank, start. D17 therefore does not conflict. Rust must start from the state `fs fail` leaves: unflushed journals on every rank, open client sessions, and possibly unfinished multi-rank operations. Rollback (Igor, 2026-11-29): "No, Rust only". Going back to C++ after Rust has run is not required. This does not allow a private format: conversion of an existing file system stays ruled out, so Rust keeps reading and writing the Ceph format in place. C++ and the Ceph tools stay useful as test oracles on dev clusters. C++ is the reference only. Scope (Igor, 2026-11-29): "all existing tools mus keep workinbg, we build ONLY NEW MDS, not the whole cephfs. again, we just want to replace the MDS. all other tools should work as before. all data must be compatible with no changes with new mds". So no on-disk state, command, report or message that another program uses may be dropped or changed. An earlier version of this paragraph allowed skipping some; that is withdrawn.

## Phase 1 boundary (Igor, 2026-11-29)

"our first target is running extensive concurrent rust-mds stress test, but what you wrote is correct as well. your output is the mandatory requirement, and what i am asking is the first phase boundary". The 1:1 replacement is the mandatory requirement for the whole work. Phase 1 ends with the stress test. Earlier words for it are in `current/subtree-shards.md` and `current/single-rank-scaling.md`: one rank, a big file system, highly parallel, significant improvement against the C++ MDS, no global MDS lock, operations that do not overlap run in parallel and scale with the cores.

Nothing in the data format changes (Igor, 2026-11-29): "forget any other formats. we dont change ANYTHING in data format. only new mds". Where C++ behavior decides what is stored, Rust does the same. There is one format (Igor, 2026-11-29): "there are NO second format. didnt we say that it MUST be same format as ceph". The stress test runs on the Ceph format. The `rmds.*` store in the tree is an error to remove, not an option: no new work, test or measurement uses it. Do not offer it as a choice. Order:

1. Live proof of link, unlink, rmdir, rename.
2. The other events a workload needs: sessions and completed requests, inode preallocation, open, cap updates (size, times), truncate, segments, subtree maps, the journal header.
3. Finish a write without a C++ MDS: directory commit, tables, backtraces, stray purge, trimming.
4. Connect the daemon, read-write, one rank. (The `rmds.*` store is already removed, see below.)
5. Parallel execution of operations on different directories, with one journal.
6. The stress test against the C++ MDS on the same cluster.

The phase 1 stress test starts on a new file system with empty pools, and everything it writes is in the Ceph format (Igor, 2026-11-29). Existing data is the mandatory requirement after it, not an input of this test. The C++ MDS and the Ceph tools then read what Rust wrote, as the check of the format. So phase 1 needs `up:creating` in the Ceph format: the new MDS writes the first objects (`MDSRank::boot_create`, `MDCache::create_empty_hierarchy`, `create_mydir_hierarchy`). Phase 1 does not need: snapshots, fragments that are already on disk, old encodings, journals or sessions that a C++ MDS left, more than one rank. Directories split as in C++ (`mds_bal_split_size`, 10,000 entries).

Facts for the design of 5. The writer sends statistics to the root in every event, so any two operations overlap at the root. C++ delays this (`mds_dirstat_min_interval`, dirty scatterlocks); parallel execution needs the same delay. A create takes an inode from the global table; C++ preallocates ranges for each session. Every event repeats the whole path (5.9 KB an event in one probe); C++ omits inodes it journaled since the last subtree map. Measured before, on the private store or C++ fs `b`, mixed conditions: C++ 3,996 operations/s, Rust 2,651 (64 workers). Not fixed by the boundary yet: the improvement that counts as a pass, the size of the file system, the number of clients, and if a crash during the run is part of it (`current/serious-overlap-stress.md` excludes it).

## Terms and the journal plan (Igor, 2026-11-29)

Igor: "lets keel the terminology: ceph format === one journalk per rank, not journal per shard. we want to keep it and to be backw compat 100%, i accept slower startup and recovery for now, but the normal mds must be much faster. we must plan ahead a chance that one journal can limit the speed, we need to think how to solve it if it happens (e.g. support only first time startup with old ceph format, convert to new format when loading/runninng). from this moment we can have journal per shard (in this case we need to solve the problem of shard split ???)".

Decided: Ceph format, one journal per rank, 100% backward compatible. Startup and recovery may be slower. Normal operation must be much faster than C++. Terms: a **rank** owns one journal. A **shard** is a subtree that is locked and executed on its own, in memory only. Conversion is an idea for the case that one journal is the limit. It is not decided, and it conflicts with "no conversion" and "all tools keep working".

Facts (read in C++ 1fa8ac2e0c1, measured in dumps crash1, crash2, fail):
- Event size with framing: create 1,976 to 1,995 B, cap update 1,983 to 2,155 B, mkdir 2.3 KB, setattr 2.3 KB, link 2.6 to 3.0 KB, rename 2.9 to 5.1 KB, unlink 4.0 KB. Mean of all EUpdate 2.0 KB (crash1, fail) and 2.4 KB (crash2). Our writer: 5.9 KB in one probe.
- The C++ baseline of 3,996 operations/s is about 8 MB/s of journal.
- Ordered by the format: the position in the journal; `inotablev` and `sessionmapv` (replay checks them); versions within one directory. Not ordered: encoding.
- Several journal writes may be in flight (`Journaler::pending_safe`). The journal is written object by object (4 MB), so one PG at a time. Striping is not usable: `JournalScanner` computes the object from `object_size` alone.
- C++ replies before the journal write (`mds_early_reply`, default true), except for some operations. Rust sends safe replies only.

Plan, in this order:
1. One journal, made efficient: encode in the worker threads, a short ordered step (position, table versions), group commit, several writes in flight, C++ event size, delayed statistics. Decide on early replies with measurements.
2. If one journal is measured to be the limit: several ranks, one process for each rank, as in Ceph. Igor asked what one process for several ranks gains: almost nothing (the journals are the same, the OS shares the cores already, a two-rank operation still waits for journal writes), and it costs fault isolation and monitor identities. Rejected. Ranks are Ceph format: 256 ranks, journal `200+rank`, own inode table, session map and strays for each rank. Needed anyway for existing multi-rank file systems. Shard split across journals is the C++ subtree export (`EImportStart`, `EExport`, `EImportFinish`); rename and link across ranks is `EPeerUpdate` prepare, commit, rollback. One directory can be spread over ranks by its fragments.
3. Private journals with conversion: only if 2 fails and Igor changes the rule. Then a split, its crash recovery and the replay order between journals have to be invented, and the journal tools stop working.

Rules for the design now, so that 2 needs no rewrite: every directory knows its rank; a commit is (rank, position); no counter or order across ranks; an operation on two ranks is a separate path; splitting a shard in memory never writes anything. The stress test must report: journal MB/s, time in the ordered step, time waiting for the journal, CPU use.

## No tuning parameters, and directory fragments (Igor, 2026-11-29)

Igor: "one more rule: we dont want tons of user parameters for cache management, sharding, pinning, load balancer etc. we must create intelligent mds that know what is the best config. it shoiuld export shards if needed, split them, etc. btw, do we need dirfrag with this approach?"

Rule: no new user parameter for tuning. The MDS measures and decides: cache size and eviction, caps recall, journal batch and write count, shard split and merge, fragment split and merge, export between ranks. C++ has 204 `mds_*` options (26 `mds_bal_*`, 12 `mds_cache*`, 13 `mds_log*`).

What stays is not tuning: limits and orders that a user or a tool gives in existing Ceph ways. `mds_cache_memory_limit` (cephadm autotune reads it) is a limit. `max_mds` is owned by the monitor and limits the number of ranks. Pins (`ceph.dir.pin`, ephemeral pins) are stored in the inode and are orders. Other C++ options are accepted and ignored. Today's `rmds_journal_pipeline`, `rmds_metadata_txn`, `rmds_max_retry_*`, `rmds_osd_op_timeout` become internal. A self-tuning decision needs hysteresis, a rate limit and a log line that says why.

Directory fragments: needed, as the on-disk unit only. (1) Existing directories are fragmented. (2) One fragment is one RADOS object: C++ refuses new names at 100,000 entries in a fragment, the OSD warns at 200,000 keys. (3) Fragments commit to different objects in parallel. (4) A fragment is the smallest part of a directory that another rank can own. They are not the unit of locking: names in one directory are locked one by one in memory. So Rust splits by size as C++ does (10,000, merge below 50) and needs no split by load in one rank. A split is journaled (`EFragment` prepare, commit, rollback, finish). D5 (one frag per directory) is withdrawn.

## Proposal: no shard objects, one lock tree (2026-11-29, not decided)

Igor: "but does the double "sharding", once by shard then by dirfrag will makje it more complex". Yes, if both exist. Proposal: remove the shard as an object. The directory tree is the lock tree: a directory lock with intention modes (IS, IX, S, X) and a lock for each name. X on a directory locks its subtree (rename of a directory, export, fragment split). That is the subtree lock. Nothing is split or merged in memory, so no shard parameters exist. Threads take any request. The fragment is hidden in the directory: `fragtree(hash(name))` gives the object of a name. The unit that moves between ranks is the subtree of C++.

The ordered step also covers the fragment: each event stores the whole `fnode` (counts, times, version) after the change, and the dentry takes the next version of the fragment. So events of one fragment are ordered among each other, but only for that step, not for the whole operation.

Risk to solve: intention locks on `/` and other upper directories are touched by every operation. Path walks need to read without writing shared memory (versions or epochs), checked again before the commit.

## Decisions that conflict

| Decision | Conflict |
|---|---|
| D2 | Private on-disk format. Root conflict. |
| Decision 2 | Private compat bit. Removed from the code. |
| D1 | Only current clients. Existing clusters have older ones. |
| D3, D4 | Shards and multi-stream WAL. The Ceph format has one journal per rank. |
| D5 | One frag per directory. Existing directories are fragmented on disk. |
| D8 | Snapshots are P1. Existing data has them; a wrong write can lose snapshot data. |
| D7 | Safe replies only. Allowed, but slower than C++ for clients. |
| D12 | Inline data OUT; fscrypt, charmap, quarantine P2. All are in existing inodes. |
| D16, section 6 | Cross-rank 2PC and `up:resolve` OUT. A multi-rank file system can have uncommitted peer updates in its journals. |
| D10, D13 | Scrub and parts of the admin surface P1. |
| msgr1 only | A cluster may require msgr2 or secure mode. |

Catalog items outside P0 (432 of 935), each to be reclassified. Some are C++ internals and can stay out.

| Area | OUT | P1 | P2 |
|---|---|---|---|
| ADM | 8 | 20 | 19 |
| BG | 14 | 16 | 3 |
| CACHE | 53 | 3 | 2 |
| CAPS | 31 | 23 | 4 |
| CLU | 17 | 5 | 3 |
| MULTI | 21 | 1 | 2 |
| NS | 10 | 6 | 5 |
| PROTO | 4 | 3 | 5 |
| QOS | 14 | 17 | 37 |
| SNAP | 4 | 24 | 2 |
| STORE | 50 | 5 | 1 |

## Tool interface, measured 2026-11-29

| Interface | C++ MDS | Rust MDS |
|---|---|---|
| `ceph tell mds.*` (`MCommand`) | 98 command names | 0: every command tried times out, with no error reply |
| Admin socket (`ceph daemon`) | yes | no socket |
| Reports to the mgr (`MMgrOpen`, `MMgrReport`) | yes | no code |
| Offline tools (`cephfs-journal-tool`, `cephfs-data-scan`, `cephfs-table-tool`, `cephfs-meta-injection`) | work on the Ceph format | nothing to work on until step 4 writes it |
| File backtraces (`parent`) and `layout` xattrs on data objects | written | not written on fs `a` |

The 98 names come from `get_command_descriptions` of 22.0.0-1051 and differ between releases. Users of these interfaces: cephadm, Rook, the dashboard, the mgr volumes and stats modules, cephfs-top, cephfs-mirror, scrub, monitoring. D2, D10 and D13 and the catalog entries behind them conflict. The tiers of `design/minimum-feature-set.json` (226 OUT, 123 P1, 83 P2) need a new review against this scope: an item stays out only if nothing outside the MDS can observe it.

## Plan

1. Remove bit 63. **Done.**
2. Read the format. Directory objects (**done**, see evidence), dirfrags, journal (`Journaler`, `LogEvent`, `EMetaBlob`), InoTable, SessionMap, SnapServer, OpenFileTable, PurgeQueue, `sr_t`, backtraces.
3. Load an existing file system read-only and serve it. Compare with the C++ MDS on a copy.
4. Write the format: journal first, then directory commit, tables, backtraces. Proof: C++ MDS takes over, `cephfs-journal-tool`, `cephfs-data-scan`, scrub.
5. Deployment test: `fs fail` under load with clients mounted, Rust on every rank, clients continue, with crashes.
6. Tools: `ceph tell`, admin socket, mgr reports, scrub and damage, each compared with the C++ MDS. First: answer every unknown command with an error instead of no reply.
7. Redesign multi-core around one journal per rank. (The `rmds.*` store goes earlier, when the daemon writes the Ceph format: phase 1, item 4.)

## Evidence for directory objects (2026-11-29)

- fs `b`, written by the C++ MDS (22.0.0-1051): all 49,873 dentries decode and re-encode to identical bytes, with 38 `fnode_t` headers and both `.inode` objects.
- The decoded namespace equals the listing through a C++ MDS mount: 49,862 paths; ino, type, mode, uid, gid, size, nlink, mtime, symlink target and user xattrs. One line differed, a device node: the reference decoder reads the same `rdev` as this crate; the listing script packed major and minor differently.
- `ceph-object-corpus` 0.52 to 20.3: 242 of 242 samples of `inode_t`, `InodeStore` and `fnode_t` decode, and `ceph-dencoder` reads the re-encoding exactly as the original. These checks first failed for 16.x and later: `flags` is one byte, not four.
- Run: `CEPH_OBJECT_CORPUS=<dir> CEPH_DENCODER=<path> cargo test -p cephfs`. It skips, and passes, when they are unset.

## Evidence for the journal and the loader (2026-11-29)

- `kill -9` of the C++ MDS on fs `b` right after a workload and a sync. On disk: 4,973 journal events, 4,562 dentries from the journal. Updates: openc, cap update, rename (files and a directory with contents), link_local, mkdir, symlink, scatter_writebehind. One directory was split into 8 fragments (prepare, commit, finish in the journal).
- The loader's tree equals the tree that the restarted C++ MDS lists: 54,323 paths, 0 differences (ino, type, mode, uid, gid, size, nlink, mtime, symlink target, user xattrs).
- 4,967 of 4,967 `EMetaBlob` re-encode to identical bytes.
- Negative controls on the same dump: journal cut at the header's `write_pos`, 4,461 lines differ; last entry torn, one event lost and 2 lines differ; bad sentinel, journal shorter than `write_pos`, truncated dentry and missing directory object are all refused.
- Object corpus, 9 types: 945 samples. 851 read the same before and after our encoding, 94 (0.52 to 0.66) are refused by us and by `ceph-dencoder` alike, 0 differ.
- The first version read `stream_format` as four bytes. The live journal found it.
- The loader refuses: more than one rank, peer updates, exports and imports, journal reset or rewrite, uncommitted or rolled back fragmentation.

## Second crash test: deletes and snapshots (2026-11-29)

- Same method, deletes approved by Igor and limited to a directory the test creates. 673 events: unlink, rmdir, rename over a file and over a directory, hard links losing either name, truncation, two snapshots with deletes, rewrites, a moved directory and setattr below them, five files unlinked while open.
- Loader against the restarted C++ MDS: 54,571 lines (57 of them snapshot contents), 0 differences. The five open files are strays with the expected inode numbers. 667 of 667 `EMetaBlob` byte-identical.
- `sr_t` 70 and `SnapInfo` 60 corpus samples: all equal.

## First writes in the Ceph format (2026-11-29)

- With no MDS running and a backup of the pool, 28 `EUpdate` entries built by Rust were appended to the journal of fs `b`: mkdir, openc, symlink, setattr (mode, owner, mtime, xattr), nested directories, setgid, a non-ASCII name that ends in `_head`.
- `cephfs-journal-tool`: integrity OK, 0 errors, event names and paths shown. The C++ MDS replayed them: 25 new paths with the expected attributes, one changed line (the parent's mtime), nothing else. No inode number collides. After a flush: backtraces on the data objects name the full paths, `ceph.dir.*` statistics are right, a reload by Rust equals the C++ listing.
- Scrub (recursive, force, no repair): no error on these directories. Control: the same writer with a wrong `fragstat` gives a scrub error in the log and the cluster log. `damage ls` stayed empty for it, so `damage ls` alone proves nothing. The control directory was repaired by scrub.
- Offline: the writer's state equals the state a reload gives (tree, fragment headers, inode table).
- Refused: fragmented directories, inodes in a snapshot or a realm with snapshots, pending statistics, the legacy journal format, a torn journal, snapshot table events in the journal. Not written yet: unlink, rmdir, rename, link, client requests and sessions, cap updates, truncate, segments, subtree maps, the journal header, directory commit, tables, backtraces (the C++ MDS wrote them from the journal here), trimming. Quotas and inherited layouts are the caller's task.

## `ceph fs fail` with a client connected: sessions and inode table (2026-11-29)

- `crates/cephfs/src/tables.rs`: `session_info_t`, SessionMap, InoTable, `ESession`, `EPurged` and the table part of `EMetaBlob::replay`, with version gating. A version gap is an error; the C++ MDS forces the version in some of these cases.
- fs `b`, kernel client mounted, 4,970 unflushed events, then `ceph fs fail b`. Loader: 1 session with 427 completed requests and 5 preallocated ranges, all equal to what the C++ MDS held in memory before. Inode table version and free set equal to what the C++ MDS stored after it started back. 59,032 tree and snapshot lines, 0 differences.
- Corpus: 20 `session_info_t` samples equal. Six of seven mutants of the replay rules fail a test; the seventh is equivalent.
- Not exercised live: more than one session, session close in the journal, `EPurged`, `fs fail` during a workload. Not read: SnapServer, purge queue, open file table. The daemon does not use the tables: it still refuses client sessions.

## The daemon serving an existing file system read-only (2026-11-29)

- `crates/mds/src/cephfs_ro.rs`. Layers against writes: an allow-list of read operations, no data-pool handle in the server, a read-only engine, refusal of any journal record with a change, `FORCE_RO` to clients.
- fs `b` served by Rust to a kernel client, against the same mount through C++: 54,514 paths and 54,453 file contents (files up to 1 MiB), 0 differences. The C++ MDS took the rank back with an identical tree and contents.
- Metadata and data pool before and after: same fingerprint of data, xattrs, omap and headers of every object, and the same `write_ops`.
- Metadata changes: create, mkdir, rename, link, chmod, utime, setxattr, truncate, mksnap all EROFS. Data writes with read caps held: write, append, direct, fallocate, ftruncate EROFS at the write; mmap store SIGBUS. `open` for write succeeds when the kernel holds read caps, as it does not ask the MDS.
- Found by the live test: a cap update asking for `max_size` produced a `ClientRanges` record in read-only mode. The last layer stopped the daemon. Fixed in the engine; a test reproduces it.
- Refused: more than one rank, client sessions in the table or the journal, inline data, fscrypt, pending truncate, files open for writing, dangling links. Ignored: snapshots (`.snap` is empty or wrong), strays, quota realms. The whole metadata pool is read into memory.

## The daemon on an existing file system (2026-11-29, observed)

The current `ceph-rmds` (no bit 63) was started with `mds_join_fs = b` while the C++ MDS was stopped. The monitor gave it rank 0 in up:replay. It stopped after 1 s: `persistent startup failed closed: MissingState`. A dump of the metadata pool before and after has the same SHA-256 (88 objects, data and omap entries; omap headers and xattrs are not in the dump). The fs compat and the rank state did not change. The C++ MDS took the rank back and listed the same tree. **Answer: the daemon does not run with an existing file system. It refuses and leaves it usable.**

First crash test, not exercised: unlink, rmdir, rename over a file, strays and purge, snapshots in the journal, truncation, and replay of sessions, InoTable and SnapServer. Damaged input other than the controls above.

The six `ceph-dencoder` test failures recorded before were a missing library path in the shell: with `/var/tmp/rust-mds-local/env.sh` sourced they pass.

Not covered for directory objects: a dentry deleted under a snapshot, fragmented directories, inline data, fscrypt, charmap with content, remote links with an alternate name, old `I` and `L` markers, layouts in the old encoding outside the corpus, multi-rank. Xattrs in C++ `ceph.*` vxattrs (quota, layout) are decoded but were not compared through the mount. ctime, atime and btime were not compared through the mount; byte identity covers them.

## Link, unlink, rmdir and rename, offline (2026-11-29)

- `Writer::link`, `unlink`, `rmdir`, `rename`, after `Server::_link_local`, `_unlink_local`, `_rename_prepare` and `MDCache::predirty_journal_parents`. Create uses the same statistics code now: pending statistics, which C++ leaves in every stray directory of fs `b`, are accounted and no longer refused.
- Oracle: `examples/compare_events.rs` takes each C++ event in a dump, loads the state before it, does the same operation in Rust and compares the inode with its dentry, the removed and remote names, the directory header with its version, and `renamed_dirino`. The dumps of the three earlier crash and `fs fail` runs: 43 link, 45 unlink, 6 unlink of a hard link, 15 rmdir, 202 rename to another directory, 11 rename over a name, and the directory of 450 creates. 0 differences.
- Not in those dumps, so unit tests only: rename of and over hard links, realms without snapshots (quota), subvolumes, removed snapshots, rename of a directory to another directory. Upper directories are not compared, as C++ delays their statistics.
- `tests/test_write.rs`: 13 tests. Random operations against a model of names: every count recomputed and a reload equal after every event. 48 mutants of the writer: each one fails the comparison or a unit test.
- Changed: `old_inodes` no longer refuse an inode, they are kept. Only a live snapshot refuses. C++ keeps `old_inodes` on the root of fs `b` with no snapshot there.
- Refused: live snapshots on the path, hard links older than a live snapshot, fragmented directories, names with an alternate name, names in the stray directories. Caller's task: access, size limits, quotas, client requests and caps.
- Workspace: 900 passed, 1 failed (`test_g4_cluster`, known), before the last two unit tests. `cephfs` with the object corpus and strict Clippy pass. Format check passes.
- Prepared, **not run, needs approval**: `/var/tmp/ceph-format-tools-20261129/links`. `live1.sh <tag>`: the C++ MDS does the missing cases in a new directory, is killed with SIGKILL, and its journal is dumped for the comparison. `live2.sh <tag>`: Rust events are appended with no MDS running, after a pool export; then journal tool, C++ replay, listing, contents, purge of removed data, scrub.

## Format audit (Igor asked to be sure there is no new format, 2026-11-29)

Result: **the repository contains a private format**, and the new code `crates/cephfs` does not.

- Private: the whole of `crates/store` (12,548 lines, objects `rmds.*`, magic `RMDSWAL`, own schema) and its use in `crates/mds` (read-write mode is the default and has no other store). Also the shard records of `crates/engine`. The daemon on fs `a` is an older binary that still reports bit 63 to the monitor, and the map of fs `a` holds it. Current code does not have the bit. fs `b` has no private object.
- `crates/cephfs`: names only Ceph objects. Versions equal `ENCODE_START` of the C++ source for every type.
- Byte check: the C++ code decoded and encoded again 1,894 Rust events and 3,870 parts (fullbit, inode, fnode, remote, null, realm): all identical. Controls (a newer version, one invented byte) are never identical. A check of whole events alone proves little: C++ keeps the dentries of a directory as opaque bytes.
- Deviations found in our create and setattr, and fixed (some were merged with fe3278c): `inode_t` was written in version 19, Ceph 20.2 writes 20 with `optmetadata`; the rctime of a new inode was not zero; a new file had no `DIRTYPOOL`, so its data object would get no `layout`; setattr did not touch rctime and the parents, nor remove setuid and setgid for a new owner; extended attributes were in the setattr event, now `setxattr`. A new inode equals C++ in every field except `client_ranges`.
- Same format, but not the choice of C++ yet: every event repeats the whole path and the base inode; statistics go to the root at once; upper directories are marked dirty; the stray directory does not rotate by segment; no client request, session or preallocated inode in the event.
- setattr and setxattr follow the C++ source; no dump has such an event to compare.
- Workspace: 904 passed, 1 failed (`test_g4_cluster`, known; it expects the private store).

Design direction (Igor): "we only implement new rust mds, with high concurrency and subtree based locks". The subtree locks live in memory only.

Other facts: without bit 63, the monitor no longer promotes a new binary into fs `a`, whose map holds the bit. The daemon running on fs `a` is the old binary. Until step 3, a Rust standby promoted into an existing file system stops with `MissingState`; a C++ standby can still take over.

## Removal of the private store (approved by Igor, 2026-11-29)

"Yes, remove it". Committed on 2026-11-30. Copy of the work from before: `/var/tmp/rust-mds-before-store-removal-20261129`.

- Deleted: `crates/store` (26 files), `engine/src/shard.rs`, `mds/src/shard_table.rs`, `mds/src/persistence/{e1,fault}_tests.rs`, `test_shard_restore.rs`, `test_g4_cluster.rs`.
- Engine: no stored shard records, no `Legacy2` upgrade, no shard id, no `stream_coverage`. Records are values in memory.
- Daemon: `persistence.rs` is only the channel between server and worker, without encoding. `pool.rs` reads the metadata pool. `cephfs_ro` is the only worker. No checkpoint, flush, trim, WAL budget, shard stream, SIGUSR1 or upgrade option. The daemon is always read-only; options of the store are ignored.
- Consequences: no write path until the Ceph one is connected. Closing sessions were fenced by the store at load; the Ceph session load must do that. New builds refuse fs `a`; its data is untouched.
- Scripts: private checks removed from `g3_trial.py` and the G3 and G5 tests. `local-cluster-rmds.sh` defaults to `target-g4/debug/ceph-rmds`, an OLD binary that still writes the private format. Nine old binaries are in `target*`. Not deleted.
- Documents: the store designs carry a withdrawn notice; AGENTS, HANDOVER, README and the daemon README are corrected.
- Evidence: 762 passed, 0 failed, 2 ignored. `strings` of the release binary: 0 private names (old binaries: 21 to 33). No byte encoder and no file writer in `engine` and in the daemon except tests. Mutants of the touched rules: 13 of 15 killed. The other two survive: a Closing session blocks the end of recovery; a standby never starts storage. Both also survived the tests of the old code, so no check was lost there.
- Deleted tests had been the only check of some rules that stay. Re-added: group commit, sequence gap, parent/dentry agreement, allocator floor, purge of a retained target.
- Not a format, and left: `engine/src/concurrent.rs` models two journal streams in memory. Ceph has one journal per rank. `README.md` (the proposal) also says "sharded journaling". Igor decides.

Incident: the mutant builds filled `/` (17:00 to 17:12) and the dev cluster's `mon.a` died at 17:12:46. OSD, mgr, `mds.cpp` and the old `ceph-rmds` kept running. Build output moved to `target-scratch-20261129` (git-ignored, 11 GB). Copy of the monitor directory: `target-scratch-20261129/mon-copy`. Cause in the log: RocksDB "No space left on device", `ceph_abort_msg("failed to write to db")`. Restarted 17:58 on approval with the unchanged database: quorum, 32 PGs active+clean, FSMap still e793, both MDS up:active with the same gids, `/mnt/cppfs` lists 59,026 entries. Builds must go to `/mnt/igor`, never `/tmp`.

Next: adapt the live scripts to a new fs `c` and ask Igor before running them. Then the phase 1 order above.

Log:
- [2026-11-29] Audit. Requirement clarified as 1:1 for any cluster. Codec crate for directory objects. Bit 63 removed. `/compat` (19 entries plus 300 files, one snapshot) was added to fs `b` as test data. A step that deletes a file under a snapshot was blocked by a safety check and was not run.
- [2026-11-29] Journal codec, replay overlay and read-only loader. Crash test against the C++ MDS: 54,323 paths equal.
- [2026-11-29] Second crash test (deletes, strays, snapshots): 54,571 lines equal. Daemon run against the C++ fs `b`: refuses with `MissingState`, no change, C++ MDS takes it back.
- [2026-11-29] Read-only serving proven on fs `b`, with real write attempts. One test run was interrupted while fingerprinting; its pools were verified unchanged afterwards and the test was repeated in steps.
- [2026-11-29] Deployment model set by Igor (`fs fail`, all Rust). Sessions and inode table read and replayed; equal to C++ after a real `fs fail`.
- [2026-11-29] Rollback to C++ is not required (Igor). The Ceph format stays.
- [2026-11-29] Scope: replace the MDS only, every other tool works as before. Tool interface measured: 98 commands against 0.
- [2026-11-29] Lockout fix pushed to the feature branch on request (178d6ac). `origin/main` (5e3a03a) still had the bit; a7a5c23 does not. First Rust-written journal events accepted by C++, the journal tool and scrub.
- [2026-11-29] Link, unlink, rmdir and rename events. Equal to the C++ events of the earlier dumps. Live proof prepared, waits for approval.
- [2026-11-29] Phase 1 boundary set by Igor: an extensive concurrent stress test of the Rust MDS.
- [2026-11-29] Igor: no second format. Removal of the `rmds.*` store moved to the step that connects the daemon.
- [2026-11-29] Igor: the stress test starts on a new cluster and writes new data in the Ceph format. Phase 1 order follows that.
- [2026-11-29] Format audit. Five deviations in create and setattr found and fixed. Private store listed for removal, waits for approval.
- [2026-11-29] Private store removed from the tree, on approval. 762 tests pass. The disk filled during the checks and `mon.a` of the dev cluster died.
- [2026-11-29 17:58] `mon.a` restarted on approval. No loss found.
- [2026-11-29] Terms fixed by Igor: Ceph format is one journal per rank, 100% backward compatible, slower startup accepted. Journal plan written. Conversion not decided.
- [2026-11-29] Rule by Igor: no tuning parameters, the MDS decides itself. Directory fragments stay as the on-disk unit.
- [2026-11-30] Committed and pushed to `ceph-format-writes` on request, in four commits. Final tree: 762 passed, 0 failed, 2 ignored. Before the removal commits: 904 passed, 1 failed (`test_g4_cluster`, known). `scripts/ci-offline.sh` fails, as on a7a5c23: Clippy with `-D warnings`, and `unittest discover`, where one module forbids child processes for all the others. No new failing test.
