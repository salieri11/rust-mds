//! `inode_t` (`include/cephfs/types.h`) and `InodeStoreBase` (`mds/CInode.cc`).

use denc::{Buf, Bytes, BytesMut, Decode, DecodeError, Encode, Result, UTime, encode_versioned};

use crate::wire::{blob, framed, list, put_blob, put_list};

/// `file_layout_t` (`common/fs_types.cc`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    pub stripe_unit: u32,
    pub stripe_count: u32,
    pub object_size: u32,
    pub pool_id: i64,
    pub pool_ns: Vec<u8>,
}

impl Layout {
    /// `file_layout_t()`.
    pub fn none() -> Self {
        Layout {
            stripe_unit: 0,
            stripe_count: 0,
            object_size: 0,
            pool_id: -1,
            pool_ns: Vec::new(),
        }
    }
    /// `file_layout_t::is_valid`.
    pub fn is_valid(&self) -> bool {
        const MIN: u32 = 65536;
        self.stripe_unit != 0
            && self.stripe_unit.is_multiple_of(MIN)
            && self.object_size != 0
            && self.object_size.is_multiple_of(MIN)
            && self.object_size.is_multiple_of(self.stripe_unit)
            && self.stripe_count != 0
    }
}

impl Decode for Layout {
    fn decode(b: &mut Bytes) -> Result<Self> {
        if b.first() == Some(&0) {
            // `ceph_file_layout`, `file_layout_t::from_legacy`. Its first byte
            // is the low byte of a stripe unit, which is a multiple of 64 KiB.
            let stripe_unit = u32::decode(b)?;
            let stripe_count = u32::decode(b)?;
            let object_size = u32::decode(b)?;
            let _cas_hash = u32::decode(b)?;
            let _object_stripe_unit = u32::decode(b)?;
            let _unused = u32::decode(b)?;
            let pool = u32::decode(b)? as i32 as i64;
            let unset = pool == 0 && stripe_unit == 0 && stripe_count == 0 && object_size == 0;
            return Ok(Layout {
                stripe_unit,
                stripe_count,
                object_size,
                pool_id: if unset { -1 } else { pool },
                pool_ns: Vec::new(),
            });
        }
        framed(b, 2, 0, 0, "file_layout_t", |_, b| {
            Ok(Layout {
                stripe_unit: u32::decode(b)?,
                stripe_count: u32::decode(b)?,
                object_size: u32::decode(b)?,
                pool_id: i64::decode(b)?,
                pool_ns: blob(b)?,
            })
        })
    }
}

impl Layout {
    /// `ceph_file_layout`, `file_layout_t::to_legacy`.
    pub(crate) fn encode_legacy(&self, b: &mut BytesMut) {
        let pool = if self.pool_id >= 0 {
            self.pool_id as u32
        } else {
            0
        };
        for x in [
            self.stripe_unit,
            self.stripe_count,
            self.object_size,
            0,
            0,
            0,
            pool,
        ] {
            x.encode(b, 0);
        }
    }
}

impl Encode for Layout {
    fn encode(&self, buf: &mut BytesMut, f: u64) {
        encode_versioned(buf, 2, 2, |b| {
            self.stripe_unit.encode(b, f);
            self.stripe_count.encode(b, f);
            self.object_size.encode(b, f);
            self.pool_id.encode(b, f);
            put_blob(b, &self.pool_ns);
        });
    }
}

/// `frag_info_t` (`mds/mdstypes.cc`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FragInfo {
    pub version: u64,
    pub mtime: UTime,
    pub nfiles: i64,
    pub nsubdirs: i64,
    pub change_attr: u64,
}

impl Decode for FragInfo {
    fn decode(b: &mut Bytes) -> Result<Self> {
        framed(b, 3, 2, 2, "frag_info_t", |v, b| {
            Ok(FragInfo {
                version: u64::decode(b)?,
                mtime: UTime::decode(b)?,
                nfiles: i64::decode(b)?,
                nsubdirs: i64::decode(b)?,
                change_attr: if v >= 3 { u64::decode(b)? } else { 0 },
            })
        })
    }
}

impl Encode for FragInfo {
    fn encode(&self, buf: &mut BytesMut, f: u64) {
        encode_versioned(buf, 3, 2, |b| {
            self.version.encode(b, f);
            self.mtime.encode(b, f);
            self.nfiles.encode(b, f);
            self.nsubdirs.encode(b, f);
            self.change_attr.encode(b, f);
        });
    }
}

/// `nest_info_t` (`mds/mdstypes.cc`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NestInfo {
    pub version: u64,
    pub rbytes: i64,
    pub rfiles: i64,
    pub rsubdirs: i64,
    pub rsnaps: i64,
    pub rctime: UTime,
}

impl Decode for NestInfo {
    fn decode(b: &mut Bytes) -> Result<Self> {
        framed(b, 3, 2, 2, "nest_info_t", |_, b| {
            let version = u64::decode(b)?;
            let rbytes = i64::decode(b)?;
            let rfiles = i64::decode(b)?;
            let rsubdirs = i64::decode(b)?;
            let _ranchors = i64::decode(b)?;
            Ok(NestInfo {
                version,
                rbytes,
                rfiles,
                rsubdirs,
                rsnaps: i64::decode(b)?,
                rctime: UTime::decode(b)?,
            })
        })
    }
}

impl Encode for NestInfo {
    fn encode(&self, buf: &mut BytesMut, f: u64) {
        encode_versioned(buf, 3, 2, |b| {
            self.version.encode(b, f);
            self.rbytes.encode(b, f);
            self.rfiles.encode(b, f);
            self.rsubdirs.encode(b, f);
            0i64.encode(b, f);
            self.rsnaps.encode(b, f);
            self.rctime.encode(b, f);
        });
    }
}

/// `client_writeable_range_t` with its client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientRange {
    pub client: i64,
    pub first: u64,
    pub last: u64,
    pub follows: u64,
}

/// `inode_t`. Every field the C++ MDS stores is kept.
#[derive(Debug, Clone, PartialEq)]
pub struct Inode {
    pub ino: u64,
    pub rdev: u32,
    pub ctime: UTime,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: i32,
    /// `ceph_dir_layout`; byte 0 is the dentry hash.
    pub dir_layout: [u8; 8],
    pub layout: Layout,
    pub size: u64,
    pub truncate_seq: u32,
    pub truncate_size: u64,
    pub truncate_from: u64,
    pub truncate_pending: u32,
    pub mtime: UTime,
    pub atime: UTime,
    pub time_warp_seq: u32,
    pub client_ranges: Vec<ClientRange>,
    pub dirstat: FragInfo,
    pub rstat: NestInfo,
    pub accounted_rstat: NestInfo,
    pub version: u64,
    pub file_data_version: u64,
    pub xattr_version: u64,
    pub backtrace_version: u64,
    pub old_pools: Vec<i64>,
    pub max_size_ever: u64,
    pub inline_version: u64,
    pub inline_data: Vec<u8>,
    pub quota_max_bytes: i64,
    pub quota_max_files: i64,
    pub stray_prior_path: Vec<u8>,
    pub last_scrub_version: u64,
    pub last_scrub_stamp: UTime,
    pub btime: UTime,
    pub change_attr: u64,
    pub export_pin: i32,
    pub export_ephemeral_random_pin: f64,
    pub flags: u8,
    pub fscrypt_auth: Vec<u8>,
    pub fscrypt_file: Vec<u8>,
    pub fscrypt_last_block: Vec<u8>,
    /// Version 20 `optmetadata` (charmap, ...) and the fields of newer
    /// versions, kept verbatim so that a rewrite loses nothing.
    pub tail: Bytes,
    /// Version the value was decoded from.
    pub struct_v: u8,
}

/// `optional_metadata` without an entry: version 1, compat 1, an empty map.
const NO_OPTMETADATA: Bytes = Bytes::from_static(&[1, 1, 4, 0, 0, 0, 0, 0, 0, 0]);

/// `CEPH_INLINE_NONE`.
const INLINE_NONE: u64 = u64::MAX;

impl Inode {
    /// A new inode (`Server::prepare_new_inode`).
    pub fn empty(ino: u64, layout: Layout, stamp: UTime) -> Self {
        Inode {
            ino,
            rdev: 0,
            ctime: stamp,
            mode: 0,
            uid: 0,
            gid: 0,
            nlink: 1,
            dir_layout: [0; 8],
            layout,
            size: 0,
            truncate_seq: 1,
            truncate_size: u64::MAX,
            truncate_from: 0,
            truncate_pending: 0,
            mtime: stamp,
            atime: stamp,
            time_warp_seq: 0,
            client_ranges: Vec::new(),
            dirstat: FragInfo::default(),
            // C++ leaves the rctime of a new inode at zero.
            rstat: NestInfo::default(),
            accounted_rstat: NestInfo::default(),
            version: 1,
            file_data_version: 0,
            xattr_version: 1,
            backtrace_version: 0,
            old_pools: Vec::new(),
            max_size_ever: 0,
            inline_version: INLINE_NONE,
            inline_data: Vec::new(),
            quota_max_bytes: 0,
            quota_max_files: 0,
            stray_prior_path: Vec::new(),
            last_scrub_version: 0,
            last_scrub_stamp: UTime::default(),
            btime: stamp,
            change_attr: 0,
            export_pin: -1,
            export_ephemeral_random_pin: 0.0,
            flags: 0,
            fscrypt_auth: Vec::new(),
            fscrypt_file: Vec::new(),
            fscrypt_last_block: Vec::new(),
            tail: NO_OPTMETADATA,
            struct_v: 20,
        }
    }

    pub fn is_dir(&self) -> bool {
        self.mode & 0o170000 == 0o040000
    }
    pub fn is_file(&self) -> bool {
        self.mode & 0o170000 == 0o100000
    }
    pub fn is_symlink(&self) -> bool {
        self.mode & 0o170000 == 0o120000
    }
}

impl Decode for Inode {
    fn decode(b: &mut Bytes) -> Result<Self> {
        framed(b, 20, 6, 6, "inode_t", |v, b| {
            let ino = u64::decode(b)?;
            let rdev = u32::decode(b)?;
            let ctime = UTime::decode(b)?;
            let mode = u32::decode(b)?;
            let uid = u32::decode(b)?;
            let gid = u32::decode(b)?;
            let nlink = i32::decode(b)?;
            let _anchored = bool::decode(b)?;
            let mut dir_layout = [0; 8];
            if v >= 4 {
                dir_layout = u64::decode(b)?.to_le_bytes();
            }
            let layout = Layout::decode(b)?;
            let size = u64::decode(b)?;
            let truncate_seq = u32::decode(b)?;
            let truncate_size = u64::decode(b)?;
            let truncate_from = u64::decode(b)?;
            let truncate_pending = if v >= 5 { u32::decode(b)? } else { 0 };
            let mtime = UTime::decode(b)?;
            let atime = UTime::decode(b)?;
            let time_warp_seq = u32::decode(b)?;
            let client_ranges = list(b, |b| {
                let client = i64::decode(b)?;
                let range = |b: &mut Bytes, follows: bool| {
                    Ok(ClientRange {
                        client,
                        first: u64::decode(b)?,
                        last: u64::decode(b)?,
                        follows: if follows { u64::decode(b)? } else { 0 },
                    })
                };
                if v >= 3 {
                    framed(b, 2, 2, 2, "client_writeable_range_t", |_, b| {
                        range(b, true)
                    })
                } else {
                    range(b, false)
                }
            })?;
            let mut i = Inode {
                ino,
                rdev,
                ctime,
                mode,
                uid,
                gid,
                nlink,
                dir_layout,
                layout,
                size,
                truncate_seq,
                truncate_size,
                truncate_from,
                truncate_pending,
                mtime,
                atime,
                time_warp_seq,
                client_ranges,
                dirstat: FragInfo::decode(b)?,
                rstat: NestInfo::decode(b)?,
                accounted_rstat: NestInfo::decode(b)?,
                version: u64::decode(b)?,
                file_data_version: u64::decode(b)?,
                xattr_version: u64::decode(b)?,
                backtrace_version: 0,
                old_pools: Vec::new(),
                max_size_ever: 0,
                inline_version: INLINE_NONE,
                inline_data: Vec::new(),
                quota_max_bytes: 0,
                quota_max_files: 0,
                stray_prior_path: Vec::new(),
                last_scrub_version: 0,
                last_scrub_stamp: UTime::default(),
                btime: UTime::default(),
                change_attr: 0,
                export_pin: -1,
                export_ephemeral_random_pin: 0.0,
                flags: 0,
                fscrypt_auth: Vec::new(),
                fscrypt_file: Vec::new(),
                fscrypt_last_block: Vec::new(),
                tail: NO_OPTMETADATA,
                struct_v: v,
            };
            if v >= 2 {
                i.backtrace_version = u64::decode(b)?;
            }
            if v >= 7 {
                i.old_pools = list(b, i64::decode)?;
            }
            if v >= 8 {
                i.max_size_ever = u64::decode(b)?;
            }
            if v >= 9 {
                i.inline_version = u64::decode(b)?;
                i.inline_data = blob(b)?;
            }
            if v < 10 {
                // Force a backtrace update.
                i.backtrace_version = 0;
            }
            if v >= 11 {
                (i.quota_max_bytes, i.quota_max_files) =
                    framed(b, 1, 1, 1, "quota_info_t", |_, b| {
                        Ok((i64::decode(b)?, i64::decode(b)?))
                    })?;
            }
            if v >= 12 {
                i.stray_prior_path = blob(b)?;
            }
            if v >= 13 {
                i.last_scrub_version = u64::decode(b)?;
                i.last_scrub_stamp = UTime::decode(b)?;
            }
            if v >= 14 {
                i.btime = UTime::decode(b)?;
                i.change_attr = u64::decode(b)?;
            }
            if v >= 15 {
                i.export_pin = i32::decode(b)?;
            }
            if v >= 16 {
                i.export_ephemeral_random_pin = f64::from_bits(u64::decode(b)?);
                i.flags = u8::decode(b)?;
            }
            if v >= 17 {
                let _fscrypt_flag = bool::decode(b)?;
            }
            if v >= 18 {
                i.fscrypt_auth = blob(b)?;
                i.fscrypt_file = blob(b)?;
            }
            if v >= 19 {
                i.fscrypt_last_block = blob(b)?;
            }
            if v >= 20 {
                i.tail = b.copy_to_bytes(b.remaining());
            }
            // The C++ MDS writes an older inode back in its own version.
            i.struct_v = v.max(20);
            Ok(i)
        })
    }
}

impl Encode for Inode {
    /// Version 20, as Ceph 20.2 writes it. A value from a newer version keeps
    /// that version with its tail.
    fn encode(&self, buf: &mut BytesMut, f: u64) {
        encode_versioned(buf, self.struct_v.max(20), 6, |b| {
            self.ino.encode(b, f);
            self.rdev.encode(b, f);
            self.ctime.encode(b, f);
            self.mode.encode(b, f);
            self.uid.encode(b, f);
            self.gid.encode(b, f);
            self.nlink.encode(b, f);
            false.encode(b, f);
            b.extend_from_slice(&self.dir_layout);
            self.layout.encode(b, f);
            self.size.encode(b, f);
            self.truncate_seq.encode(b, f);
            self.truncate_size.encode(b, f);
            self.truncate_from.encode(b, f);
            self.truncate_pending.encode(b, f);
            self.mtime.encode(b, f);
            self.atime.encode(b, f);
            self.time_warp_seq.encode(b, f);
            put_list(b, &self.client_ranges, |b, r| {
                r.client.encode(b, f);
                encode_versioned(b, 2, 2, |b| {
                    r.first.encode(b, f);
                    r.last.encode(b, f);
                    r.follows.encode(b, f);
                });
            });
            self.dirstat.encode(b, f);
            self.rstat.encode(b, f);
            self.accounted_rstat.encode(b, f);
            self.version.encode(b, f);
            self.file_data_version.encode(b, f);
            self.xattr_version.encode(b, f);
            self.backtrace_version.encode(b, f);
            put_list(b, &self.old_pools, |b, p| p.encode(b, f));
            self.max_size_ever.encode(b, f);
            self.inline_version.encode(b, f);
            put_blob(b, &self.inline_data);
            encode_versioned(b, 1, 1, |b| {
                self.quota_max_bytes.encode(b, f);
                self.quota_max_files.encode(b, f);
            });
            put_blob(b, &self.stray_prior_path);
            self.last_scrub_version.encode(b, f);
            self.last_scrub_stamp.encode(b, f);
            self.btime.encode(b, f);
            self.change_attr.encode(b, f);
            self.export_pin.encode(b, f);
            self.export_ephemeral_random_pin.to_bits().encode(b, f);
            self.flags.encode(b, f);
            (!self.fscrypt_auth.is_empty()).encode(b, f);
            put_blob(b, &self.fscrypt_auth);
            put_blob(b, &self.fscrypt_file);
            put_blob(b, &self.fscrypt_last_block);
            b.extend_from_slice(&self.tail);
        });
    }
}

pub type Xattrs = Vec<(Vec<u8>, Vec<u8>)>;

pub(crate) fn xattrs(b: &mut Bytes) -> Result<Xattrs> {
    list(b, |b| Ok((blob(b)?, blob(b)?)))
}

pub(crate) fn put_xattrs(b: &mut BytesMut, x: &Xattrs) {
    put_list(b, x, |b, (k, v)| {
        put_blob(b, k);
        put_blob(b, v);
    });
}

/// `old_inode_t` (`mds/old_inode.h`): an inode version a snapshot keeps.
#[derive(Debug, Clone, PartialEq)]
pub struct OldInode {
    /// Last snapshot this version serves (the map key).
    pub last: u64,
    pub first: u64,
    pub inode: Inode,
    pub xattrs: Xattrs,
}

/// `fragtree_t`: (frag, split bits).
pub type DirFragTree = Vec<(u32, i32)>;

pub(crate) fn tree(b: &mut Bytes) -> Result<DirFragTree> {
    list(b, |b| Ok((u32::decode(b)?, i32::decode(b)?)))
}

pub(crate) fn put_tree(b: &mut BytesMut, t: &DirFragTree) {
    put_list(b, t, |b, (frag, bits)| {
        frag.encode(b, 0);
        bits.encode(b, 0);
    });
}

pub(crate) fn old_inodes(b: &mut Bytes) -> Result<Vec<OldInode>> {
    list(b, |b| {
        let last = u64::decode(b)?;
        framed(b, 2, 2, 2, "old_inode_t", |_, b| {
            Ok(OldInode {
                last,
                first: u64::decode(b)?,
                inode: Inode::decode(b)?,
                xattrs: xattrs(b)?,
            })
        })
    })
}

pub(crate) fn put_old_inodes(b: &mut BytesMut, olds: &[OldInode]) {
    put_list(b, olds, |b, o| {
        o.last.encode(b, 0);
        encode_versioned(b, 2, 2, |b| {
            o.first.encode(b, 0);
            o.inode.encode(b, 0);
            put_xattrs(b, &o.xattrs);
        });
    });
}

/// `InodeStoreBase`: an inode with everything stored next to it.
#[derive(Debug, Clone, PartialEq)]
pub struct InodeStore {
    pub inode: Inode,
    pub symlink: Vec<u8>,
    /// `fragtree_t`: (frag, split bits).
    pub dirfragtree: DirFragTree,
    pub xattrs: Xattrs,
    /// Encoded `sr_t`, empty without a snap realm.
    pub snap_blob: Vec<u8>,
    pub old_inodes: Vec<OldInode>,
    pub oldest_snap: u64,
    pub damage_flags: u32,
}

/// `CEPH_NOSNAP`.
pub const NOSNAP: u64 = u64::MAX - 1;

impl InodeStore {
    /// `InodeStoreBase::decode_bare`.
    pub fn decode_bare(b: &mut Bytes, v: u8) -> Result<Self> {
        let mut inode = Inode::decode(b)?;
        let symlink = if inode.is_symlink() {
            blob(b)?
        } else {
            Vec::new()
        };
        let dirfragtree = tree(b)?;
        let x = xattrs(b)?;
        let snap_blob = blob(b)?;
        let old_inodes = old_inodes(b)?;
        if v == 2 && inode.is_dir() && bool::decode(b)? {
            let _default_file_layout_v = u8::decode(b)?;
            inode.layout = Layout::decode(b)?;
        }
        let mut oldest_snap = NOSNAP;
        let mut damage_flags = 0;
        if v >= 5 {
            if b.has_remaining() {
                oldest_snap = u64::decode(b)?;
            }
            if b.has_remaining() {
                damage_flags = u32::decode(b)?;
            }
        }
        Ok(InodeStore {
            inode,
            symlink,
            dirfragtree,
            xattrs: x,
            snap_blob,
            old_inodes,
            oldest_snap,
            damage_flags,
        })
    }
}

impl Decode for InodeStore {
    fn decode(b: &mut Bytes) -> Result<Self> {
        framed(b, 5, 4, 4, "InodeStore", |v, b| Self::decode_bare(b, v))
    }
}

impl Encode for InodeStore {
    fn encode(&self, buf: &mut BytesMut, f: u64) {
        encode_versioned(buf, 6, 4, |b| {
            self.inode.encode(b, f);
            if self.inode.is_symlink() {
                put_blob(b, &self.symlink);
            }
            put_tree(b, &self.dirfragtree);
            put_xattrs(b, &self.xattrs);
            put_blob(b, &self.snap_blob);
            put_old_inodes(b, &self.old_inodes);
            self.oldest_snap.encode(b, f);
            self.damage_flags.encode(b, f);
        });
    }
}

/// `CEPH_FS_ONDISK_MAGIC` (`include/ceph_fs.h`).
pub const MAGIC: &[u8] = b"ceph fs volume v011";

/// `<ino>.00000000.inode`: an inode without a dentry, such as the root and
/// the MDS directory (`CInode::_fetched`).
pub fn decode_inode_object(mut b: Bytes) -> Result<InodeStore> {
    if blob(&mut b)? != MAGIC {
        return Err(DecodeError::Invalid {
            what: "inode object",
            detail: "bad magic".into(),
        });
    }
    InodeStore::decode(&mut b)
}
