//! The kernel's FUSE protocol (`include/uapi/linux/fuse.h`, 7.45 in
//! Linux 7.0): the structures a request and its answer carry, read and
//! written field by field in the host's byte order, as the kernel lays
//! them out. Both directions of each, so a test can play the kernel.
//!
//! A request is a [`InHeader`], then its opcode's own structure (its
//! "header", possibly empty), then a payload: names, a write's data. Over
//! `/dev/fuse` the three come in one buffer; over io_uring the kernel puts
//! the opcode's structure and the payload in separate buffers, so
//! [`split`] cuts a `/dev/fuse` buffer the same way. An answer is an
//! [`OutHeader`] then its body.

/// The protocol's major version, and the minor version we speak.
pub const MAJOR: u32 = 7;
pub const MINOR: u32 = 45;

pub const IN_HEADER: usize = 40;
pub const OUT_HEADER: usize = 16;

/// `ENOSYS`: an opcode we don't serve.
pub const ENOSYS: i32 = 38;

/// Opcodes.
pub mod op {
    pub const LOOKUP: u32 = 1;
    pub const FORGET: u32 = 2;
    pub const GETATTR: u32 = 3;
    pub const SETATTR: u32 = 4;
    pub const READLINK: u32 = 5;
    pub const SYMLINK: u32 = 6;
    pub const MKNOD: u32 = 8;
    pub const MKDIR: u32 = 9;
    pub const UNLINK: u32 = 10;
    pub const RMDIR: u32 = 11;
    pub const RENAME: u32 = 12;
    pub const LINK: u32 = 13;
    pub const OPEN: u32 = 14;
    pub const READ: u32 = 15;
    pub const WRITE: u32 = 16;
    pub const STATFS: u32 = 17;
    pub const RELEASE: u32 = 18;
    pub const FSYNC: u32 = 20;
    pub const SETXATTR: u32 = 21;
    pub const GETXATTR: u32 = 22;
    pub const LISTXATTR: u32 = 23;
    pub const REMOVEXATTR: u32 = 24;
    pub const FLUSH: u32 = 25;
    pub const INIT: u32 = 26;
    pub const OPENDIR: u32 = 27;
    pub const READDIR: u32 = 28;
    pub const RELEASEDIR: u32 = 29;
    pub const FSYNCDIR: u32 = 30;
    pub const GETLK: u32 = 31;
    pub const SETLK: u32 = 32;
    pub const SETLKW: u32 = 33;
    pub const ACCESS: u32 = 34;
    pub const CREATE: u32 = 35;
    pub const INTERRUPT: u32 = 36;
    pub const DESTROY: u32 = 38;
    pub const BATCH_FORGET: u32 = 42;
    pub const FALLOCATE: u32 = 43;
    pub const RENAME2: u32 = 45;
    pub const LSEEK: u32 = 46;
}

/// `fuse_init_in.flags` and `flags2` (as the high 32 bits).
pub mod init {
    pub const ASYNC_READ: u64 = 1 << 0;
    pub const POSIX_LOCKS: u64 = 1 << 1;
    pub const ATOMIC_O_TRUNC: u64 = 1 << 3;
    pub const BIG_WRITES: u64 = 1 << 5;
    pub const DONT_MASK: u64 = 1 << 6;
    pub const FLOCK_LOCKS: u64 = 1 << 10;
    pub const AUTO_INVAL_DATA: u64 = 1 << 12;
    pub const PARALLEL_DIROPS: u64 = 1 << 18;
    pub const MAX_PAGES: u64 = 1 << 22;
    /// Directories marked [`super::ATTR_SUBMOUNT`] are mounts of their
    /// own (virtio-fs, D551).
    pub const SUBMOUNTS: u64 = 1 << 27;
    pub const INIT_EXT: u64 = 1 << 30;
    pub const OVER_IO_URING: u64 = 1 << 41;
}

/// `fuse_setattr_in.valid`.
pub mod fattr {
    pub const MODE: u32 = 1 << 0;
    pub const UID: u32 = 1 << 1;
    pub const GID: u32 = 1 << 2;
    pub const SIZE: u32 = 1 << 3;
    pub const ATIME: u32 = 1 << 4;
    pub const MTIME: u32 = 1 << 5;
    pub const FH: u32 = 1 << 6;
    pub const ATIME_NOW: u32 = 1 << 7;
    pub const MTIME_NOW: u32 = 1 << 8;
}

/// `fuse_attr.flags`: the directory is the root of a submount (D551).
pub const ATTR_SUBMOUNT: u32 = 1 << 0;

/// `fuse_getattr_in.getattr_flags`: `fh` names an open.
pub const GETATTR_FH: u32 = 1;
/// `fuse_open_out.open_flags`: keep the page cache from an earlier open.
pub const FOPEN_KEEP_CACHE: u32 = 1 << 1;
/// `fuse_notify_code`: `FUSE_NOTIFY_INVAL_INODE`.
pub const NOTIFY_INVAL_INODE: i32 = 2;

/// A notification that the kernel's attributes of `ino` are stale
/// (`fuse_notify_inval_inode_out` with offset -1: its pages are left
/// alone). Written to `/dev/fuse` unasked: `unique` 0, the code in
/// `error`.
pub fn inval_attr(ino: u64) -> Vec<u8> {
    let mut w = Writer::default();
    OutHeader {
        len: (OUT_HEADER + 24) as u32,
        error: NOTIFY_INVAL_INODE,
        unique: 0,
    }
    .encode(&mut w);
    w.u64(ino).u64(-1i64 as u64).u64(0);
    w.0
}
/// A notification that the kernel's attributes and every cached page of
/// `ino` are stale (offset 0, length 0: to the end). Never awaited by a
/// request on the same inode: the kernel takes its pages' locks.
pub fn inval_inode(ino: u64) -> Vec<u8> {
    let mut w = Writer::default();
    OutHeader {
        len: (OUT_HEADER + 24) as u32,
        error: NOTIFY_INVAL_INODE,
        unique: 0,
    }
    .encode(&mut w);
    w.u64(ino).u64(0).u64(0);
    w.0
}

/// `fuse_rename2_in.flags`.
pub const RENAME_NOREPLACE: u32 = 1 << 0;
pub const RENAME_EXCHANGE: u32 = 1 << 1;
/// `fuse_setxattr_in.flags`.
pub const XATTR_CREATE: u32 = 1;
pub const XATTR_REPLACE: u32 = 2;

/// Reads fields in order from a structure's bytes; short input reads as
/// zeros, and [`Reader::ok`] says whether any was missing.
pub struct Reader<'a> {
    b: &'a [u8],
    at: usize,
    short: bool,
}

impl<'a> Reader<'a> {
    pub fn new(b: &'a [u8]) -> Reader<'a> {
        Reader {
            b,
            at: 0,
            short: false,
        }
    }

    fn take<const N: usize>(&mut self) -> [u8; N] {
        let mut a = [0; N];
        match self.b.get(self.at..self.at + N) {
            Some(s) => a.copy_from_slice(s),
            None => self.short = true,
        }
        self.at += N;
        a
    }

    pub fn u16(&mut self) -> u16 {
        u16::from_ne_bytes(self.take())
    }

    pub fn u32(&mut self) -> u32 {
        u32::from_ne_bytes(self.take())
    }

    pub fn i32(&mut self) -> i32 {
        i32::from_ne_bytes(self.take())
    }

    pub fn u64(&mut self) -> u64 {
        u64::from_ne_bytes(self.take())
    }

    pub fn skip(&mut self, n: usize) {
        if self.at + n > self.b.len() {
            self.short = true;
        }
        self.at += n;
    }

    /// Whether every field read was there.
    pub fn ok(&self) -> bool {
        !self.short
    }
}

/// Writes fields in order.
#[derive(Default)]
pub struct Writer(pub Vec<u8>);

impl Writer {
    pub fn u16(&mut self, v: u16) -> &mut Self {
        self.0.extend_from_slice(&v.to_ne_bytes());
        self
    }

    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.0.extend_from_slice(&v.to_ne_bytes());
        self
    }

    pub fn i32(&mut self, v: i32) -> &mut Self {
        self.0.extend_from_slice(&v.to_ne_bytes());
        self
    }

    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.0.extend_from_slice(&v.to_ne_bytes());
        self
    }

    pub fn zeros(&mut self, n: usize) -> &mut Self {
        self.0.resize(self.0.len() + n, 0);
        self
    }

    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.0.extend_from_slice(b);
        self
    }
}

/// `fuse_in_header`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InHeader {
    pub len: u32,
    pub opcode: u32,
    pub unique: u64,
    pub nodeid: u64,
    pub uid: u32,
    pub gid: u32,
    pub pid: u32,
    pub total_extlen: u16,
}

impl InHeader {
    pub fn decode(b: &[u8]) -> Option<InHeader> {
        let mut r = Reader::new(b);
        let h = InHeader {
            len: r.u32(),
            opcode: r.u32(),
            unique: r.u64(),
            nodeid: r.u64(),
            uid: r.u32(),
            gid: r.u32(),
            pid: r.u32(),
            total_extlen: r.u16(),
        };
        r.skip(2);
        r.ok().then_some(h)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.len)
            .u32(self.opcode)
            .u64(self.unique)
            .u64(self.nodeid)
            .u32(self.uid)
            .u32(self.gid)
            .u32(self.pid)
            .u16(self.total_extlen)
            .zeros(2);
    }
}

/// `fuse_out_header`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OutHeader {
    pub len: u32,
    /// 0 or a negated error number.
    pub error: i32,
    pub unique: u64,
}

impl OutHeader {
    pub fn decode(b: &[u8]) -> Option<OutHeader> {
        let mut r = Reader::new(b);
        let h = OutHeader {
            len: r.u32(),
            error: r.i32(),
            unique: r.u64(),
        };
        r.ok().then_some(h)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.len).i32(self.error).u64(self.unique);
    }
}

/// The size of an opcode's own structure, which comes first after the
/// header; the rest is its payload. With `setxattr_ext`, `setxattr`'s is
/// the longer one.
pub fn header_size(opcode: u32) -> usize {
    match opcode {
        op::FORGET | op::OPEN | op::OPENDIR | op::ACCESS | op::MKDIR => 8,
        op::GETXATTR | op::LISTXATTR | op::SETXATTR => 8,
        op::RENAME | op::LINK | op::INTERRUPT | op::BATCH_FORGET => 8,
        op::GETATTR | op::MKNOD | op::FSYNC | op::FSYNCDIR | op::CREATE => 16,
        op::RENAME2 => 16,
        op::RELEASE | op::RELEASEDIR | op::FLUSH | op::LSEEK => 24,
        op::FALLOCATE => 32,
        op::GETLK | op::SETLK | op::SETLKW => 48,
        op::READ | op::WRITE | op::READDIR => 40,
        op::INIT => 64,
        op::SETATTR => 88,
        _ => 0,
    }
}

/// Cuts what follows a `/dev/fuse` request's header into its opcode's
/// structure and its payload, as io_uring delivers them.
pub fn split(opcode: u32, args: &[u8]) -> (&[u8], &[u8]) {
    args.split_at(header_size(opcode).min(args.len()))
}

/// The first NUL-terminated name in `b`, and what follows it.
pub fn name(b: &[u8]) -> Option<(&[u8], &[u8])> {
    let end = b.iter().position(|&c| c == 0)?;
    Some((&b[..end], &b[end + 1..]))
}

/// `fuse_attr`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseAttr {
    pub ino: u64,
    pub size: u64,
    pub blocks: u64,
    pub atime: u64,
    pub mtime: u64,
    pub ctime: u64,
    pub atimensec: u32,
    pub mtimensec: u32,
    pub ctimensec: u32,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub blksize: u32,
    pub flags: u32,
}

impl FuseAttr {
    pub const SIZE: usize = 88;

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.ino)
            .u64(self.size)
            .u64(self.blocks)
            .u64(self.atime)
            .u64(self.mtime)
            .u64(self.ctime)
            .u32(self.atimensec)
            .u32(self.mtimensec)
            .u32(self.ctimensec)
            .u32(self.mode)
            .u32(self.nlink)
            .u32(self.uid)
            .u32(self.gid)
            .u32(self.rdev)
            .u32(self.blksize)
            .u32(self.flags);
    }

    pub fn decode(r: &mut Reader) -> FuseAttr {
        FuseAttr {
            ino: r.u64(),
            size: r.u64(),
            blocks: r.u64(),
            atime: r.u64(),
            mtime: r.u64(),
            ctime: r.u64(),
            atimensec: r.u32(),
            mtimensec: r.u32(),
            ctimensec: r.u32(),
            mode: r.u32(),
            nlink: r.u32(),
            uid: r.u32(),
            gid: r.u32(),
            rdev: r.u32(),
            blksize: r.u32(),
            flags: r.u32(),
        }
    }
}

/// `fuse_entry_out`: a name's inode and how long both may be cached.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EntryOut {
    pub nodeid: u64,
    pub generation: u64,
    pub entry_valid: u64,
    pub attr_valid: u64,
    pub entry_valid_nsec: u32,
    pub attr_valid_nsec: u32,
    pub attr: FuseAttr,
}

impl EntryOut {
    pub const SIZE: usize = 40 + FuseAttr::SIZE;

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.nodeid)
            .u64(self.generation)
            .u64(self.entry_valid)
            .u64(self.attr_valid)
            .u32(self.entry_valid_nsec)
            .u32(self.attr_valid_nsec);
        self.attr.encode(w);
    }

    pub fn decode(b: &[u8]) -> Option<EntryOut> {
        let mut r = Reader::new(b);
        let e = EntryOut {
            nodeid: r.u64(),
            generation: r.u64(),
            entry_valid: r.u64(),
            attr_valid: r.u64(),
            entry_valid_nsec: r.u32(),
            attr_valid_nsec: r.u32(),
            attr: FuseAttr::decode(&mut r),
        };
        r.ok().then_some(e)
    }
}

/// `fuse_attr_out`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttrOut {
    pub attr_valid: u64,
    pub attr_valid_nsec: u32,
    pub attr: FuseAttr,
}

impl AttrOut {
    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.attr_valid).u32(self.attr_valid_nsec).zeros(4);
        self.attr.encode(w);
    }

    pub fn decode(b: &[u8]) -> Option<AttrOut> {
        let mut r = Reader::new(b);
        let attr_valid = r.u64();
        let attr_valid_nsec = r.u32();
        r.skip(4);
        let a = AttrOut {
            attr_valid,
            attr_valid_nsec,
            attr: FuseAttr::decode(&mut r),
        };
        r.ok().then_some(a)
    }
}

/// `fuse_getattr_in`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GetattrIn {
    pub flags: u32,
    pub fh: u64,
}

impl GetattrIn {
    pub fn decode(b: &[u8]) -> Option<GetattrIn> {
        let mut r = Reader::new(b);
        let flags = r.u32();
        r.skip(4);
        let g = GetattrIn { flags, fh: r.u64() };
        r.ok().then_some(g)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.flags).zeros(4).u64(self.fh);
    }
}

/// `fuse_setattr_in`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetattrIn {
    pub valid: u32,
    pub fh: u64,
    pub size: u64,
    pub atime: u64,
    pub mtime: u64,
    pub atimensec: u32,
    pub mtimensec: u32,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}

impl SetattrIn {
    pub fn decode(b: &[u8]) -> Option<SetattrIn> {
        let mut r = Reader::new(b);
        let valid = r.u32();
        r.skip(4);
        let fh = r.u64();
        let size = r.u64();
        r.skip(8); // lock_owner
        let atime = r.u64();
        let mtime = r.u64();
        r.skip(8); // ctime
        let atimensec = r.u32();
        let mtimensec = r.u32();
        r.skip(4); // ctimensec
        let mode = r.u32();
        r.skip(4);
        let uid = r.u32();
        let gid = r.u32();
        r.skip(4);
        let s = SetattrIn {
            valid,
            fh,
            size,
            atime,
            mtime,
            atimensec,
            mtimensec,
            mode,
            uid,
            gid,
        };
        r.ok().then_some(s)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.valid)
            .zeros(4)
            .u64(self.fh)
            .u64(self.size)
            .zeros(8)
            .u64(self.atime)
            .u64(self.mtime)
            .zeros(8)
            .u32(self.atimensec)
            .u32(self.mtimensec)
            .zeros(4)
            .u32(self.mode)
            .zeros(4)
            .u32(self.uid)
            .u32(self.gid)
            .zeros(4);
    }
}

/// `fuse_mknod_in`, `fuse_mkdir_in` (no `rdev`, no padding) and
/// `fuse_create_in` (`flags` first) share their fields; each has its own
/// layout.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MakeIn {
    pub flags: u32,
    pub mode: u32,
    pub rdev: u32,
    pub umask: u32,
}

impl MakeIn {
    pub fn decode(opcode: u32, b: &[u8]) -> Option<MakeIn> {
        let mut r = Reader::new(b);
        let m = match opcode {
            op::MKNOD => MakeIn {
                mode: r.u32(),
                rdev: r.u32(),
                umask: r.u32(),
                flags: 0,
            },
            op::MKDIR => MakeIn {
                mode: r.u32(),
                umask: r.u32(),
                ..MakeIn::default()
            },
            _ => MakeIn {
                flags: r.u32(),
                mode: r.u32(),
                umask: r.u32(),
                rdev: 0,
            },
        };
        r.ok().then_some(m)
    }

    pub fn encode(&self, opcode: u32, w: &mut Writer) {
        match opcode {
            op::MKNOD => w.u32(self.mode).u32(self.rdev).u32(self.umask).zeros(4),
            op::MKDIR => w.u32(self.mode).u32(self.umask),
            _ => w.u32(self.flags).u32(self.mode).u32(self.umask).zeros(4),
        };
    }
}

/// `fuse_open_in`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenIn {
    pub flags: u32,
}

impl OpenIn {
    pub fn decode(b: &[u8]) -> Option<OpenIn> {
        let mut r = Reader::new(b);
        let o = OpenIn { flags: r.u32() };
        r.skip(4);
        r.ok().then_some(o)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.flags).zeros(4);
    }
}

/// `fuse_open_out`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenOut {
    pub fh: u64,
    pub open_flags: u32,
}

impl OpenOut {
    pub const SIZE: usize = 16;

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.fh).u32(self.open_flags).zeros(4);
    }

    pub fn decode(b: &[u8]) -> Option<OpenOut> {
        let mut r = Reader::new(b);
        let o = OpenOut {
            fh: r.u64(),
            open_flags: r.u32(),
        };
        r.skip(4);
        r.ok().then_some(o)
    }
}

/// `fuse_read_in` and `fuse_write_in`, which share a layout; `readdir`
/// sends a read's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IoIn {
    pub fh: u64,
    pub offset: u64,
    pub size: u32,
    pub flags: u32,
}

impl IoIn {
    pub fn decode(b: &[u8]) -> Option<IoIn> {
        let mut r = Reader::new(b);
        let fh = r.u64();
        let offset = r.u64();
        let size = r.u32();
        r.skip(4 + 8); // read_flags or write_flags, lock_owner
        let flags = r.u32();
        r.skip(4);
        r.ok().then_some(IoIn {
            fh,
            offset,
            size,
            flags,
        })
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.fh)
            .u64(self.offset)
            .u32(self.size)
            .zeros(12)
            .u32(self.flags)
            .zeros(4);
    }
}

/// `fuse_fallocate_in`: fallocate(2) on an open file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FallocateIn {
    pub fh: u64,
    pub offset: u64,
    pub length: u64,
    pub mode: u32,
}

impl FallocateIn {
    pub const SIZE: usize = 32;

    pub fn decode(b: &[u8]) -> Option<FallocateIn> {
        let mut r = Reader::new(b);
        let f = FallocateIn {
            fh: r.u64(),
            offset: r.u64(),
            length: r.u64(),
            mode: r.u32(),
        };
        r.skip(4);
        r.ok().then_some(f)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.fh)
            .u64(self.offset)
            .u64(self.length)
            .u32(self.mode)
            .zeros(4);
    }
}

/// fallocate(2)'s modes (`linux/falloc.h`).
pub mod falloc {
    /// The size is kept, whatever the range.
    pub const KEEP_SIZE: u32 = 0x01;
    /// The range is deallocated; it reads as zeros. With `KEEP_SIZE`.
    pub const PUNCH_HOLE: u32 = 0x02;
    pub const COLLAPSE_RANGE: u32 = 0x08;
    /// The range reads as zeros, allocated.
    pub const ZERO_RANGE: u32 = 0x10;
    pub const INSERT_RANGE: u32 = 0x20;
    pub const UNSHARE_RANGE: u32 = 0x40;
}

/// `fuse_lk_in.lk_flags`: a `flock` lock, not `fcntl`'s.
pub const LK_FLOCK: u32 = 1;
/// `fuse_release_in.release_flags`: let go of the open's `flock` lock.
pub const RELEASE_FLOCK_UNLOCK: u32 = 1 << 1;
/// `fuse_file_lock.type`, as Linux numbers them.
pub const F_RDLCK: u32 = 0;
pub const F_WRLCK: u32 = 1;
pub const F_UNLCK: u32 = 2;
/// The last offset the kernel's locks name: `OFFSET_MAX`.
pub const OFFSET_MAX: u64 = i64::MAX as u64;

/// `fuse_file_lock`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileLock {
    pub start: u64,
    pub end: u64,
    pub typ: u32,
    pub pid: u32,
}

impl FileLock {
    pub const SIZE: usize = 24;

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.start).u64(self.end).u32(self.typ).u32(self.pid);
    }

    pub fn decode(b: &[u8]) -> Option<FileLock> {
        let mut r = Reader::new(b);
        let l = FileLock {
            start: r.u64(),
            end: r.u64(),
            typ: r.u32(),
            pid: r.u32(),
        };
        r.ok().then_some(l)
    }
}

/// `fuse_lk_in`: `GETLK`, `SETLK` and `SETLKW`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LkIn {
    pub fh: u64,
    pub owner: u64,
    pub lk: FileLock,
    pub lk_flags: u32,
}

impl LkIn {
    pub fn decode(b: &[u8]) -> Option<LkIn> {
        let mut r = Reader::new(b);
        let fh = r.u64();
        let owner = r.u64();
        let lk = FileLock {
            start: r.u64(),
            end: r.u64(),
            typ: r.u32(),
            pid: r.u32(),
        };
        let lk_flags = r.u32();
        r.skip(4);
        r.ok().then_some(LkIn {
            fh,
            owner,
            lk,
            lk_flags,
        })
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.fh).u64(self.owner);
        self.lk.encode(w);
        w.u32(self.lk_flags).zeros(4);
    }
}

/// `fuse_release_in` and `fuse_flush_in`: the open, the release's flags,
/// and the lock owner whose locks go with it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReleaseIn {
    pub fh: u64,
    /// `release_flags` of a release; nothing in a flush.
    pub release_flags: u32,
    pub lock_owner: u64,
}

impl ReleaseIn {
    pub fn decode(b: &[u8]) -> Option<ReleaseIn> {
        let mut r = Reader::new(b);
        let fh = r.u64();
        r.skip(4); // flags, or unused
        let release_flags = r.u32();
        let lock_owner = r.u64();
        r.ok().then_some(ReleaseIn {
            fh,
            release_flags,
            lock_owner,
        })
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.fh)
            .zeros(4)
            .u32(self.release_flags)
            .u64(self.lock_owner);
    }
}

/// `fuse_release_in`, `fuse_flush_in` and `fuse_fsync_in`: the open
/// first.
pub fn fh(b: &[u8]) -> Option<u64> {
    let mut r = Reader::new(b);
    let fh = r.u64();
    r.ok().then_some(fh)
}

/// `fuse_rename2_in` (`fuse_rename_in` is its first field).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RenameIn {
    pub newdir: u64,
    pub flags: u32,
}

impl RenameIn {
    pub fn decode(opcode: u32, b: &[u8]) -> Option<RenameIn> {
        let mut r = Reader::new(b);
        let newdir = r.u64();
        let flags = if opcode == op::RENAME2 { r.u32() } else { 0 };
        r.ok().then_some(RenameIn { newdir, flags })
    }

    pub fn encode(&self, opcode: u32, w: &mut Writer) {
        w.u64(self.newdir);
        if opcode == op::RENAME2 {
            w.u32(self.flags).zeros(4);
        }
    }
}

/// `fuse_setxattr_in` without `setxattr_ext` (8 bytes): the value's size
/// and flags.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetxattrIn {
    pub size: u32,
    pub flags: u32,
}

impl SetxattrIn {
    pub fn decode(b: &[u8]) -> Option<SetxattrIn> {
        let mut r = Reader::new(b);
        let s = SetxattrIn {
            size: r.u32(),
            flags: r.u32(),
        };
        r.ok().then_some(s)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.size).u32(self.flags);
    }
}

/// `fuse_getxattr_in` (and `listxattr`'s), `fuse_access_in`: one `u32`.
pub fn first_u32(b: &[u8]) -> Option<u32> {
    let mut r = Reader::new(b);
    let v = r.u32();
    r.ok().then_some(v)
}

/// `fuse_kstatfs` in `fuse_statfs_out`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatfsOut {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
}

impl StatfsOut {
    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.blocks)
            .u64(self.bfree)
            .u64(self.bavail)
            .u64(self.files)
            .u64(self.ffree)
            .u32(self.bsize)
            .u32(self.namelen)
            .u32(self.frsize)
            .zeros(4 + 24);
    }

    pub fn decode(b: &[u8]) -> Option<StatfsOut> {
        let mut r = Reader::new(b);
        let s = StatfsOut {
            blocks: r.u64(),
            bfree: r.u64(),
            bavail: r.u64(),
            files: r.u64(),
            ffree: r.u64(),
            bsize: r.u32(),
            namelen: r.u32(),
            frsize: r.u32(),
        };
        r.skip(28);
        r.ok().then_some(s)
    }
}

/// One `fuse_dirent`: what `readdir` answers, each padded to 8 bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dirent {
    pub ino: u64,
    /// Where the next `readdir` continues after this entry.
    pub off: u64,
    /// `DT_*`: the type bits of `st_mode`, shifted down by 12.
    pub typ: u32,
    pub name: Vec<u8>,
}

impl Dirent {
    /// Its size, padded.
    pub fn size(name: usize) -> usize {
        (24 + name).next_multiple_of(8)
    }

    pub fn encode(&self, w: &mut Writer) {
        let start = w.0.len();
        w.u64(self.ino)
            .u64(self.off)
            .u32(self.name.len() as u32)
            .u32(self.typ)
            .bytes(&self.name);
        let pad = Dirent::size(self.name.len()) - (w.0.len() - start);
        w.zeros(pad);
    }

    /// Every entry in a `readdir` answer.
    pub fn decode_all(mut b: &[u8]) -> Option<Vec<Dirent>> {
        let mut out = Vec::new();
        while !b.is_empty() {
            let mut r = Reader::new(b);
            let ino = r.u64();
            let off = r.u64();
            let len = r.u32() as usize;
            let typ = r.u32();
            if !r.ok() {
                return None;
            }
            let name = b.get(24..24 + len)?.to_vec();
            out.push(Dirent {
                ino,
                off,
                typ,
                name,
            });
            b = b.get(Dirent::size(len)..)?;
        }
        Some(out)
    }
}

/// `fuse_init_in`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InitIn {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    /// `flags`, and `flags2` as the high 32 bits.
    pub flags: u64,
}

impl InitIn {
    pub fn decode(b: &[u8]) -> Option<InitIn> {
        let mut r = Reader::new(b);
        let major = r.u32();
        let minor = r.u32();
        let max_readahead = r.u32();
        let lo = r.u32();
        let hi = r.u32();
        // `flags2` came with 7.36; before, the structure ends at `flags`.
        let hi = if r.ok() { hi } else { 0 };
        let init = InitIn {
            major,
            minor,
            max_readahead,
            flags: u64::from(lo) | (u64::from(hi) << 32),
        };
        (b.len() >= 16).then_some(init)
    }

    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.major)
            .u32(self.minor)
            .u32(self.max_readahead)
            .u32(self.flags as u32)
            .u32((self.flags >> 32) as u32)
            .zeros(44);
    }
}

/// `fuse_init_out`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InitOut {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u64,
    pub max_background: u16,
    pub congestion_threshold: u16,
    pub max_write: u32,
    pub time_gran: u32,
    pub max_pages: u16,
}

impl InitOut {
    pub fn encode(&self, w: &mut Writer) {
        w.u32(self.major)
            .u32(self.minor)
            .u32(self.max_readahead)
            .u32(self.flags as u32)
            .u16(self.max_background)
            .u16(self.congestion_threshold)
            .u32(self.max_write)
            .u32(self.time_gran)
            .u16(self.max_pages)
            .zeros(2) // map_alignment
            .u32((self.flags >> 32) as u32)
            .zeros(4 + 2 + 22); // max_stack_depth, request_timeout, unused
    }

    pub fn decode(b: &[u8]) -> Option<InitOut> {
        let mut r = Reader::new(b);
        let major = r.u32();
        let minor = r.u32();
        let max_readahead = r.u32();
        let lo = r.u32();
        let max_background = r.u16();
        let congestion_threshold = r.u16();
        let max_write = r.u32();
        let time_gran = r.u32();
        let max_pages = r.u16();
        r.skip(2);
        let hi = r.u32();
        r.skip(28);
        r.ok().then_some(InitOut {
            major,
            minor,
            max_readahead,
            flags: u64::from(lo) | (u64::from(hi) << 32),
            max_background,
            congestion_threshold,
            max_write,
            time_gran,
            max_pages,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structures_have_the_kernels_sizes() {
        let mut w = Writer::default();
        InHeader::default().encode(&mut w);
        assert_eq!(w.0.len(), IN_HEADER);
        let mut w = Writer::default();
        OutHeader::default().encode(&mut w);
        assert_eq!(w.0.len(), OUT_HEADER);
        let mut w = Writer::default();
        EntryOut::default().encode(&mut w);
        assert_eq!(w.0.len(), 128);
        let mut w = Writer::default();
        AttrOut::default().encode(&mut w);
        assert_eq!(w.0.len(), 104);
        let mut w = Writer::default();
        SetattrIn::default().encode(&mut w);
        assert_eq!(w.0.len(), header_size(op::SETATTR));
        let mut w = Writer::default();
        IoIn::default().encode(&mut w);
        assert_eq!(w.0.len(), header_size(op::READ));
        for o in [op::MKNOD, op::MKDIR, op::CREATE] {
            let mut w = Writer::default();
            MakeIn::default().encode(o, &mut w);
            assert_eq!(w.0.len(), header_size(o), "opcode {o}");
        }
        for o in [op::RENAME, op::RENAME2] {
            let mut w = Writer::default();
            RenameIn::default().encode(o, &mut w);
            assert_eq!(w.0.len(), header_size(o), "opcode {o}");
        }
        let mut w = Writer::default();
        StatfsOut::default().encode(&mut w);
        assert_eq!(w.0.len(), 80);
        let mut w = Writer::default();
        InitIn::default().encode(&mut w);
        assert_eq!(w.0.len(), header_size(op::INIT));
        let mut w = Writer::default();
        InitOut::default().encode(&mut w);
        assert_eq!(w.0.len(), 64);
        let mut w = Writer::default();
        OpenOut::default().encode(&mut w);
        assert_eq!(w.0.len(), OpenOut::SIZE);
    }

    #[test]
    fn structures_read_back_what_was_written() {
        let s = SetattrIn {
            valid: fattr::SIZE | fattr::MODE | fattr::MTIME,
            fh: 7,
            size: 1 << 40,
            atime: 3,
            mtime: 4,
            atimensec: 5,
            mtimensec: 6,
            mode: 0o100644,
            uid: 1000,
            gid: 100,
        };
        let mut w = Writer::default();
        s.encode(&mut w);
        assert_eq!(SetattrIn::decode(&w.0), Some(s));
        let i = InitOut {
            major: MAJOR,
            minor: MINOR,
            max_readahead: 1 << 20,
            flags: init::OVER_IO_URING | init::MAX_PAGES | init::INIT_EXT,
            max_background: 64,
            congestion_threshold: 48,
            max_write: 1 << 20,
            time_gran: 1,
            max_pages: 256,
        };
        let mut w = Writer::default();
        i.encode(&mut w);
        assert_eq!(InitOut::decode(&w.0), Some(i));
        let d = vec![
            Dirent {
                ino: 1,
                off: 1,
                typ: 4,
                name: b".".to_vec(),
            },
            Dirent {
                ino: 9,
                off: 2,
                typ: 8,
                name: b"a-longer-name".to_vec(),
            },
        ];
        let mut w = Writer::default();
        for e in &d {
            e.encode(&mut w);
        }
        assert_eq!(w.0.len(), Dirent::size(1) + Dirent::size(13));
        assert_eq!(Dirent::decode_all(&w.0), Some(d));
        // A short structure is refused, not read as zeros.
        assert_eq!(SetattrIn::decode(&w.0[..10]), None);
        assert_eq!(name(b"ab\0cd\0"), Some((&b"ab"[..], &b"cd\0"[..])));
        assert_eq!(name(b"ab"), None);
    }
}
