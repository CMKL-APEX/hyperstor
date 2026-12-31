//! The metadata protocol (D468): what a client's `FsCall` carries to a
//! metadata server, and its `FsReply` back, each in its frame's payload.
//!
//! A request names its filesystem and session, the caller's credentials
//! (which the server checks the mode bits against, as an NFS server
//! trusts a host's uids; 29-hsfs.md §32.6) and one operation. An answer
//! is an error number, or what the operation gives.
//!
//! ```text
//! request: u8 version (1), u128 filesystem, u64 session (0 to mount),
//!          u32 uid, u32 gid, u32 n, n × u32 groups, u16 operation, its fields
//! answer:  u8 version (1), i32 errno; if 0, u8 kind and its fields
//! ```
//!
//! Integers are little-endian, as `hyperstor-codec` writes them; names,
//! targets and values are length-prefixed bytes. Attributes are
//! [`Attr::encode`]'s, so fields appended to an inode later reach clients
//! that read them.

use crate::attr::{Attr, Kind, Time};
use crate::errno::{Errno, Result as FsResult};
use crate::idmap::SharedGroup;
use crate::info::FsInfo;
use crate::lock::{Lock, Owner, Want};
use crate::perm::Creds;
use crate::session::Written;
use crate::{DirEntry, RenameFlags, SetAttr, SetTime, XattrSet};
use hyperstor_codec::{Dec, DecodeError, Enc};

const V1: u8 = 1;
/// A request to a snapshot's view (D510): V1's, the snapshot's epoch
/// after the filesystem's id. Only those requests are sent so, so servers
/// from before snapshots refuse them and still take every other.
const V2: u8 = 2;
/// The most groups a request carries: Linux's `NGROUPS_MAX`.
pub const GROUPS_MAX: usize = 65536;
/// The most entries one `readdir` answers with.
pub const READDIR_MAX: u32 = 1024;

/// One operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// Begins a session on the filesystem (F7), read-only or not, and for
    /// a VM's kernel that checks permissions itself or not (D490).
    Mount {
        readonly: bool,
        checked: bool,
        /// A session of this host's to resume, 0 for a new one: its locks
        /// and opens carry on, its old client blocklisted first (D499).
        resume: u64,
    },
    /// [`Op::Mount`] with the VM's ids mapped into owner `owner`'s ranges
    /// (D590), and `groups` shared with it. An operation of its own, so
    /// that a server from before maps refuses it rather than mount with
    /// ids as they are.
    MountMapped {
        readonly: bool,
        checked: bool,
        resume: u64,
        owner: String,
        groups: Vec<SharedGroup>,
    },
    /// [`Op::Mount`] that says its ids pass as they are (D590), which a
    /// filesystem with `idmap=required` wants said.
    MountPassthrough {
        readonly: bool,
        checked: bool,
        resume: u64,
    },
    /// Keeps the session live for another time-to-live.
    Renew,
    /// Ends the session at once.
    Unmount,
    Getattr {
        ino: u64,
    },
    Access {
        ino: u64,
        mask: u16,
    },
    Lookup {
        parent: u64,
        name: Vec<u8>,
    },
    Mknod {
        parent: u64,
        name: Vec<u8>,
        kind: Kind,
        perm: u16,
        rdev: u64,
    },
    Create {
        parent: u64,
        name: Vec<u8>,
        perm: u16,
    },
    Mkdir {
        parent: u64,
        name: Vec<u8>,
        perm: u16,
    },
    Symlink {
        parent: u64,
        name: Vec<u8>,
        target: Vec<u8>,
    },
    Link {
        ino: u64,
        parent: u64,
        name: Vec<u8>,
    },
    Unlink {
        parent: u64,
        name: Vec<u8>,
    },
    Rmdir {
        parent: u64,
        name: Vec<u8>,
    },
    Rename {
        sparent: u64,
        sname: Vec<u8>,
        dparent: u64,
        dname: Vec<u8>,
        flags: RenameFlags,
    },
    Readdir {
        ino: u64,
        cursor: Option<Vec<u8>>,
        limit: u32,
    },
    Readlink {
        ino: u64,
    },
    Setattr {
        ino: u64,
        set: SetAttr,
    },
    Getxattr {
        ino: u64,
        name: Vec<u8>,
    },
    Listxattr {
        ino: u64,
    },
    Setxattr {
        ino: u64,
        name: Vec<u8>,
        value: Vec<u8>,
        how: XattrSet,
    },
    Removexattr {
        ino: u64,
        name: Vec<u8>,
    },
    /// Opens a file in the session (F11).
    Open {
        ino: u64,
        read: bool,
        write: bool,
    },
    /// Takes up again an open an earlier process of a mapped mount's
    /// answered (D594): unchecked if the session's record has the file
    /// open so, else a fresh open by the caller.
    Reopen {
        ino: u64,
        read: bool,
        write: bool,
    },
    /// Commits what was written through a writing open (F5): `fsync`, or
    /// the time limit.
    Commit {
        ino: u64,
        written: Written,
    },
    /// Closes an open, committing what it wrote.
    Close {
        ino: u64,
        writing: bool,
        written: Option<Written>,
        /// Whether it read, in a mapped mount, whose record counts those
        /// too (D594); None in any other, as servers from before take it.
        reads: Option<bool>,
    },
    /// Raises a file's high-water mark to cover byte `end`, through a
    /// writing open, before the first write past it (D483).
    Mark {
        ino: u64,
        end: u64,
    },
    /// The lock another owner holds that `lock` conflicts with
    /// (`F_GETLK`, F7). The owner's session is the request's.
    TestLock {
        ino: u64,
        lock: LockRequest,
    },
    /// Takes or lets go of a lock (`F_SETLK`, `flock`): `EAGAIN` while
    /// another owner's conflicts.
    SetLock {
        ino: u64,
        lock: LockRequest,
    },
    /// Lets go of every lock of an owner on a file, of one kind: at a
    /// process's close of it (`fcntl`) or an open's release (`flock`).
    Unlock {
        ino: u64,
        owner: u64,
        flock: bool,
    },
    /// The locks the session holds (D499: what a resumed mount had).
    HeldLocks,
    /// Punches a hole over `[off, off + len)`, the size kept (D483):
    /// answered once the range is cut at every primary. `EOPNOTSUPP`
    /// while a primary it would reach is older than
    /// [`hyperstor_proto::FS_PUNCH_VERSION`].
    Deallocate {
        ino: u64,
        off: u64,
        len: u64,
    },
    /// The filesystem's head epoch, the one its files are written under
    /// (D508), once a pending snapshot is ended: what a write refused
    /// `Snapshotted` asks. Answered [`Answer::Epoch`].
    Head,
    /// The epoch of snapshot `name` (D510), for a mount of it to name in
    /// its requests: answered [`Answer::Epoch`], `ENOENT` if none.
    Snapshot {
        name: Vec<u8>,
    },
    /// [`Op::Head`] with the epochs reads skip (D523): answered
    /// [`Answer::Head`]; `EBUSY` while a rollback runs. Servers from
    /// before refuse it, and mounts then ask [`Op::Head`].
    Skipped,
    /// The filesystem's record as stored, answered [`Answer::Info`]: a
    /// clone's mounts ask it at each renewal, and read their own branch
    /// alone once it is flattened (D532, D533). Servers from before
    /// refuse it.
    Info,
    /// The filesystem's children, every depth (D537): those of its tenant
    /// and project named below it, answered [`Answer::Children`]. A VM's
    /// device serves them with it (D551). Servers from before refuse it.
    Children,
    /// What `df` shows (D561), answered [`Answer::Statfs`]. Servers from
    /// before refuse it, and mounts then answer a nominal petabyte.
    Statfs,
}

/// A lock call's own part; its session is the request's.
pub type LockRequest = crate::lock::Request;

impl Op {
    /// Whether it changes the filesystem: what a read-only session is
    /// refused (`EROFS`). An open for writing is refused by the open
    /// itself, and a commit or close needs one.
    pub fn changes(&self) -> bool {
        matches!(
            self,
            Op::Mknod { .. }
                | Op::Create { .. }
                | Op::Mkdir { .. }
                | Op::Symlink { .. }
                | Op::Link { .. }
                | Op::Unlink { .. }
                | Op::Rmdir { .. }
                | Op::Rename { .. }
                | Op::Setattr { .. }
                | Op::Deallocate { .. }
                | Op::Setxattr { .. }
                | Op::Removexattr { .. }
        )
    }

    /// Its name, for logs.
    pub fn name(&self) -> &'static str {
        match self {
            Op::Mount { .. } => "mount",
            Op::MountMapped { .. } => "mount_mapped",
            Op::MountPassthrough { .. } => "mount_passthrough",
            Op::Reopen { .. } => "reopen",
            Op::Renew => "renew",
            Op::Unmount => "unmount",
            Op::Getattr { .. } => "getattr",
            Op::Access { .. } => "access",
            Op::Lookup { .. } => "lookup",
            Op::Mknod { .. } => "mknod",
            Op::Create { .. } => "create",
            Op::Mkdir { .. } => "mkdir",
            Op::Symlink { .. } => "symlink",
            Op::Link { .. } => "link",
            Op::Unlink { .. } => "unlink",
            Op::Rmdir { .. } => "rmdir",
            Op::Rename { .. } => "rename",
            Op::Readdir { .. } => "readdir",
            Op::Readlink { .. } => "readlink",
            Op::Setattr { .. } => "setattr",
            Op::Getxattr { .. } => "getxattr",
            Op::Listxattr { .. } => "listxattr",
            Op::Setxattr { .. } => "setxattr",
            Op::Removexattr { .. } => "removexattr",
            Op::Open { .. } => "open",
            Op::Commit { .. } => "commit",
            Op::Close { .. } => "close",
            Op::Mark { .. } => "mark",
            Op::TestLock { .. } => "test_lock",
            Op::SetLock { .. } => "set_lock",
            Op::Unlock { .. } => "unlock",
            Op::HeldLocks => "held_locks",
            Op::Deallocate { .. } => "deallocate",
            Op::Head => "head",
            Op::Snapshot { .. } => "snapshot",
            Op::Skipped => "skipped",
            Op::Info => "info",
            Op::Children => "children",
            Op::Statfs => "statfs",
        }
    }
}

/// A call: who asks what of which filesystem, in which session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub fs: u128,
    /// The epoch of the snapshot whose view it reads (D510); none for the
    /// filesystem as it is.
    pub snapshot: Option<u64>,
    /// 0 for [`Op::Mount`].
    pub session: u64,
    pub creds: Creds,
    pub op: Op,
}

/// What an operation gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// A session begun: its id, when it ends unless renewed, how often to
    /// renew it, the filesystem's record and its root's attributes, and a
    /// capability for its data, sealed (D363; empty while the server holds
    /// no sealing key).
    Mounted {
        session: u64,
        expires_ms: u64,
        ttl_ms: u64,
        info: FsInfo,
        root: Attr,
        capability: Vec<u8>,
        /// A clone's read-only capabilities for the branches it reads
        /// through, in its chain's order (D530); none otherwise, and then
        /// not sent, so the answer is as before.
        through: Vec<Vec<u8>>,
    },
    /// A session renewed, with its capabilities renewed too.
    Renewed {
        expires_ms: u64,
        capability: Vec<u8>,
        through: Vec<Vec<u8>>,
    },
    Done,
    Attr(Attr),
    Entry(u64, Attr),
    /// A directory's entries, and whether it has more.
    Entries(Vec<DirEntry>, bool),
    Bytes(Vec<u8>),
    Names(Vec<Vec<u8>>),
    /// A conflicting lock, or none.
    Lock(Option<Lock>),
    /// Locks, by file.
    Locks(Vec<(u64, Lock)>),
    /// The head epoch (D508), or a snapshot's.
    Epoch(u64),
    /// The head epoch and the epochs reads skip, both ends included
    /// (D523).
    Head {
        epoch: u64,
        skipped: Vec<(u64, u64)>,
    },
    /// The filesystem's record.
    Info(FsInfo),
    /// Its children: each one's id and its name below the filesystem
    /// (`a`, `a/b`), parents first.
    Children(Vec<(u128, String)>),
    /// What `df` shows (D561): the filesystem's `referenced` bytes and
    /// what is left before its nearest limit, as the leader last worked
    /// them out (none if nothing known limits it), and its inodes (none if
    /// they aren't counted, D557).
    Statfs {
        referenced: u64,
        avail: Option<u64>,
        files: Option<u64>,
    },
}

fn want_code(w: Want) -> u8 {
    match w {
        Want::Read => 0,
        Want::Write => 1,
        Want::Unlock => 2,
    }
}

fn get_want(d: &mut Dec) -> Result<Want, DecodeError> {
    Ok(match d.u8()? {
        0 => Want::Read,
        1 => Want::Write,
        2 => Want::Unlock,
        v => {
            return Err(DecodeError::Invalid {
                field: "lock type",
                value: v as u64,
            });
        }
    })
}

fn lock_request(e: &mut Enc, l: &LockRequest) {
    e.u64(l.owner.owner)
        .bool(l.flock)
        .u8(want_code(l.want))
        .u64(l.start)
        .u64(l.end)
        .u32(l.pid);
}

fn get_lock_request(d: &mut Dec, session: u64) -> Result<LockRequest, DecodeError> {
    Ok(LockRequest {
        owner: Owner {
            session,
            owner: d.u64()?,
        },
        flock: d.bool()?,
        want: get_want(d)?,
        start: d.u64()?,
        end: d.u64()?,
        pid: d.u32()?,
    })
}

fn lock(e: &mut Enc, l: &Lock) {
    e.u64(l.owner.session)
        .u64(l.owner.owner)
        .bool(l.flock)
        .bool(l.write)
        .u64(l.start)
        .u64(l.end)
        .u32(l.pid);
}

fn get_lock(d: &mut Dec) -> Result<Lock, DecodeError> {
    Ok(Lock {
        owner: Owner {
            session: d.u64()?,
            owner: d.u64()?,
        },
        flock: d.bool()?,
        write: d.bool()?,
        start: d.u64()?,
        end: d.u64()?,
        pid: d.u32()?,
    })
}

fn kind_of(b: u8) -> Result<Kind, DecodeError> {
    Kind::decode(b).ok_or(DecodeError::Invalid {
        field: "file kind",
        value: b as u64,
    })
}

fn time(e: &mut Enc, t: Time) {
    e.u64(t.sec as u64).u32(t.nsec);
}

fn get_time(d: &mut Dec) -> Result<Time, DecodeError> {
    Ok(Time {
        sec: d.u64()? as i64,
        nsec: d.u32()?,
    })
}

fn set_time(e: &mut Enc, t: &Option<SetTime>) {
    match t {
        None => e.u8(0),
        Some(SetTime::Now) => e.u8(1),
        Some(SetTime::At(t)) => {
            e.u8(2);
            time(e, *t);
            e
        }
    };
}

fn get_set_time(d: &mut Dec) -> Result<Option<SetTime>, DecodeError> {
    Ok(match d.u8()? {
        0 => None,
        1 => Some(SetTime::Now),
        2 => Some(SetTime::At(get_time(d)?)),
        v => {
            return Err(DecodeError::Invalid {
                field: "time to set",
                value: v as u64,
            });
        }
    })
}

fn opt<T: Copy>(e: &mut Enc, v: Option<T>, f: impl FnOnce(&mut Enc, T)) {
    match v {
        Some(v) => {
            e.bool(true);
            f(e, v);
        }
        None => {
            e.bool(false);
        }
    }
}

fn written(e: &mut Enc, w: &Written) {
    e.u64(w.end).u64(w.version);
    time(e, w.mtime);
}

fn get_written(d: &mut Dec) -> Result<Written, DecodeError> {
    Ok(Written {
        end: d.u64()?,
        version: d.u64()?,
        mtime: get_time(d)?,
    })
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        match self.snapshot {
            None => e.u8(V1).u128(self.fs),
            Some(s) => e.u8(V2).u128(self.fs).u64(s),
        };
        e.u64(self.session)
            .u32(self.creds.uid)
            .u32(self.creds.gid)
            .seq(&self.creds.groups, |e, g| {
                e.u32(*g);
            });
        match &self.op {
            Op::Mount {
                readonly,
                checked,
                resume,
            } => e.u16(1).bool(*readonly).bool(*checked).u64(*resume),
            Op::Renew => e.u16(2),
            Op::Unmount => e.u16(3),
            Op::Getattr { ino } => e.u16(4).u64(*ino),
            Op::Access { ino, mask } => e.u16(5).u64(*ino).u16(*mask),
            Op::Lookup { parent, name } => e.u16(6).u64(*parent).bytes(name),
            Op::Mknod {
                parent,
                name,
                kind,
                perm,
                rdev,
            } => e
                .u16(7)
                .u64(*parent)
                .bytes(name)
                .u8(*kind as u8)
                .u16(*perm)
                .u64(*rdev),
            Op::Create { parent, name, perm } => e.u16(8).u64(*parent).bytes(name).u16(*perm),
            Op::Mkdir { parent, name, perm } => e.u16(9).u64(*parent).bytes(name).u16(*perm),
            Op::Symlink {
                parent,
                name,
                target,
            } => e.u16(10).u64(*parent).bytes(name).bytes(target),
            Op::Link { ino, parent, name } => e.u16(11).u64(*ino).u64(*parent).bytes(name),
            Op::Unlink { parent, name } => e.u16(12).u64(*parent).bytes(name),
            Op::Rmdir { parent, name } => e.u16(13).u64(*parent).bytes(name),
            Op::Rename {
                sparent,
                sname,
                dparent,
                dname,
                flags,
            } => e
                .u16(14)
                .u64(*sparent)
                .bytes(sname)
                .u64(*dparent)
                .bytes(dname)
                .bool(flags.no_replace)
                .bool(flags.exchange),
            Op::Readdir { ino, cursor, limit } => {
                e.u16(15).u64(*ino);
                match cursor {
                    Some(c) => e.bool(true).bytes(c),
                    None => e.bool(false),
                };
                e.u32(*limit)
            }
            Op::Readlink { ino } => e.u16(16).u64(*ino),
            Op::Setattr { ino, set } => {
                e.u16(17).u64(*ino);
                opt(&mut e, set.mode, |e, v| {
                    e.u16(v);
                });
                opt(&mut e, set.uid, |e, v| {
                    e.u32(v);
                });
                opt(&mut e, set.gid, |e, v| {
                    e.u32(v);
                });
                opt(&mut e, set.size, |e, v| {
                    e.u64(v);
                });
                set_time(&mut e, &set.atime);
                set_time(&mut e, &set.mtime);
                &mut e
            }
            Op::Getxattr { ino, name } => e.u16(18).u64(*ino).bytes(name),
            Op::Listxattr { ino } => e.u16(19).u64(*ino),
            Op::Setxattr {
                ino,
                name,
                value,
                how,
            } => e.u16(20).u64(*ino).bytes(name).bytes(value).u8(match how {
                XattrSet::Either => 0,
                XattrSet::Create => 1,
                XattrSet::Replace => 2,
            }),
            Op::Removexattr { ino, name } => e.u16(21).u64(*ino).bytes(name),
            Op::Open { ino, read, write } => e.u16(22).u64(*ino).bool(*read).bool(*write),
            Op::Commit { ino, written: w } => {
                e.u16(23).u64(*ino);
                written(&mut e, w);
                &mut e
            }
            Op::Mark { ino, end } => e.u16(25).u64(*ino).u64(*end),
            Op::TestLock { ino, lock } => {
                e.u16(26).u64(*ino);
                lock_request(&mut e, lock);
                &mut e
            }
            Op::SetLock { ino, lock } => {
                e.u16(27).u64(*ino);
                lock_request(&mut e, lock);
                &mut e
            }
            Op::Unlock { ino, owner, flock } => e.u16(28).u64(*ino).u64(*owner).bool(*flock),
            Op::HeldLocks => e.u16(29),
            Op::Deallocate { ino, off, len } => e.u16(30).u64(*ino).u64(*off).u64(*len),
            Op::Head => e.u16(31),
            Op::Snapshot { name } => e.u16(32).bytes(name),
            Op::Skipped => e.u16(33),
            Op::Info => e.u16(34),
            Op::Children => e.u16(35),
            Op::Statfs => e.u16(36),
            Op::MountMapped {
                readonly,
                checked,
                resume,
                owner,
                groups,
            } => e
                .u16(37)
                .bool(*readonly)
                .bool(*checked)
                .u64(*resume)
                .str(owner)
                .seq(groups, |e, g| {
                    e.u32(g.guest).u32(g.stored);
                }),
            Op::Reopen { ino, read, write } => e.u16(38).u64(*ino).bool(*read).bool(*write),
            Op::MountPassthrough {
                readonly,
                checked,
                resume,
            } => e.u16(40).bool(*readonly).bool(*checked).u64(*resume),
            Op::Close {
                ino,
                writing,
                written: w,
                reads,
            } => {
                match reads {
                    None => e.u16(24),
                    Some(r) => e.u16(39).bool(*r),
                };
                e.u64(*ino).bool(*writing);
                match w {
                    Some(w) => {
                        e.bool(true);
                        written(&mut e, w);
                    }
                    None => {
                        e.bool(false);
                    }
                }
                &mut e
            }
        };
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Request, DecodeError> {
        let mut d = Dec::new(b);
        let v = d.u8()?;
        if v != V1 && v != V2 {
            return Err(DecodeError::Invalid {
                field: "metadata request version",
                value: v as u64,
            });
        }
        let fs = d.u128()?;
        let snapshot = if v == V2 { Some(d.u64()?) } else { None };
        let session = d.u64()?;
        let uid = d.u32()?;
        let gid = d.u32()?;
        let groups = d.seq(4, |d| d.u32())?;
        if groups.len() > GROUPS_MAX {
            return Err(DecodeError::Invalid {
                field: "groups",
                value: groups.len() as u64,
            });
        }
        let creds = Creds {
            uid,
            gid,
            groups,
            checked: false,
            map: None,
        };
        let name = |d: &mut Dec| d.bytes().map(<[u8]>::to_vec);
        let op = match d.u16()? {
            1 => Op::Mount {
                readonly: d.bool()?,
                // Absent from clients before D490, and D499.
                checked: d.remaining() > 0 && d.bool()?,
                resume: if d.remaining() > 0 { d.u64()? } else { 0 },
            },
            2 => Op::Renew,
            3 => Op::Unmount,
            4 => Op::Getattr { ino: d.u64()? },
            5 => Op::Access {
                ino: d.u64()?,
                mask: d.u16()?,
            },
            6 => Op::Lookup {
                parent: d.u64()?,
                name: name(&mut d)?,
            },
            7 => Op::Mknod {
                parent: d.u64()?,
                name: name(&mut d)?,
                kind: kind_of(d.u8()?)?,
                perm: d.u16()?,
                rdev: d.u64()?,
            },
            8 => Op::Create {
                parent: d.u64()?,
                name: name(&mut d)?,
                perm: d.u16()?,
            },
            9 => Op::Mkdir {
                parent: d.u64()?,
                name: name(&mut d)?,
                perm: d.u16()?,
            },
            10 => Op::Symlink {
                parent: d.u64()?,
                name: name(&mut d)?,
                target: name(&mut d)?,
            },
            11 => Op::Link {
                ino: d.u64()?,
                parent: d.u64()?,
                name: name(&mut d)?,
            },
            12 => Op::Unlink {
                parent: d.u64()?,
                name: name(&mut d)?,
            },
            13 => Op::Rmdir {
                parent: d.u64()?,
                name: name(&mut d)?,
            },
            14 => Op::Rename {
                sparent: d.u64()?,
                sname: name(&mut d)?,
                dparent: d.u64()?,
                dname: name(&mut d)?,
                flags: RenameFlags {
                    no_replace: d.bool()?,
                    exchange: d.bool()?,
                },
            },
            15 => Op::Readdir {
                ino: d.u64()?,
                cursor: if d.bool()? { Some(name(&mut d)?) } else { None },
                limit: d.u32()?,
            },
            16 => Op::Readlink { ino: d.u64()? },
            17 => {
                let ino = d.u64()?;
                let mode = if d.bool()? { Some(d.u16()?) } else { None };
                let uid = if d.bool()? { Some(d.u32()?) } else { None };
                let gid = if d.bool()? { Some(d.u32()?) } else { None };
                let size = if d.bool()? { Some(d.u64()?) } else { None };
                let atime = get_set_time(&mut d)?;
                let mtime = get_set_time(&mut d)?;
                Op::Setattr {
                    ino,
                    set: SetAttr {
                        mode,
                        uid,
                        gid,
                        size,
                        atime,
                        mtime,
                    },
                }
            }
            18 => Op::Getxattr {
                ino: d.u64()?,
                name: name(&mut d)?,
            },
            19 => Op::Listxattr { ino: d.u64()? },
            20 => Op::Setxattr {
                ino: d.u64()?,
                name: name(&mut d)?,
                value: name(&mut d)?,
                how: match d.u8()? {
                    0 => XattrSet::Either,
                    1 => XattrSet::Create,
                    2 => XattrSet::Replace,
                    v => {
                        return Err(DecodeError::Invalid {
                            field: "setxattr flags",
                            value: v as u64,
                        });
                    }
                },
            },
            21 => Op::Removexattr {
                ino: d.u64()?,
                name: name(&mut d)?,
            },
            22 => Op::Open {
                ino: d.u64()?,
                read: d.bool()?,
                write: d.bool()?,
            },
            23 => Op::Commit {
                ino: d.u64()?,
                written: get_written(&mut d)?,
            },
            op @ (24 | 39) => {
                let reads = if op == 39 { Some(d.bool()?) } else { None };
                Op::Close {
                    ino: d.u64()?,
                    writing: d.bool()?,
                    written: if d.bool()? {
                        Some(get_written(&mut d)?)
                    } else {
                        None
                    },
                    reads,
                }
            }
            38 => Op::Reopen {
                ino: d.u64()?,
                read: d.bool()?,
                write: d.bool()?,
            },
            40 => Op::MountPassthrough {
                readonly: d.bool()?,
                checked: d.bool()?,
                resume: d.u64()?,
            },
            25 => Op::Mark {
                ino: d.u64()?,
                end: d.u64()?,
            },
            26 => Op::TestLock {
                ino: d.u64()?,
                lock: get_lock_request(&mut d, session)?,
            },
            27 => Op::SetLock {
                ino: d.u64()?,
                lock: get_lock_request(&mut d, session)?,
            },
            28 => Op::Unlock {
                ino: d.u64()?,
                owner: d.u64()?,
                flock: d.bool()?,
            },
            29 => Op::HeldLocks,
            30 => Op::Deallocate {
                ino: d.u64()?,
                off: d.u64()?,
                len: d.u64()?,
            },
            31 => Op::Head,
            32 => Op::Snapshot {
                name: name(&mut d)?,
            },
            33 => Op::Skipped,
            34 => Op::Info,
            35 => Op::Children,
            36 => Op::Statfs,
            37 => Op::MountMapped {
                readonly: d.bool()?,
                checked: d.bool()?,
                resume: d.u64()?,
                owner: d.str()?.to_string(),
                groups: d.seq(8, |d| {
                    Ok(SharedGroup {
                        guest: d.u32()?,
                        stored: d.u32()?,
                    })
                })?,
            },
            v => {
                return Err(DecodeError::Invalid {
                    field: "metadata operation",
                    value: v as u64,
                });
            }
        };
        d.finish()?;
        Ok(Request {
            fs,
            snapshot,
            session,
            creds,
            op,
        })
    }
}

/// An answer's encoding.
pub fn encode_answer(a: &FsResult<Answer>) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(V1);
    let a = match a {
        Ok(a) => {
            e.u32(0);
            a
        }
        Err(crate::FsError::Errno(n)) => {
            e.u32(n.code() as u32);
            return e.into_vec();
        }
        // A write to a snapshot's view (D510).
        Err(crate::FsError::Kv(hyperstor_kv::KvError::ReadOnly)) => {
            e.u32(Errno::RoFs.code() as u32);
            return e.into_vec();
        }
        Err(crate::FsError::Kv(_)) => {
            e.u32(Errno::Io.code() as u32);
            return e.into_vec();
        }
    };
    match a {
        Answer::Mounted {
            session,
            expires_ms,
            ttl_ms,
            info,
            root,
            capability,
            through,
        } => e
            .u8(1)
            .u64(*session)
            .u64(*expires_ms)
            .u64(*ttl_ms)
            .bytes(&info.encode())
            .bytes(&root.encode())
            .bytes(capability)
            .raw(&through_tail(through)),
        Answer::Renewed {
            expires_ms,
            capability,
            through,
        } => e
            .u8(2)
            .u64(*expires_ms)
            .bytes(capability)
            .raw(&through_tail(through)),
        Answer::Done => e.u8(3),
        Answer::Attr(a) => e.u8(4).bytes(&a.encode()),
        Answer::Entry(ino, a) => e.u8(5).u64(*ino).bytes(&a.encode()),
        Answer::Entries(entries, more) => e
            .u8(6)
            .seq(entries, |e, x| {
                e.bytes(&x.name)
                    .u64(x.ino)
                    .u8(x.kind as u8)
                    .bytes(&x.cursor);
            })
            .bool(*more),
        Answer::Bytes(b) => e.u8(7).bytes(b),
        Answer::Names(n) => e.u8(8).seq(n, |e, n| {
            e.bytes(n);
        }),
        Answer::Lock(None) => e.u8(9).bool(false),
        Answer::Lock(Some(l)) => {
            e.u8(9).bool(true);
            lock(&mut e, l);
            &mut e
        }
        Answer::Locks(ls) => e.u8(10).seq(ls, |e, (ino, l)| {
            e.u64(*ino);
            lock(e, l);
        }),
        Answer::Epoch(epoch) => e.u8(11).u64(*epoch),
        Answer::Head { epoch, skipped } => e.u8(12).u64(*epoch).seq(skipped, |e, (lo, hi)| {
            e.u64(*lo).u64(*hi);
        }),
        Answer::Info(info) => e.u8(13).bytes(&info.encode()),
        Answer::Children(c) => e.u8(14).seq(c, |e, (id, name)| {
            e.u128(*id).str(name);
        }),
        Answer::Statfs {
            referenced,
            avail,
            files,
        } => {
            e.u8(15).u64(*referenced);
            for v in [avail, files] {
                match v {
                    Some(n) => e.bool(true).u64(*n),
                    None => e.bool(false),
                };
            }
            &mut e
        }
    };
    e.into_vec()
}

/// An answer's decoding: the operation's error, or what it gives.
/// A clone's capabilities through its chain, at an answer's end: nothing
/// when there are none (D530).
fn through_tail(through: &[Vec<u8>]) -> Vec<u8> {
    let mut e = Enc::new();
    if !through.is_empty() {
        e.seq(through, |e, c| {
            e.bytes(c);
        });
    }
    e.into_vec()
}

fn through_of(d: &mut Dec<'_>) -> Result<Vec<Vec<u8>>, DecodeError> {
    if d.remaining() == 0 {
        return Ok(Vec::new());
    }
    d.seq(4, |d| Ok(d.bytes()?.to_vec()))
}

pub fn decode_answer(b: &[u8]) -> Result<std::result::Result<Answer, Errno>, DecodeError> {
    let mut d = Dec::new(b);
    let v = d.u8()?;
    if v != V1 {
        return Err(DecodeError::Invalid {
            field: "metadata answer version",
            value: v as u64,
        });
    }
    let code = d.u32()? as i32;
    if code != 0 {
        d.finish()?;
        return Ok(Err(Errno::from_code(code)));
    }
    let corrupt = |e: crate::FsError| DecodeError::Invalid {
        field: match e {
            crate::FsError::Kv(_) => "record",
            crate::FsError::Errno(_) => "errno",
        },
        value: 0,
    };
    let a = match d.u8()? {
        1 => Answer::Mounted {
            session: d.u64()?,
            expires_ms: d.u64()?,
            ttl_ms: d.u64()?,
            info: FsInfo::decode(d.bytes()?).map_err(corrupt)?,
            root: Attr::decode(d.bytes()?).map_err(corrupt)?,
            capability: d.bytes()?.to_vec(),
            through: through_of(&mut d)?,
        },
        2 => Answer::Renewed {
            expires_ms: d.u64()?,
            capability: d.bytes()?.to_vec(),
            through: through_of(&mut d)?,
        },
        3 => Answer::Done,
        4 => Answer::Attr(Attr::decode(d.bytes()?).map_err(corrupt)?),
        5 => {
            let ino = d.u64()?;
            Answer::Entry(ino, Attr::decode(d.bytes()?).map_err(corrupt)?)
        }
        6 => {
            let entries = d.seq(14, |d| {
                Ok(DirEntry {
                    name: d.bytes()?.to_vec(),
                    ino: d.u64()?,
                    kind: kind_of(d.u8()?)?,
                    cursor: d.bytes()?.to_vec(),
                })
            })?;
            Answer::Entries(entries, d.bool()?)
        }
        7 => Answer::Bytes(d.bytes()?.to_vec()),
        8 => Answer::Names(d.seq(4, |d| Ok(d.bytes()?.to_vec()))?),
        9 => Answer::Lock(match d.bool()? {
            true => Some(get_lock(&mut d)?),
            false => None,
        }),
        10 => Answer::Locks(d.seq(46, |d| Ok((d.u64()?, get_lock(d)?)))?),
        11 => Answer::Epoch(d.u64()?),
        12 => Answer::Head {
            epoch: d.u64()?,
            skipped: d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?,
        },
        13 => Answer::Info(FsInfo::decode(d.bytes()?).map_err(corrupt)?),
        14 => Answer::Children(d.seq(20, |d| Ok((d.u128()?, d.str()?.to_string())))?),
        15 => {
            let referenced = d.u64()?;
            let mut opt = || -> Result<Option<u64>, DecodeError> {
                Ok(if d.bool()? { Some(d.u64()?) } else { None })
            };
            let avail = opt()?;
            let files = opt()?;
            Answer::Statfs {
                referenced,
                avail,
                files,
            }
        }
        v => {
            return Err(DecodeError::Invalid {
                field: "metadata answer",
                value: v as u64,
            });
        }
    };
    d.finish()?;
    Ok(Ok(a))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attr::Layout;

    fn every_op() -> Vec<Op> {
        let n = || b"name".to_vec();
        let w = Written {
            end: 8192,
            version: 3,
            mtime: Time { sec: 5, nsec: 6 },
        };
        vec![
            Op::Mount {
                readonly: true,
                checked: false,
                resume: 0,
            },
            Op::Mount {
                readonly: false,
                checked: true,
                resume: 0x5e55,
            },
            Op::MountMapped {
                readonly: false,
                checked: true,
                resume: 0x5e55,
                owner: "alice".into(),
                groups: vec![SharedGroup {
                    guest: 70_000,
                    stored: 500,
                }],
            },
            Op::Renew,
            Op::Unmount,
            Op::Getattr { ino: 7 },
            Op::Access { ino: 7, mask: 5 },
            Op::Lookup {
                parent: 1,
                name: n(),
            },
            Op::Mknod {
                parent: 1,
                name: n(),
                kind: Kind::Char,
                perm: 0o600,
                rdev: 0x0103,
            },
            Op::Create {
                parent: 1,
                name: n(),
                perm: 0o644,
            },
            Op::Mkdir {
                parent: 1,
                name: n(),
                perm: 0o755,
            },
            Op::Symlink {
                parent: 1,
                name: n(),
                target: b"../t".to_vec(),
            },
            Op::Link {
                ino: 9,
                parent: 1,
                name: n(),
            },
            Op::Unlink {
                parent: 1,
                name: n(),
            },
            Op::Rmdir {
                parent: 1,
                name: n(),
            },
            Op::Rename {
                sparent: 1,
                sname: n(),
                dparent: 2,
                dname: b"other".to_vec(),
                flags: RenameFlags {
                    no_replace: true,
                    exchange: false,
                },
            },
            Op::Readdir {
                ino: 1,
                cursor: None,
                limit: 10,
            },
            Op::Readdir {
                ino: 1,
                cursor: Some(vec![1, 2]),
                limit: 10,
            },
            Op::Readlink { ino: 4 },
            Op::Setattr {
                ino: 4,
                set: SetAttr {
                    mode: Some(0o640),
                    uid: None,
                    gid: Some(7),
                    size: Some(0),
                    atime: Some(SetTime::Now),
                    mtime: Some(SetTime::At(Time { sec: 9, nsec: 1 })),
                },
            },
            Op::Getxattr {
                ino: 4,
                name: b"user.a".to_vec(),
            },
            Op::Listxattr { ino: 4 },
            Op::Setxattr {
                ino: 4,
                name: b"user.a".to_vec(),
                value: vec![0; 3],
                how: XattrSet::Replace,
            },
            Op::Removexattr {
                ino: 4,
                name: b"user.a".to_vec(),
            },
            Op::Open {
                ino: 4,
                read: true,
                write: true,
            },
            Op::Commit { ino: 4, written: w },
            Op::Close {
                ino: 4,
                writing: true,
                written: Some(w),
                reads: None,
            },
            Op::Close {
                ino: 4,
                writing: true,
                written: None,
                reads: Some(true),
            },
            Op::Reopen {
                ino: 4,
                read: true,
                write: false,
            },
            Op::MountPassthrough {
                readonly: true,
                checked: true,
                resume: 9,
            },
            Op::Close {
                ino: 4,
                writing: false,
                written: None,
                reads: None,
            },
            Op::Mark {
                ino: 4,
                end: 1 << 40,
            },
            Op::TestLock {
                ino: 4,
                lock: LockRequest {
                    owner: Owner {
                        session: 77,
                        owner: 3,
                    },
                    flock: false,
                    want: Want::Write,
                    start: 10,
                    end: crate::lock::EOF,
                    pid: 42,
                },
            },
            Op::SetLock {
                ino: 4,
                lock: LockRequest {
                    owner: Owner {
                        session: 77,
                        owner: 3,
                    },
                    flock: true,
                    want: Want::Unlock,
                    start: 0,
                    end: crate::lock::EOF,
                    pid: 0,
                },
            },
            Op::Unlock {
                ino: 4,
                owner: 3,
                flock: true,
            },
            Op::HeldLocks,
            Op::Deallocate {
                ino: 5,
                off: 4096,
                len: 1 << 20,
            },
            Op::Head,
            Op::Snapshot {
                name: b"monday".to_vec(),
            },
            Op::Skipped,
            Op::Info,
            Op::Children,
            Op::Statfs,
        ]
    }

    #[test]
    fn requests_round_trip() {
        for op in every_op() {
            let r = Request {
                fs: 0xfeed << 64 | 9,
                snapshot: (op != Op::Renew).then_some(5),
                session: 77,
                creds: Creds {
                    uid: 1000,
                    gid: 100,
                    groups: vec![4, 27],
                    checked: false,
                    map: None,
                },
                op,
            };
            assert_eq!(Request::decode(&r.encode()).unwrap(), r, "{}", r.op.name());
        }
        // Damaged: refused, not misread.
        let mut b = Request {
            fs: 1,
            snapshot: None,
            session: 0,
            creds: Creds::root(),
            op: Op::Renew,
        }
        .encode();
        b.push(0);
        assert!(Request::decode(&b).is_err());
        b.pop();
        let n = b.len();
        b[n - 1] = 99;
        assert!(Request::decode(&b).is_err());
    }

    #[test]
    fn answers_round_trip() {
        let at = Time { sec: 3, nsec: 4 };
        let attr = Attr::new(Kind::Dir, 0o755, 1, 2, at);
        let info = FsInfo {
            id: 5,
            name: "fs".into(),
            tenant: 1,
            project: 2,
            lineage: 9,
            created_ms: 10,
            layout: Layout {
                pool: 1,
                chunk: 4 << 20,
                stripe: 4,
            },
            clone: None,
        };
        let answers = vec![
            Answer::Mounted {
                session: 3,
                expires_ms: 4,
                ttl_ms: 30_000,
                info: info.clone(),
                root: attr.clone(),
                capability: vec![1; 40],
                through: Vec::new(),
            },
            Answer::Mounted {
                session: 3,
                expires_ms: 4,
                ttl_ms: 30_000,
                info,
                root: attr.clone(),
                capability: vec![1; 40],
                through: vec![vec![2; 40], vec![3; 40]],
            },
            Answer::Renewed {
                expires_ms: 9,
                capability: Vec::new(),
                through: Vec::new(),
            },
            Answer::Renewed {
                expires_ms: 9,
                capability: vec![1; 4],
                through: vec![vec![2; 4]],
            },
            Answer::Epoch(12),
            Answer::Head {
                epoch: 13,
                skipped: vec![(4, 6), (9, 9)],
            },
            Answer::Info(crate::FsInfo {
                id: 3,
                name: "c".into(),
                tenant: 1,
                project: 0,
                lineage: 9,
                created_ms: 0,
                layout: crate::attr::Layout {
                    pool: 1,
                    chunk: 8192,
                    stripe: 1,
                },
                clone: None,
            }),
            Answer::Children(vec![(7, "a".into()), (8, "a/b".into())]),
            Answer::Statfs {
                referenced: 1 << 30,
                avail: Some(5),
                files: None,
            },
            Answer::Statfs {
                referenced: 0,
                avail: None,
                files: Some(3),
            },
            Answer::Done,
            Answer::Attr(attr.clone()),
            Answer::Entry(12, attr),
            Answer::Entries(
                vec![DirEntry {
                    name: b"a".to_vec(),
                    ino: 3,
                    kind: Kind::Symlink,
                    cursor: vec![9, 9],
                }],
                true,
            ),
            Answer::Bytes(b"target".to_vec()),
            Answer::Names(vec![b"user.a".to_vec(), b"user.b".to_vec()]),
            Answer::Lock(None),
            Answer::Lock(Some(Lock {
                owner: Owner {
                    session: 5,
                    owner: 6,
                },
                flock: false,
                write: true,
                start: 0,
                end: 99,
                pid: 0,
            })),
            Answer::Locks(vec![(
                9,
                Lock {
                    owner: Owner {
                        session: 5,
                        owner: 6,
                    },
                    flock: true,
                    write: false,
                    start: 0,
                    end: crate::lock::EOF,
                    pid: 31,
                },
            )]),
        ];
        for a in answers {
            assert_eq!(
                decode_answer(&encode_answer(&Ok(a.clone()))).unwrap(),
                Ok(a)
            );
        }
        for n in [Errno::NoEnt, Errno::Stale, Errno::RoFs, Errno::Acces] {
            assert_eq!(
                decode_answer(&encode_answer(&Err(n.into()))).unwrap(),
                Err(n)
            );
        }
        // The store's failures reach a client as EIO.
        let kv = crate::FsError::Kv(hyperstor_kv::KvError::Corrupt("x".into()));
        assert_eq!(
            decode_answer(&encode_answer(&Err(kv))).unwrap(),
            Err(Errno::Io)
        );
        assert_eq!(Errno::from_code(9999), Errno::Io);
    }
}
