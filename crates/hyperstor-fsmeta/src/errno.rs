//! The errors an operation answers with: POSIX error numbers, or the
//! store's.

use hyperstor_codec::DecodeError;
use hyperstor_kv::KvError;
use thiserror::Error;

/// A POSIX error, numbered as Linux numbers it, so a FUSE or virtio-fs
/// reply carries it as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum Errno {
    /// Not the owner, or not allowed on this kind of file.
    Perm = 1,
    NoEnt = 2,
    /// The store or the metadata server failed (an answer over the wire).
    Io = 5,
    /// An extended attribute's value is too large.
    TooBig = 7,
    /// Not open for writing.
    BadF = 9,
    /// An earlier truncate's cut isn't done: its fences first (D483).
    Again = 11,
    /// The mode bits deny it.
    Acces = 13,
    Exist = 17,
    /// Past the largest offset a file may have.
    FBig = 27,
    /// A cut would need more masks than an inode keeps (D508).
    NoSpc = 28,
    /// A rename or link across filesystems.
    XDev = 18,
    NotDir = 20,
    IsDir = 21,
    Inval = 22,
    /// The filesystem is being rolled back (D511, D523): the mount waits
    /// and asks again; nothing was done.
    Busy = 16,
    /// Too many opens of one file by one session.
    MFile = 24,
    /// A write through a read-only session.
    RoFs = 30,
    /// An extended attribute's name is too long.
    Range = 34,
    NameTooLong = 36,
    NotEmpty = 39,
    /// A symlink's target is too long.
    Loop = 40,
    /// No such extended attribute.
    NoData = 61,
    NotSup = 95,
    /// The session ended, or the file isn't open in it: mount again.
    Stale = 116,
    /// The filesystem is at or past a `quota` or `refquota` (D558): what
    /// would make bytes or inodes is refused.
    DQuot = 122,
}

impl Errno {
    /// Its number, as `errno` has it.
    pub fn code(self) -> i32 {
        self as i32
    }

    /// The error numbered `code`, as [`Self::code`] gives it; `EIO` for a
    /// number this build doesn't answer with.
    pub fn from_code(code: i32) -> Errno {
        use Errno::*;
        [
            Perm,
            NoEnt,
            Io,
            TooBig,
            BadF,
            Again,
            Acces,
            Busy,
            Exist,
            FBig,
            NoSpc,
            XDev,
            NotDir,
            IsDir,
            Inval,
            MFile,
            RoFs,
            Range,
            NameTooLong,
            NotEmpty,
            Loop,
            NoData,
            NotSup,
            Stale,
            DQuot,
        ]
        .into_iter()
        .find(|e| e.code() == code)
        .unwrap_or(Io)
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FsError {
    #[error("error {0:?}")]
    Errno(Errno),
    /// The store failed. After a commit's error other than a conflict,
    /// the operation may or may not have been applied.
    #[error(transparent)]
    Kv(#[from] KvError),
}

impl From<Errno> for FsError {
    fn from(e: Errno) -> Self {
        FsError::Errno(e)
    }
}

impl From<DecodeError> for FsError {
    fn from(e: DecodeError) -> Self {
        FsError::Kv(KvError::Corrupt(e.to_string()))
    }
}

pub type Result<T> = std::result::Result<T, FsError>;

/// A bad record in the table.
pub(crate) fn corrupt(what: &str) -> FsError {
    FsError::Kv(KvError::Corrupt(what.into()))
}
