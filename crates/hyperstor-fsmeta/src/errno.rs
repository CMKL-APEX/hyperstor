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
    /// An extended attribute's value is too large.
    TooBig = 7,
    /// The mode bits deny it.
    Acces = 13,
    Exist = 17,
    /// A rename or link across filesystems.
    XDev = 18,
    NotDir = 20,
    IsDir = 21,
    Inval = 22,
    /// Too many opens of one file by one session.
    MFile = 24,
    /// An extended attribute's name is too long.
    /// A write through a read-only session.
    RoFs = 30,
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
}

impl Errno {
    /// Its number, as `errno` has it.
    pub fn code(self) -> i32 {
        self as i32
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
