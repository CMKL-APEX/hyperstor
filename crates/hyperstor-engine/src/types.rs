//! Object keys, operations and errors (spec/08-engine.md §7.2, D34).

use hyperstor_codec::{Dec, DecodeError, Enc, IoBuf};
use thiserror::Error;

/// Object namespaces (spec/08-engine.md §7.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Namespace {
    /// Volume chunk versions.
    Vol = 1,
    /// EC fragments.
    Ec = 2,
    /// `.meta` objects: headers, lineages, directories, groups.
    Meta = 3,
    /// `hyperstor-kv` ranges.
    Kv = 4,
    /// S3 object data.
    S3 = 5,
    /// Filesystem file data.
    Fs = 6,
    /// Engine-internal objects and tests.
    Internal = 7,
    /// Dedup content objects (34-dedup.md §37.10.1): named by their
    /// domain and content id ([`cas_name`]), never written again.
    Cas = 8,
}

/// The name of the content object a reference names: its domain (u64,
/// little-endian), then its content id.
pub fn cas_name(domain: u64, content: &[u8; 32]) -> Vec<u8> {
    let mut n = Vec::with_capacity(40);
    n.extend_from_slice(&domain.to_le_bytes());
    n.extend_from_slice(content);
    n
}

impl Namespace {
    pub fn from_u8(v: u8) -> Result<Self, DecodeError> {
        Ok(match v {
            1 => Self::Vol,
            2 => Self::Ec,
            3 => Self::Meta,
            4 => Self::Kv,
            5 => Self::S3,
            6 => Self::Fs,
            7 => Self::Internal,
            8 => Self::Cas,
            _ => {
                return Err(DecodeError::Invalid {
                    field: "namespace",
                    value: v as u64,
                });
            }
        })
    }
}

/// Key of an object. Keys sort by pool, PG, namespace, name, then version,
/// so a PG's objects are one contiguous range of the index.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjKey {
    pub pool: u32,
    pub pg: u32,
    pub ns: Namespace,
    pub name: Vec<u8>,
    pub version: u64,
}

impl ObjKey {
    pub fn new(pool: u32, pg: u32, ns: Namespace, name: impl Into<Vec<u8>>, version: u64) -> Self {
        Self {
            pool,
            pg,
            ns,
            name: name.into(),
            version,
        }
    }

    pub fn encode(&self, e: &mut Enc) {
        e.u32(self.pool)
            .u32(self.pg)
            .u8(self.ns as u8)
            .bytes(&self.name)
            .u64(self.version);
    }

    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            pool: d.u32()?,
            pg: d.u32()?,
            ns: Namespace::from_u8(d.u8()?)?,
            name: d.bytes()?.to_vec(),
            version: d.u64()?,
        })
    }
}

/// One operation of an atomic list (spec/08-engine.md §7.2).
///
/// Data offsets and lengths are multiples of [`crate::BLOCK`]. Assertions
/// are checked against the object as it was before the list; the other
/// operations apply in order, and any of them creates the object if it is
/// absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// The object's revision must be this one (0: the object must not exist).
    AssertRevision(u64),
    AssertExists,
    AssertAbsent,
    /// Creates the object if it is absent.
    Touch,
    Write {
        off: u64,
        /// Shared with the frames that sent it on to replicas; written
        /// without a copy where it starts on a block (I343).
        data: IoBuf,
        /// The CRC32C of each block of `data`, when the caller has them
        /// already checked against it (the CRCs a write arrived with,
        /// I306); `None` has the engine compute them.
        crcs: Option<Vec<u32>>,
    },
    /// Drops the blocks of a range; they read as zeros.
    Zero {
        off: u64,
        len: u64,
    },
    /// Sets the size; blocks wholly past it are dropped.
    Truncate(u64),
    SetAttr(Vec<u8>, Vec<u8>),
    RmAttr(Vec<u8>),
    KvPut(Vec<u8>, Vec<u8>),
    KvDel(Vec<u8>),
    /// Deletes keys in `[start, end)`.
    KvDelRange(Vec<u8>, Vec<u8>),
    /// Deletes the object; later operations in the list create it anew.
    Delete,
    /// Takes every block of object `src` that this object doesn't hold,
    /// without copying data, then deletes `src` (whose other blocks, which
    /// this object overrides, are freed). The size becomes the larger of
    /// the two. Merges a deleted snapshot's chunk version into the next
    /// newer one (04-decisions.md D104). `src` must be another object.
    Absorb(ObjKey),
    /// Becomes object `src`, which is removed: its blocks, size,
    /// attributes and key–value table move here without copying, in a
    /// logged record whose size doesn't depend on what `src` holds. What
    /// this object held before is dropped; a missing `src` changes
    /// nothing. Moves an object to its PG's new key when the PG splits
    /// (24-pools-and-devices.md §27.5). `src` must be another object.
    Take(ObjKey),
    /// Makes the blocks from `off` read from a content object, as
    /// `reference` says, instead of blocks of their own, which are freed:
    /// a dedup conversion (34-dedup.md §37.10.3), put after an
    /// [`Op::AssertRevision`] of the revision hashed. Only on a device of
    /// format 7 ([`crate::enable_references`]).
    Refer {
        off: u64,
        reference: crate::Reference,
    },
}

/// An atomic list of operations on one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpList {
    pub key: ObjKey,
    pub ops: Vec<Op>,
}

/// Outcome of a committed list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
    /// The object's revision after the list, or 0 if it no longer exists.
    /// Revisions are unique within a shard and only grow, so a deleted and
    /// recreated object never repeats one.
    pub revision: u64,
}

/// Why a list was refused. A refused list changes nothing.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum OpError {
    #[error("assertion failed: object revision is {current}")]
    AssertFailed { current: u64 },
    #[error("offset or length not a multiple of the block size")]
    Unaligned,
    #[error("no space left in the shard")]
    NoSpace,
    #[error("operation list too large for one log record")]
    TooLarge,
    #[error("an object can't absorb or take itself")]
    SelfAbsorb,
    #[error("a write's CRCs don't count its blocks")]
    Crcs,
    #[error("the device holds no references to content (index format 7)")]
    NoReferences,
    #[error("a reference must name 1 to 16 blocks within its unit")]
    BadReference,
}

/// Engine failures. After an I/O error during a commit, the shard refuses
/// further work ([`EngineError::Poisoned`]) until it is reopened, which
/// recovers it from the log.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt metadata: {0}")]
    Corrupt(String),
    #[error("shard failed earlier and must be reopened")]
    Poisoned,
    /// No hyperstor superblock: the only error a caller may answer by
    /// formatting the device.
    #[error("not a hyperstor device")]
    NotFormatted,
    #[error("the device has format version {0}, newer than this build reads: upgrade hyperstord")]
    NewerFormat(u32),
    #[error(
        "the device uses features this build doesn't have (incompatible {incompat:#x}, read-only-compatible {ro_compat:#x}): upgrade hyperstord"
    )]
    UnsupportedFeatures { ro_compat: u64, incompat: u64 },
    /// The superblock names another device or cluster: a drive moved from
    /// elsewhere, or a wrong path. Never served or formatted.
    #[error(
        "the device holds device {found_device} of cluster {found_cluster}, not device {device} of cluster {cluster}: check the path, or wipe the device if it is meant to join"
    )]
    NotThisDevice {
        found_device: u128,
        found_cluster: u128,
        device: u128,
        cluster: u128,
    },
    #[error("device too small for the requested layout")]
    TooSmall,
    /// A step that needs the device in a given index format first.
    #[error("the device needs index format {0} first: hsctl device upgrade --index tree")]
    NeedsFormat(u32),
    #[error("object not found")]
    NotFound,
    #[error("checksum mismatch in logical block {lblock}")]
    Checksum { lblock: u64 },
    #[error("unaligned read")]
    Unaligned,
    /// A read longer than [`crate::shard::MAX_READ`].
    #[error("read of {0} bytes is longer than one read may be")]
    TooLong(u64),
    #[error("checkpoint needs more space than is free")]
    NoSpace,
    /// An index page the call needs isn't cached, and the shard is not
    /// reading index pages in this call (D462): the call is run again
    /// once [`crate::Shard::without_index_reads`]'s pages are read.
    #[error("an index page isn't cached")]
    IndexMiss,
    /// A read met blocks in a content object (dedup, format 7) and its
    /// caller didn't take them ([`crate::ReadPlan::take_references`]).
    #[error("logical block {lblock} is in a content object, which this read doesn't follow")]
    Referenced { lblock: u64 },
}

impl From<DecodeError> for EngineError {
    fn from(e: DecodeError) -> Self {
        EngineError::Corrupt(e.to_string())
    }
}

/// What a stat returns for an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjStat {
    pub size: u64,
    pub revision: u64,
    /// Blocks the object holds.
    pub blocks: u64,
    /// Its key–value table's keys and values, in bytes.
    pub kv_bytes: u64,
}
