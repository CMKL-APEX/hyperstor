//! Hyperstor's local storage engine (spec/08-engine.md §7, D4, D22, D29, D34).
//!
//! A device is formatted into shards, one per reactor. Each [`Shard`]
//! stores general objects: versioned sparse data with per-block checksums,
//! attributes, and an ordered key–value table, changed by atomic operation
//! lists that are durable when [`Shard::commit`] returns.

pub mod align;
pub mod alloc;
pub mod blockmap;
pub mod dev;
pub mod device;
pub mod index;
pub mod leaf;
pub mod probe;
pub mod shard;
pub mod tree;
pub mod types;
pub mod work;

pub use align::{AlignedBuf, BLOCK, WriteBuf};
pub use blockmap::DensePolicy;
pub use dev::{BlockDev, FaultDev, FileDev, MemDev, UringDev, WriteFault};
pub use device::{
    DeviceConfig, DeviceInfo, Features, INCOMPAT_CHILD_CRCS, INCOMPAT_LEAF_CRCS,
    INCOMPAT_META_TREE, INCOMPAT_REFS, INCOMPAT_SHARD_V2, INCOMPAT_TREE_INDEX, convert_to_tree,
    enable_references, format, info as device_info, open, record_cluster, upgrade,
};
pub use hyperstor_codec::IoBuf;
pub use shard::{
    CheckpointLayout, DEFER_MAX, DIGEST_CACHE_MIN, DigestPart, Digesting, DiscardSeal, IndexMiss,
    IndexPage, IndexRepair, IndexStats, MAX_READ, OpenTimes, ReadPlan, Region, Round, Shard,
    ShardStats,
};
pub use tree::mapleaf::{Crcs, Reference, UNIT_BLOCKS};
pub use types::{
    Committed, EngineError, Namespace, ObjKey, ObjStat, Op, OpError, OpList, cas_name,
};
