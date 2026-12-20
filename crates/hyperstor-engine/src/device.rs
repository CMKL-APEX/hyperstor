//! A formatted device: its superblock and its shards (spec/08-engine.md §7.1).
//!
//! Block 0 holds the device superblock, block 1 a copy. The rest is split
//! evenly into one region per shard (see [`crate::shard`]).
//!
//! The superblock carries feature flags (D157): a device whose flags are
//! all clear is written as format version 1, which builds before the flags
//! read; one with any set, as version 2.

use crate::align::{AlignedBuf, BLOCK};
use crate::dev::BlockDev;
use crate::shard::{Region, Shard};
use crate::types::EngineError;
use hyperstor_codec::{Dec, DecodeError, Enc, crc32c};
use std::sync::Arc;

const DEV_MAGIC: u64 = 0x4853_4445_5643_3031; // "HSDEVC01"
/// The marker [`format()`] writes over both copies before it touches a shard
/// (D541): a device that holds it was being formatted when it stopped, so
/// it is formatted again, never read as one that lost its superblock.
const FORMATTING_MAGIC: u64 = 0x4853_4445_5646_4D54; // "HSDEVFMT"
/// Without feature flags.
const FORMAT_V1: u32 = 1;
/// With feature flags (D157).
const FORMAT_V2: u32 = 2;
/// The features this build knows, by kind: each format change adds its
/// flag here.
const KNOWN_COMPAT: u64 = COMPAT_BACKUP_SUPER;
const KNOWN_RO_COMPAT: u64 = 0;
const KNOWN_INCOMPAT: u64 = INCOMPAT_SHARD_V2
    | INCOMPAT_TREE_INDEX
    | INCOMPAT_META_TREE
    | INCOMPAT_LEAF_CRCS
    | INCOMPAT_CHILD_CRCS
    | INCOMPAT_REFS;
/// The second shard format (v0.0.8): chained log records (D266), superblock
/// mirrors at the end of each log ring (D267) and dense block maps relative
/// to each shard's data start (D270). New devices are formatted with it; an
/// operator converts older ones (D274, [`upgrade`]).
pub const INCOMPAT_SHARD_V2: u64 = 1 << 0;
/// Block maps in an on-device copy-on-write tree per shard (HS22, D436,
/// 08-engine.md §7.6), with the second shard format. Opt-in until the
/// tree has its memory budget (X4): only devices formatted asking for it.
pub const INCOMPAT_TREE_INDEX: u64 = 1 << 1;
/// Object metadata in a metadata tree per shard instead of paged
/// checkpoints (HS22 X3, D439), with [`INCOMPAT_TREE_INDEX`]: the
/// on-device index's final layout.
pub const INCOMPAT_META_TREE: u64 = 1 << 2;
/// The block-map trees' leaves carry every mapped block's checksum, with
/// no checksum table (format 5, D449, D450), with
/// [`INCOMPAT_META_TREE`]. Each shard's superblock says whether it has
/// switched yet, so a conversion cut short opens shard by shard.
pub const INCOMPAT_LEAF_CRCS: u64 = 1 << 3;
/// Every link to an index page carries the checksum the page was sealed
/// with, and each shard superblock its trees' top pages' (format 6, D452),
/// with [`INCOMPAT_LEAF_CRCS`]. Each shard's superblock says whether it
/// has switched yet, as for format 5.
pub const INCOMPAT_CHILD_CRCS: u64 = 1 << 4;
/// The shards' block-map trees may hold references to content objects
/// (format 7, dedup, 34-dedup.md §37.10.2), with
/// [`INCOMPAT_CHILD_CRCS`]. Nothing is converted: set by
/// [`enable_references`] before the first reference is written, so builds
/// that can't read one refuse the device from then on.
pub const INCOMPAT_REFS: u64 = 1 << 5;
/// The flags of the on-device index's final layout (format 6).
const TREE_FLAGS: u64 =
    INCOMPAT_TREE_INDEX | INCOMPAT_META_TREE | INCOMPAT_LEAF_CRCS | INCOMPAT_CHILD_CRCS;
/// A third copy of the superblock in the device's last block (D271), read
/// when both at its start fail: they sit in its first 8 KiB, which a
/// partition table or a mistaken `dd` overwrites. Older builds ignore it,
/// and never write that block: the regions end before it.
pub const COMPAT_BACKUP_SUPER: u64 = 1 << 0;
/// Smallest and largest default log ring, in blocks (1 MiB and 1 GiB,
/// 04-decisions.md D47).
const MIN_LOG: u64 = 256;
const MAX_LOG: u64 = 262_144;

/// A device's feature flags (D157), kept as ext4 and XFS keep theirs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Features {
    /// Features a build that doesn't know them may ignore.
    pub compat: u64,
    /// Features a build that doesn't know them could only read past. No
    /// build opens a device read-only yet, so these are refused as well.
    pub ro_compat: u64,
    /// Features a build that doesn't know them must refuse.
    pub incompat: u64,
}

impl Features {
    /// The features a device is formatted with.
    pub fn current() -> Self {
        Features {
            compat: COMPAT_BACKUP_SUPER,
            incompat: INCOMPAT_SHARD_V2,
            ..Default::default()
        }
    }

    /// Whether the device keeps a backup superblock in its last block.
    pub fn backup(&self) -> bool {
        self.compat & COMPAT_BACKUP_SUPER != 0
    }

    /// Whether the device's shards are in the second format.
    pub fn shard_v2(&self) -> bool {
        self.incompat & INCOMPAT_SHARD_V2 != 0
    }

    /// Whether the device's shards keep their block maps in trees.
    pub fn tree(&self) -> bool {
        self.incompat & INCOMPAT_TREE_INDEX != 0
    }

    /// Whether the device's shards keep object metadata in trees (X3).
    pub fn meta_tree(&self) -> bool {
        self.incompat & INCOMPAT_META_TREE != 0
    }

    /// Whether the device's trees keep checksums in their leaves (format
    /// 5, D449).
    pub fn leaf_crcs(&self) -> bool {
        self.incompat & INCOMPAT_LEAF_CRCS != 0
    }

    /// Whether the device's trees keep their children's checksums in every
    /// link (format 6, D452).
    pub fn child_crcs(&self) -> bool {
        self.incompat & INCOMPAT_CHILD_CRCS != 0
    }

    /// Whether the device's trees may hold references (format 7).
    pub fn refs(&self) -> bool {
        self.incompat & INCOMPAT_REFS != 0
    }

    /// The current features with the on-device index (HS22, opt-in): block
    /// maps and metadata in trees, checksums in the leaves, and children's
    /// checksums in every link (format 6).
    pub fn with_tree() -> Self {
        let mut f = Features::current();
        f.incompat |= TREE_FLAGS;
        f
    }

    pub fn is_empty(&self) -> bool {
        *self == Features::default()
    }

    /// The flags this build can't open a device with: the incompatible and
    /// read-only-compatible ones it doesn't know.
    pub fn refused(&self) -> Features {
        Features {
            compat: 0,
            ro_compat: self.ro_compat & !KNOWN_RO_COMPAT,
            incompat: self.incompat & !KNOWN_INCOMPAT,
        }
    }

    /// The compatible flags this build doesn't know, which it ignores.
    pub fn ignored(&self) -> u64 {
        self.compat & !KNOWN_COMPAT
    }
}

/// How to format a device.
#[derive(Debug, Clone)]
pub struct DeviceConfig {
    pub device_id: u128,
    pub cluster_id: u128,
    /// One shard per reactor that will use the device.
    pub shards: u32,
    /// Log ring per shard, in blocks; by default a sixteenth of the shard,
    /// between 1 MiB and 1 GiB.
    pub log_blocks: Option<u64>,
    /// [`Features::current`] by default; tests of older devices clear them.
    pub features: Features,
}

impl Default for DeviceConfig {
    fn default() -> Self {
        Self {
            device_id: 0,
            cluster_id: 0,
            shards: 0,
            log_blocks: None,
            features: Features::current(),
        }
    }
}

/// What a device's superblock says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceInfo {
    pub device_id: u128,
    pub cluster_id: u128,
    pub blocks: u64,
    pub regions: Vec<Region>,
    pub features: Features,
}

/// Why a superblock copy wasn't read.
#[derive(Debug, PartialEq, Eq)]
enum Unread {
    /// No hyperstor superblock there.
    Blank,
    /// Ours, but its checksum or layout is wrong.
    Corrupt,
    /// Ours, in a format version this build doesn't read.
    Version(u32),
    /// The marker of a format that didn't finish (D541).
    Formatting,
}

impl DeviceInfo {
    /// Whether the superblock is device `device`'s of cluster `cluster`.
    /// A cluster of 0 on either side (formatted before clusters were
    /// recorded; a map without one) matches any.
    pub fn belongs_to(&self, device: u128, cluster: u128) -> Result<(), EngineError> {
        let other_cluster = self.cluster_id != 0 && cluster != 0 && self.cluster_id != cluster;
        if self.device_id != device || other_cluster {
            return Err(EngineError::NotThisDevice {
                found_device: self.device_id,
                found_cluster: self.cluster_id,
                device,
                cluster,
            });
        }
        Ok(())
    }

    fn encode(&self) -> AlignedBuf {
        let mut e = Enc::with_capacity(BLOCK);
        e.u64(DEV_MAGIC);
        if self.features.is_empty() {
            e.u32(FORMAT_V1);
        } else {
            e.u32(FORMAT_V2)
                .u64(self.features.compat)
                .u64(self.features.ro_compat)
                .u64(self.features.incompat);
        }
        e.u128(self.device_id)
            .u128(self.cluster_id)
            .u64(self.blocks)
            .seq(&self.regions, |e, r| {
                e.u64(r.start).u64(r.blocks).u64(r.log_blocks);
            });
        let crc = crc32c(e.as_slice());
        e.u32(crc);
        assert!(e.len() <= BLOCK, "too many shards for one superblock");
        AlignedBuf::from_slice(e.as_slice())
    }

    fn decode(buf: &[u8]) -> Result<Self, Unread> {
        let mut d = Dec::new(buf);
        match d.u64() {
            Ok(DEV_MAGIC) => {}
            Ok(FORMATTING_MAGIC) => return Err(decode_marker(buf)),
            _ => return Err(Unread::Blank),
        }
        let features = match d.u32().map_err(|_| Unread::Corrupt)? {
            FORMAT_V1 => Features::default(),
            FORMAT_V2 => Features {
                compat: d.u64().map_err(|_| Unread::Corrupt)?,
                ro_compat: d.u64().map_err(|_| Unread::Corrupt)?,
                incompat: d.u64().map_err(|_| Unread::Corrupt)?,
            },
            v => return Err(Unread::Version(v)),
        };
        let info = (|| -> Result<DeviceInfo, DecodeError> {
            Ok(DeviceInfo {
                device_id: d.u128()?,
                cluster_id: d.u128()?,
                blocks: d.u64()?,
                regions: d.seq(24, |d| {
                    Ok(Region {
                        start: d.u64()?,
                        blocks: d.u64()?,
                        log_blocks: d.u64()?,
                    })
                })?,
                features,
            })
        })()
        .map_err(|_| Unread::Corrupt)?;
        let end = d.position();
        let crc = d.u32().map_err(|_| Unread::Corrupt)?;
        if crc32c(&buf[..end]) == crc {
            Ok(info)
        } else {
            Err(Unread::Corrupt)
        }
    }
}

/// The marker [`format()`] writes first (D541): its magic, the device it is
/// for and a checksum, so stray bytes never read as one.
fn encode_marker(device_id: u128) -> AlignedBuf {
    let mut e = Enc::with_capacity(BLOCK);
    e.u64(FORMATTING_MAGIC).u128(device_id);
    let crc = crc32c(e.as_slice());
    e.u32(crc);
    AlignedBuf::from_slice(e.as_slice())
}

/// A block with the marker's magic: the marker if its checksum holds.
fn decode_marker(buf: &[u8]) -> Unread {
    let mut d = Dec::new(buf);
    let ok = (|| -> Result<bool, DecodeError> {
        d.u64()?;
        d.u128()?;
        let end = d.position();
        Ok(d.u32()? == crc32c(&buf[..end]))
    })();
    if ok == Ok(true) {
        Unread::Formatting
    } else {
        Unread::Corrupt
    }
}

/// Formats `dev`, erasing what it held, and returns its layout.
///
/// The marker goes over both superblock copies first, flushed, then the
/// shards, then the superblock over the marker (D541). A format cut short
/// before the marker is flushed leaves the device as it was; after it, a
/// device [`info`] reads as not formatted, to format again. Without it,
/// blank copies over the shards' new superblocks read as a device that
/// lost its own (D271), and it never starts (#700).
pub fn format(dev: &Arc<dyn BlockDev>, cfg: &DeviceConfig) -> Result<DeviceInfo, EngineError> {
    let blocks = dev.len() / BLOCK as u64;
    let shards = cfg.shards.max(1) as u64;
    // The last block holds the backup superblock (D271), outside every
    // region.
    let spare = if cfg.features.backup() { 3 } else { 2 };
    let per = blocks.saturating_sub(spare) / shards;
    let log = cfg
        .log_blocks
        .unwrap_or_else(|| (per / 16).clamp(MIN_LOG, MAX_LOG));
    if per < 2 + log + 64 || log < 8 {
        return Err(EngineError::TooSmall);
    }
    let regions: Vec<Region> = (0..shards)
        .map(|i| Region {
            start: 2 + i * per,
            blocks: per,
            log_blocks: log,
        })
        .collect();
    let info = DeviceInfo {
        device_id: cfg.device_id,
        cluster_id: cfg.cluster_id,
        blocks,
        regions,
        features: cfg.features,
    };
    let marker = encode_marker(cfg.device_id);
    dev.write_batch(&[(0, &marker[..]), (BLOCK as u64, &marker[..])])?;
    dev.flush()?;
    for (i, r) in info.regions.iter().enumerate() {
        Shard::format_with(
            dev.clone(),
            *r,
            cfg.device_id,
            i as u32,
            info.features.shard_v2(),
            info.features.tree(),
            info.features.meta_tree(),
            info.features.leaf_crcs(),
            info.features.child_crcs(),
        )?;
    }
    let sb = info.encode();
    let mut io = vec![(0, &sb[..]), (BLOCK as u64, &sb[..])];
    if info.features.backup() {
        io.push((backup_at(dev), &sb[..]));
    }
    dev.write_batch(&io)?;
    dev.flush()?;
    Ok(info)
}

/// Where the backup superblock is: the device's last block (D271).
fn backup_at(dev: &Arc<dyn BlockDev>) -> u64 {
    (dev.len() / BLOCK as u64 - 1) * BLOCK as u64
}

/// Reads a device's superblock. Only a device with no hyperstor superblock
/// in either copy, or the marker of a format cut short (D541), is
/// [`EngineError::NotFormatted`], the one error a caller may answer by
/// formatting: a newer format or a damaged superblock is someone's data.
pub fn info(dev: &Arc<dyn BlockDev>) -> Result<DeviceInfo, EngineError> {
    let mut a = AlignedBuf::zeroed(BLOCK);
    let mut b = AlignedBuf::zeroed(BLOCK);
    dev.read_batch(&mut [(0, &mut a), (BLOCK as u64, &mut b)])?;
    let (a, b) = match DeviceInfo::decode(&a) {
        Ok(info) => return Ok(info),
        Err(ea) => match DeviceInfo::decode(&b) {
            Ok(info) => return Ok(info),
            Err(eb) => (ea, eb),
        },
    };
    // Both copies gone: the backup in the last block, if it is one (D271).
    // Not past a copy of a newer format: that build wrote it, and the
    // backup may be older.
    let newer = matches!(a, Unread::Version(_)) || matches!(b, Unread::Version(_));
    // A format cut short (D541): before the backup, which may be an older
    // format's, over shards this one has started to overwrite.
    if !newer && (a == Unread::Formatting || b == Unread::Formatting) {
        return Err(EngineError::NotFormatted);
    }
    if !newer && dev.len() >= 3 * BLOCK as u64 {
        let mut c = AlignedBuf::zeroed(BLOCK);
        dev.read(backup_at(dev), &mut c)?;
        if let Ok(info) = DeviceInfo::decode(&c)
            && info.features.backup()
            && info.blocks == dev.len() / BLOCK as u64
        {
            return Ok(info);
        }
    }
    match (a, b) {
        (Unread::Version(v), _) | (_, Unread::Version(v)) => Err(EngineError::NewerFormat(v)),
        (Unread::Blank, Unread::Blank) => {
            // Blank copies over a shard's superblocks are a device that
            // lost its own, never a blank one to format (D271).
            let mut s = AlignedBuf::zeroed(2 * BLOCK);
            if dev.len() >= 4 * BLOCK as u64 {
                dev.read(2 * BLOCK as u64, &mut s)?;
            }
            if s.chunks(BLOCK).any(crate::shard::holds_super) {
                return Err(EngineError::Corrupt(
                    "device superblock: both copies are blank, but its shards' superblocks are there"
                        .into(),
                ));
            }
            Err(EngineError::NotFormatted)
        }
        _ => Err(EngineError::Corrupt(
            "device superblock: no copy passes its checksum".into(),
        )),
    }
}

/// Records `cluster` in a superblock written without one (cluster 0, by
/// builds before it was recorded): copy 1 first, then copy 0, each flushed,
/// so a crash at any point leaves a valid copy that reads as before or as
/// after. A superblock of another cluster is refused. The shards are
/// untouched: they never use the superblock's blocks.
pub fn record_cluster(dev: &Arc<dyn BlockDev>, cluster: u128) -> Result<DeviceInfo, EngineError> {
    let mut sb = info(dev)?;
    sb.belongs_to(sb.device_id, cluster)?;
    if sb.cluster_id == cluster {
        return Ok(sb);
    }
    sb.cluster_id = cluster;
    rewrite(dev, &sb)?;
    Ok(sb)
}

/// Writes `sb` over both copies: copy 1 first, then copy 0, then the
/// backup if it has one (D271), each flushed, so a crash at any point
/// leaves a valid copy that reads as before or as after.
fn rewrite(dev: &Arc<dyn BlockDev>, sb: &DeviceInfo) -> Result<(), EngineError> {
    let buf = sb.encode();
    let backup = sb.features.backup().then(|| backup_at(dev));
    for at in [BLOCK as u64, 0].into_iter().chain(backup) {
        dev.write_batch(&[(at, &buf)])?;
        dev.flush()?;
    }
    Ok(())
}

/// Opens a device and converts its shards to the second format if they
/// aren't (D274): each shard is converted ([`Shard::upgrade`]), then the
/// superblock gets [`INCOMPAT_SHARD_V2`]. A crash before the superblock is
/// written leaves a device of the first format, which `upgrade` converts
/// again; after it, builds before v0.0.8 refuse the device. A shard that
/// can't be converted (no room for its checkpoint) fails it all, with the
/// superblock untouched.
pub fn upgrade(dev: &Arc<dyn BlockDev>) -> Result<(DeviceInfo, Vec<Shard>), EngineError> {
    let (mut info, mut shards) = open(dev)?;
    if info.features.shard_v2() {
        return Ok((info, shards));
    }
    for sh in &mut shards {
        sh.upgrade()?;
    }
    info.features.incompat |= INCOMPAT_SHARD_V2;
    // A backup superblock too, where the last block is free (D271): past
    // every region, or the last region's last block if nothing uses it.
    let last = dev.len() / BLOCK as u64 - 1;
    let end = info.regions.last().map_or(0, |r| r.start + r.blocks);
    if !info.features.backup()
        && (last >= end
            || shards
                .last_mut()
                .is_some_and(|sh| end == last + 1 && sh.give_up_last_block()))
    {
        if let (Some(r), Some(sh)) = (info.regions.last_mut(), shards.last()) {
            *r = sh.region();
        }
        info.features.compat |= COMPAT_BACKUP_SUPER;
    }
    rewrite(dev, &info)?;
    Ok((info, shards))
}

/// Converts a device's shards to keep their block maps in trees (HS22
/// X2c, D436), an operator's step taken while its node is stopped. The
/// device's feature flag goes first, so builds without the tree refuse it
/// from then on; each shard then switches when its checkpoint naming the
/// tree is written, and a shard not yet switched opens as before, so a
/// conversion cut short is run again. A device of the first format is
/// converted to the second first ([`upgrade`]).
pub fn convert_to_tree(dev: &Arc<dyn BlockDev>) -> Result<(DeviceInfo, Vec<Shard>), EngineError> {
    let (mut info, mut shards) = upgrade(dev)?;
    if info.features.incompat & TREE_FLAGS != TREE_FLAGS {
        info.features.incompat |= TREE_FLAGS;
        rewrite(dev, &info)?;
    }
    for (i, sh) in shards.iter_mut().enumerate() {
        if let Err(e) = sh.convert_to_tree() {
            // The caller sees only the error; the operator needs where it
            // stopped to tell a full device from a reserve too small.
            let (step, done, of) = sh.conversion_progress();
            eprintln!(
                "hyperstor-engine: shard {i}: conversion to the tree stopped in its {step} \
                 ({done} of {of} objects): {e}"
            );
            return Err(e);
        }
    }
    Ok((info, shards))
}

/// Lets a device of format 6 hold references to content objects (format
/// 7, dedup): its superblock gets [`INCOMPAT_REFS`], written as
/// [`record_cluster`] writes, so a crash leaves it either way. The
/// caller then lets each open shard take them
/// ([`Shard::allow_references`]). Nothing on the device changes but the
/// flag; a device already of format 7 is left as it is.
pub fn enable_references(dev: &Arc<dyn BlockDev>) -> Result<DeviceInfo, EngineError> {
    let mut sb = info(dev)?;
    if sb.features.refs() {
        return Ok(sb);
    }
    if sb.features.incompat & TREE_FLAGS != TREE_FLAGS {
        return Err(EngineError::NeedsFormat(6));
    }
    sb.features.incompat |= INCOMPAT_REFS;
    rewrite(dev, &sb)?;
    Ok(sb)
}

/// Opens every shard of a formatted device, recovering each. A device with
/// a feature this build can't use is refused before anything is read
/// further (D157).
pub fn open(dev: &Arc<dyn BlockDev>) -> Result<(DeviceInfo, Vec<Shard>), EngineError> {
    let info = info(dev)?;
    let refused = info.features.refused();
    if !refused.is_empty() {
        return Err(EngineError::UnsupportedFeatures {
            ro_compat: refused.ro_compat,
            incompat: refused.incompat,
        });
    }
    let shards = info
        .regions
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let v2 = info.features.shard_v2();
            let mut sh = Shard::open_as(dev.clone(), *r, info.device_id, i as u32, v2)?;
            if info.features.refs() {
                sh.allow_references();
            }
            Ok::<_, EngineError>(sh)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((info, shards))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(features: Features) -> DeviceInfo {
        DeviceInfo {
            device_id: 7,
            cluster_id: 9,
            blocks: 4096,
            regions: vec![Region {
                start: 2,
                blocks: 4094,
                log_blocks: 256,
            }],
            features,
        }
    }

    #[test]
    fn without_flags_the_superblock_is_version_1_as_before() {
        // Version 1 as builds before D157 wrote it, field by field.
        let mut e = Enc::with_capacity(BLOCK);
        e.u64(DEV_MAGIC).u32(1).u128(7).u128(9).u64(4096).seq(
            &[(2u64, 4094u64, 256u64)],
            |e, r| {
                e.u64(r.0).u64(r.1).u64(r.2);
            },
        );
        let crc = crc32c(e.as_slice());
        e.u32(crc);
        let old = e.as_slice().to_vec();
        assert_eq!(&info(Features::default()).encode()[..old.len()], &old[..]);
        assert_eq!(DeviceInfo::decode(&old), Ok(info(Features::default())));
    }

    #[test]
    fn flags_make_it_version_2_and_survive_a_round_trip() {
        let f = Features {
            compat: 1,
            ro_compat: 1 << 20,
            incompat: 1 << 63,
        };
        let buf = info(f).encode();
        assert_eq!(u32::from_le_bytes(buf[8..12].try_into().unwrap()), 2);
        assert_eq!(DeviceInfo::decode(&buf), Ok(info(f)));
        assert_eq!(f.refused(), Features { compat: 0, ..f });
    }

    /// I203: a superblock names its device and cluster; another's is
    /// refused, and one written without a cluster gets it recorded once.
    #[test]
    fn a_device_belongs_to_its_device_and_cluster() {
        let i = info(Features::default());
        assert!(i.belongs_to(7, 9).is_ok());
        assert!(i.belongs_to(7, 0).is_ok(), "a map without a cluster");
        assert!(matches!(
            i.belongs_to(8, 9),
            Err(EngineError::NotThisDevice {
                found_device: 7,
                device: 8,
                ..
            })
        ));
        assert!(i.belongs_to(7, 10).is_err());
        let dev: Arc<dyn BlockDev> = Arc::new(crate::MemDev::new(64 << 20));
        let made = format(
            &dev,
            &DeviceConfig {
                device_id: 7,
                cluster_id: 0,
                shards: 1,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(made.belongs_to(7, 42).is_ok(), "no cluster yet: any");
        assert_eq!(record_cluster(&dev, 42).unwrap().cluster_id, 42);
        let (read, shards) = open(&dev).unwrap();
        assert_eq!((read.cluster_id, shards.len()), (42, 1));
        assert!(read.belongs_to(7, 43).is_err());
        assert!(record_cluster(&dev, 43).is_err());
        assert_eq!(record_cluster(&dev, 42).unwrap(), read);
        // Each copy alone reads the same: a crash between the two writes
        // leaves either.
        let mut b = AlignedBuf::zeroed(BLOCK);
        dev.read_batch(&mut [(BLOCK as u64, &mut b)]).unwrap();
        assert_eq!(DeviceInfo::decode(&b), Ok(read));
    }

    /// D274: new devices get the second shard format; a device of the first
    /// opens as it is, and only `upgrade` converts it, once.
    #[test]
    fn only_upgrade_converts_a_device_of_the_first_format() {
        let fresh: Arc<dyn BlockDev> = Arc::new(crate::MemDev::new(64 << 20));
        let cfg = DeviceConfig {
            device_id: 7,
            shards: 2,
            ..Default::default()
        };
        assert!(format(&fresh, &cfg).unwrap().features.shard_v2());
        let (_, shards) = open(&fresh).unwrap();
        assert!(shards.iter().all(Shard::is_v2));
        assert!(
            Features::current().refused().is_empty(),
            "this build knows it"
        );

        let old: Arc<dyn BlockDev> = Arc::new(crate::MemDev::new(64 << 20));
        let cfg = DeviceConfig {
            features: Features::default(),
            ..cfg
        };
        assert!(!format(&old, &cfg).unwrap().features.shard_v2());
        let (read, shards) = open(&old).unwrap();
        assert_eq!(read.features, Features::default(), "written as version 1");
        assert!(!shards.iter().any(Shard::is_v2), "open converts nothing");
        drop(shards);
        let (up, shards) = upgrade(&old).unwrap();
        assert!(up.features.shard_v2() && shards.iter().all(Shard::is_v2));
        drop(shards);
        assert_eq!(super::info(&old).unwrap(), up);
        let (again, shards) = upgrade(&old).unwrap();
        assert_eq!(again, up);
        assert!(shards.iter().all(Shard::is_v2));
    }

    /// D271: converting a device whose last region runs to its end gives
    /// that region's free last block to a backup superblock, which serves
    /// once both copies are gone.
    #[test]
    fn a_conversion_adds_a_backup_where_the_last_block_is_free() {
        let old: Arc<dyn BlockDev> = Arc::new(crate::MemDev::new(64 << 20));
        let cfg = DeviceConfig {
            device_id: 7,
            shards: 2,
            features: Features::default(),
            ..Default::default()
        };
        let read = format(&old, &cfg).unwrap();
        assert!(!read.features.backup());
        let (up, shards) = upgrade(&old).unwrap();
        drop(shards);
        assert!(up.features.backup());
        let (r0, r1) = (read.regions[1], up.regions[1]);
        assert_eq!(r0.start + r0.blocks, up.blocks, "the region ran to the end");
        assert_eq!(r1.blocks, r0.blocks - 1);
        let zero = AlignedBuf::zeroed(BLOCK);
        old.write_batch(&[(0, &zero), (BLOCK as u64, &zero)])
            .unwrap();
        assert_eq!(super::info(&old).unwrap(), up);
        assert!(open(&old).is_ok());
    }

    /// D541 (#700): power lost at any point of a format leaves a device
    /// that reads as it was, or as not formatted, to format again; never
    /// as one that lost its superblock (D271), which no one formats.
    #[test]
    fn a_format_cut_short_anywhere_is_formatted_again() {
        const LEN: u64 = 4 << 20;
        let cfg = |id| DeviceConfig {
            device_id: id,
            cluster_id: 9,
            shards: 2,
            ..Default::default()
        };
        // A blank device, and one formatted before (with a backup
        // superblock in its last block, which must not win).
        let before = {
            let d: Arc<dyn BlockDev> = Arc::new(crate::MemDev::new(LEN));
            format(&d, &cfg(5)).unwrap();
            let mut img = vec![0; LEN as usize];
            let mut buf = AlignedBuf::zeroed(LEN as usize);
            d.read(0, &mut buf).unwrap();
            img.copy_from_slice(&buf);
            img
        };
        let keeps: [fn(usize) -> bool; 4] = [|_| true, |_| false, |i| i % 2 == 0, |i| i % 3 == 1];
        for start in [vec![0; LEN as usize], before] {
            let mut cut = 0;
            for n in 0.. {
                let fd = Arc::new(crate::FaultDev::from_image(start.clone()));
                fd.fail_after(n);
                let d: Arc<dyn BlockDev> = fd.clone();
                let done = format(&d, &cfg(7)).is_ok();
                for keep in keeps {
                    let img = fd.crash_image(keep);
                    let d: Arc<dyn BlockDev> = Arc::new(crate::MemDev::from_image(img));
                    match super::info(&d) {
                        Ok(i) if i.device_id == 7 => {
                            let (_, shards) = open(&d).unwrap();
                            assert_eq!(shards.len(), 2);
                        }
                        Ok(i) => {
                            // The marker never reached the media: the
                            // device formatted before, untouched.
                            assert_eq!(i.device_id, 5, "after {n} operations");
                            assert!(open(&d).is_ok(), "after {n} operations");
                        }
                        Err(EngineError::NotFormatted) => {
                            cut += 1;
                            format(&d, &cfg(7)).unwrap();
                            assert_eq!(open(&d).unwrap().0.device_id, 7);
                        }
                        Err(e) => panic!("after {n} operations: {e}"),
                    }
                }
                if done {
                    assert!(n > 4, "format took operations");
                    break;
                }
            }
            assert!(cut > 0, "some cut formats read as not formatted");
        }
        // D271 stands: blank copies over shards are still damage.
        let d: Arc<dyn BlockDev> = Arc::new(crate::MemDev::new(LEN));
        format(&d, &cfg(7)).unwrap();
        let zero = AlignedBuf::zeroed(BLOCK);
        let last = backup_at(&d);
        d.write_batch(&[(0, &zero), (BLOCK as u64, &zero), (last, &zero)])
            .unwrap();
        assert!(matches!(super::info(&d), Err(EngineError::Corrupt(_))));
    }

    #[test]
    fn unread_superblocks_say_why() {
        assert_eq!(DeviceInfo::decode(&[0; BLOCK]), Err(Unread::Blank));
        let mut buf = info(Features::default()).encode().to_vec();
        buf[8..12].copy_from_slice(&9u32.to_le_bytes());
        assert_eq!(DeviceInfo::decode(&buf), Err(Unread::Version(9)));
        let mut buf = info(Features::default()).encode().to_vec();
        buf[20] ^= 1;
        assert_eq!(DeviceInfo::decode(&buf), Err(Unread::Corrupt));
        let marker = encode_marker(7);
        assert_eq!(DeviceInfo::decode(&marker), Err(Unread::Formatting));
        let mut torn = marker.to_vec();
        torn[10] ^= 1;
        assert_eq!(DeviceInfo::decode(&torn), Err(Unread::Corrupt));
    }
}
