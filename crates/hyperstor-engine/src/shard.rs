//! A shard: one reactor's part of a device (spec/08-engine.md §7,
//! spec/01-implementation-notes.md I1).
//!
//! Layout of a shard's region, in blocks:
//!
//! ```text
//! [super A][super B][log ring: log_blocks][data: the rest]
//! ```
//!
//! - **Supers** alternate by sequence number. Each names the checkpoint
//!   (its extents, length and checksum), the log position the checkpoint
//!   covers (`head_lsn`), and the log's salt.
//! - **Log records** are whole blocks. A record's position in the ring is
//!   its LSN modulo the ring size; its header carries the LSN and checksums
//!   seeded with the salt, so stale blocks from an earlier pass of the ring,
//!   from an earlier format or from tenant data inside a record never pass
//!   as a record. The salt changes every time the shard is opened.
//! - **Commit** (one round): resolve each operation list, write new data
//!   extents and the log records together, flush once, then acknowledge.
//!   Blocks freed by a round are reused only after its flush.
//! - **Recovery**: load the checkpoint, replay records from `head_lsn`, and
//!   check the data checksums of the last commit group, whose data may not
//!   have reached the media; a record whose data didn't is dropped with
//!   everything after it. None of it was acknowledged.

use crate::align::{AlignedBuf, BLOCK, WriteBuf};
use crate::alloc::Allocator;
use crate::dev::BlockDev;
use crate::index::{DeferredWrite, Effects, Index, Loc, Object, RList, ROp};
use crate::types::{Committed, EngineError, ObjKey, ObjStat, Op, OpError, OpList};
use hyperstor_codec::{Dec, DecodeError, Enc, crc32c, crc32c_append};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

const SUPER_MAGIC: u64 = 0x4853_5348_5244_3031; // "HSSHRD01"
/// A superblock of the second shard format (D266, D267, D270): it also
/// names the checksum the record at its head chains to.
const SUPER_MAGIC2: u64 = 0x4853_5348_5244_3032; // "HSSHRD02"
/// A second-format shard whose block maps are in its tree (HS22, D436):
/// the superblock also names the tree's root and the next object number.
/// Whether every attribute name and key-value key of `list` fits the
/// metadata tree's keys (D440) under its object's key.
fn meta_keys_fit(list: &OpList) -> bool {
    let room = crate::tree::meta::MAX_KEY
        .saturating_sub(crate::index::meta_keys::prefix(&list.key).len() + 1);
    list.ops.iter().all(|op| match op {
        Op::SetAttr(k, _) | Op::RmAttr(k) | Op::KvPut(k, _) | Op::KvDel(k) => k.len() <= room,
        Op::KvDelRange(a, b) => a.len() <= room && b.len() <= room,
        _ => true,
    })
}

/// The trees' page caches' default budget per shard: 256 MiB (D442), and
/// the least a budget sized from the data gets (D454).
pub const INDEX_CACHE: u64 = 256 << 20;

/// A shard's index cache sized from the data it holds (D454): one byte per
/// [`INDEX_CACHE_SHARE`] bytes in use, so that the on-device index, about
/// half that (a 4-byte checksum per 4 KiB block, and the leaves that map
/// the blocks), fits with room for the pages a round changes. At least
/// [`INDEX_CACHE`], at most `cap` (when `cap` is larger), in whole MiB.
pub fn index_cache_for(used_bytes: u64, cap: u64) -> u64 {
    let want = (used_bytes / INDEX_CACHE_SHARE).div_ceil(1 << 20) << 20;
    want.min(cap).max(INDEX_CACHE)
}

/// Bytes in use per byte of index cache sized from the data (D454).
pub const INDEX_CACHE_SHARE: u64 = 512;

/// Pages a shard with a tree keeps ready for a round's changes.
const TREE_RESERVE: u64 = 1024;
/// Pages of the reserve kept for lists that only free space (#587): they
/// may draw it below the low mark growth stops at, down to this. A delete
/// of an object scattered over the device drew 15 to 22 (I529).
const FREEING_FLOOR: u64 = 64;

/// Whether a list only frees space or removes entries: deletes,
/// truncates, zeroed ranges, removed attributes and keys, and checks
/// (#587). Such a list takes no data blocks and few tree pages.
fn only_frees(list: &OpList) -> bool {
    !list.ops.is_empty()
        && list.ops.iter().all(|op| {
            matches!(
                op,
                Op::Delete
                    | Op::Truncate(_)
                    | Op::Zero { .. }
                    | Op::RmAttr(_)
                    | Op::KvDel(_)
                    | Op::KvDelRange(..)
                    | Op::AssertRevision(_)
                    | Op::AssertExists
                    | Op::AssertAbsent
            )
        })
}

/// Bytes of an object's keys and values a conversion writes into the
/// metadata tree between top-ups of the reserve.
const META_PIECE: u64 = 256 << 10;

/// The tree's pages come from the shard's reserve ([`Shard::top_up_tree_pages`]),
/// and go back to it when a checkpoint frees them.
struct TreePages(std::rc::Rc<std::cell::RefCell<Vec<u64>>>);

impl crate::tree::cow::PageAlloc for TreePages {
    fn alloc(&mut self) -> Result<u64, EngineError> {
        self.0.borrow_mut().pop().ok_or(EngineError::NoSpace)
    }
    fn free(&mut self, pno: u64) {
        self.0.borrow_mut().push(pno);
    }
}

/// What a round drew from the trees' page reserve (I529).
#[derive(Default)]
struct RoundNote {
    reserve_at_start: usize,
    reserve_after_checkpoint: usize,
    checkpointed: bool,
    /// Each list planned: what it is, and the reserve before and after.
    lists: Vec<(String, usize, usize)>,
}

/// A list's ops by kind, with their bytes, and its estimate of the
/// trees' bytes: for a failure's log line.
fn list_summary(list: &OpList, tree_bytes: u64) -> String {
    let mut kinds: BTreeMap<&'static str, (u32, u64)> = BTreeMap::new();
    for op in &list.ops {
        let (k, b) = match op {
            Op::AssertRevision(_) | Op::AssertExists | Op::AssertAbsent => ("assert", 0),
            Op::Touch => ("touch", 0),
            Op::Write { data, .. } => ("write", data.len() as u64),
            Op::Zero { .. } => ("zero", 0),
            Op::Truncate(_) => ("truncate", 0),
            Op::SetAttr(k, v) => ("setattr", (k.len() + v.len()) as u64),
            Op::RmAttr(_) => ("rmattr", 0),
            Op::KvPut(k, v) => ("kvput", (k.len() + v.len()) as u64),
            Op::KvDel(_) => ("kvdel", 0),
            Op::KvDelRange(..) => ("kvdelrange", 0),
            Op::Delete => ("delete", 0),
            Op::Absorb(_) => ("absorb", 0),
            Op::Take(_) => ("take", 0),
            Op::Refer { .. } => ("refer", 0),
        };
        let e = kinds.entry(k).or_default();
        e.0 += 1;
        e.1 += b;
    }
    let mut out: Vec<String> = kinds
        .iter()
        .map(|(k, (n, b))| format!("{k} x{n} {b} B"))
        .collect();
    out.push(format!("est {tree_bytes} B"));
    out.join(", ")
}

/// What one tree's staging changed in deep scrub's map (I536): whether it
/// is the metadata tree, the pages it retired, and the links it wrote.
type LinksDelta = (bool, Vec<u64>, Vec<(u64, Option<u32>)>);

/// The links a checkpoint's staged pages make (I536): each page with the
/// checksum its parent records for it where links keep them (format 6,
/// D452), its seal; a metadata tree's value-chain pages are found from
/// their leaves, not listed.
fn written_links(
    pages: &[(u64, crate::WriteBuf)],
    meta: bool,
    child_crcs: bool,
) -> Vec<(u64, Option<u32>)> {
    use crate::tree::page;
    pages
        .iter()
        .filter_map(|(off, b)| {
            let pno = off / page::PAGE as u64;
            if meta && page::parse(b, pno).is_ok_and(|h| h.kind == page::Kind::Overflow) {
                return None;
            }
            Some((pno, child_crcs.then(|| page::sealed_with(b))))
        })
        .collect()
}

const SUPER_MAGIC3: u64 = 0x4853_5348_5244_3033; // "HSSHRD03"
/// A shard whose object metadata is in its metadata tree too (HS22 X3,
/// D439): the superblock also names that tree's root.
const SUPER_MAGIC4: u64 = 0x4853_5348_5244_3034; // "HSSHRD04"
/// A shard whose block-map tree's leaves carry every mapped block's
/// checksum, with no checksum table (format 5, D449, D450); it has a
/// metadata tree too.
const SUPER_MAGIC5: u64 = 0x4853_5348_5244_3035; // "HSSHRD05"
/// A format-5 shard whose trees' links carry the checksums of the pages
/// they name (format 6, D452): the superblock also carries each tree's top
/// page's checksum.
const SUPER_MAGIC6: u64 = 0x4853_5348_5244_3036; // "HSSHRD06"
const LOG_MAGIC: u32 = 0x4853_4c47; // "HSLG"
/// A checkpoint of one blob of objects (I33), read from devices written
/// before paged checkpoints.
const CKPT_MAGIC: u64 = 0x4853_434b_5054_3033; // "HSCKPT03"
const DIR_MAGIC: u64 = 0x4853_434b_4449_5231; // "HSCKDIR1"
/// A paged checkpoint's directory, and one page (D105).
const DIR2_MAGIC: u64 = 0x4853_434b_4449_5232; // "HSCKDIR2"
const PAGE_MAGIC: u64 = 0x4853_434b_5047_3031; // "HSCKPG01"
/// Where the second copy of a checkpoint's directory is (D269): after the
/// superblock's checksum, with a checksum of its own, so builds from before
/// it read the superblock as before and leave the copy alone.
const DIR_COPY_MAGIC: u64 = 0x4853_434b_4350_5931; // "HSCKCPY1"
/// Whether every block free at the superblock's checkpoint has been
/// discarded (D545): a record after the superblock's checksum and the
/// directory's copy, with a checksum of its own, which builds from before
/// it read past. Absent or damaged, the shard's free space is discarded
/// whole at the next start, as before.
const DISC_MAGIC: u64 = 0x4853_4449_5343_3031; // "HSDISC01"
/// A checkpoint page is cut once it holds this much: small enough that a
/// change rewrites little, large enough that the directory stays small
/// (about 100 bytes a page).
const PAGE_BYTES: usize = 128 * 1024;
/// Checkpoint bytes written per commit round while a fuzzy checkpoint runs
/// (64 KiB had the best tail latency, 02-benchmarks.md); eight times that once
/// half the log is used, so the checkpoint finishes before it is forced.
const SLICE_BYTES: usize = 64 * 1024;
const LOG_VERSION: u16 = 1;
const HEADER_LEN: usize = 40;
/// Records of the second shard format carry the payload checksum of the
/// record before them (D266), and a word kept zero.
const LOG_VERSION2: u16 = 2;
const HEADER_LEN2: usize = 48;
/// Blocks the second format takes from the end of the log ring for the
/// superblock mirrors (D267).
const MIRRORS: u64 = 2;
/// Writes smaller than this to blocks the object already holds go through
/// the log and are applied in place later (spec/04-decisions.md D22).
pub const DEFER_MAX: usize = 64 * 1024;
/// The longest read one call plans: above the largest whole object read
/// at once (a gateway object is at most 5 GiB), so whole-object reads
/// for scrub and recovery fit; clients' reads are bounded far lower, by
/// a frame's payload. A read's buffer is allocated up front, so its
/// length is bounded before it is.
pub const MAX_READ: u64 = 8 << 30;
/// Objects with at least this many key–value entries and attributes keep
/// their digest until they change ([`Shard::digest`]), as do objects whose
/// block map is in the tree: hashing it reads a checksum-table page per
/// block written out of order, from the device once the table outgrows
/// the page cache (I490).
pub const DIGEST_CACHE_MIN: usize = 1024;
/// At most this many digests are kept; past it the cache starts again.
/// About 150 bytes each: 40 MB at most, for every object of a pilot
/// device (155,000).
const DIGEST_CACHE_MAX: usize = 1 << 18;
/// Pending in-place writes above this many blocks are applied before the
/// next commit, to bound memory.
const PENDING_LIMIT: usize = 16 * 1024;
/// A discard batch takes at most this share of the free space (1/8).
const DISCARD_SHARE: u64 = 8;
/// Checkpoint runs a super block can name.
const MAX_CKPT_RUNS: usize = 200;

/// Where a shard lives on its device, in blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Region {
    pub start: u64,
    pub blocks: u64,
    pub log_blocks: u64,
}

impl Region {
    fn log_start(&self) -> u64 {
        self.start + 2
    }
    fn data_start(&self) -> u64 {
        self.start + 2 + self.log_blocks
    }
    fn data_blocks(&self) -> u64 {
        self.blocks - 2 - self.log_blocks
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Super {
    seq: u64,
    device_id: u128,
    shard: u32,
    salt: u32,
    head_lsn: u64,
    ckpt: Option<Ckpt>,
    /// The second shard format: `chain` is the payload checksum of the
    /// record before `head_lsn`, which the record there names (D266).
    v2: bool,
    chain: u32,
    /// The block-map tree, on a device formatted for it (HS22).
    tree: Option<TreeRec>,
    /// Every block free at `head_lsn` has been discarded (D545): written
    /// only by [`Shard::seal_discards`], never with a checkpoint.
    clean: bool,
}

/// What a superblock records of a shard's block-map tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TreeRec {
    root: crate::tree::map::Root,
    /// The number the next object gets (D435).
    next_number: u64,
    /// The metadata tree (X3), where the shard has one.
    meta: Option<crate::tree::meta::MetaRoot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Ckpt {
    runs: Vec<(u64, u64)>,
    len: u64,
    crc: u32,
    /// The directory's second copy (D269): the same bytes, so the same
    /// length and checksum; empty when it has none.
    copy: Vec<(u64, u64)>,
}

impl Super {
    fn encode(&self) -> AlignedBuf {
        let mut e = Enc::with_capacity(BLOCK);
        // One superblock names both trees' format: a block-map tree with
        // link checksums beside a metadata tree without (or the reverse) is
        // read wrongly whichever it names, so it is never written. A
        // conversion builds both before the checkpoint that names them.
        if let Some(t) = &self.tree
            && let Some(m) = &t.meta
        {
            assert_eq!(
                t.root.child_crcs, m.child_crcs,
                "shard {}: the trees' formats differ",
                self.shard
            );
        }
        let six = self
            .tree
            .is_some_and(|t| t.meta.is_some() && t.root.inline && t.root.child_crcs);
        e.u64(match (self.v2, self.tree.is_some()) {
            (_, true) if six => SUPER_MAGIC6,
            (_, true) if self.tree.is_some_and(|t| t.meta.is_some() && t.root.inline) => {
                SUPER_MAGIC5
            }
            (_, true) if self.tree.is_some_and(|t| t.meta.is_some()) => SUPER_MAGIC4,
            (_, true) => SUPER_MAGIC3,
            (true, false) => SUPER_MAGIC2,
            (false, false) => SUPER_MAGIC,
        })
        .u64(self.seq)
        .u128(self.device_id)
        .u32(self.shard)
        .u32(self.salt)
        .u64(self.head_lsn);
        if self.v2 || self.tree.is_some() {
            e.u32(self.chain);
        }
        if let Some(t) = &self.tree {
            e.u64(t.root.tree)
                .u8(t.root.height)
                .u64(t.root.crcs.root)
                .u8(t.root.crcs.levels)
                .u64(t.root.used.root)
                .u8(t.root.used.levels)
                .u32(t.root.generation)
                .u64(t.next_number);
            if six {
                e.u32(t.root.crc.unwrap_or(0))
                    .u32(t.root.used.crc.unwrap_or(0));
            }
            if let Some(m) = &t.meta {
                e.u64(m.tree).u8(m.height).u32(m.generation);
                if six {
                    e.u32(m.crc.unwrap_or(0));
                }
            }
        }
        match &self.ckpt {
            None => {
                e.bool(false);
            }
            Some(c) => {
                e.bool(true)
                    .u64(c.len)
                    .u32(c.crc)
                    .seq(&c.runs, |e, (s, n)| {
                        e.u64(*s).u64(*n);
                    });
            }
        }
        let crc = crc32c(e.as_slice());
        e.u32(crc);
        if let Some(c) = self.ckpt.as_ref().filter(|c| !c.copy.is_empty()) {
            let at = e.len();
            e.u64(DIR_COPY_MAGIC).seq(&c.copy, |e, (s, n)| {
                e.u64(*s).u64(*n);
            });
            let crc = crc32c(&e.as_slice()[at..]);
            e.u32(crc);
        }
        if self.clean {
            let at = e.len();
            e.u64(DISC_MAGIC).u8(1);
            let crc = crc32c(&e.as_slice()[at..]);
            e.u32(crc);
        }
        assert!(e.len() <= BLOCK);
        AlignedBuf::from_slice(e.as_slice())
    }

    fn decode(buf: &[u8]) -> Option<Self> {
        let mut d = Dec::new(buf);
        let parse = |d: &mut Dec<'_>| -> Result<Super, DecodeError> {
            let (v2, has_tree, has_meta, inline, six) = match d.u64()? {
                SUPER_MAGIC => (false, false, false, false, false),
                SUPER_MAGIC2 => (true, false, false, false, false),
                SUPER_MAGIC3 => (true, true, false, false, false),
                SUPER_MAGIC4 => (true, true, true, false, false),
                SUPER_MAGIC5 => (true, true, true, true, false),
                SUPER_MAGIC6 => (true, true, true, true, true),
                _ => return Err(DecodeError::Magic(0)),
            };
            let seq = d.u64()?;
            let device_id = d.u128()?;
            let shard = d.u32()?;
            let salt = d.u32()?;
            let head_lsn = d.u64()?;
            let chain = if v2 { d.u32()? } else { 0 };
            let tree = if has_tree {
                Some(TreeRec {
                    root: crate::tree::map::Root {
                        tree: d.u64()?,
                        height: d.u8()?,
                        crcs: crate::tree::radix::Radix {
                            root: d.u64()?,
                            levels: d.u8()?,
                            ..Default::default()
                        },
                        used: crate::tree::radix::Radix {
                            root: d.u64()?,
                            levels: d.u8()?,
                            crcs: six,
                            crc: None,
                        },
                        generation: d.u32()?,
                        inline,
                        child_crcs: six,
                        crc: None,
                    },
                    next_number: d.u64()?,
                    meta: None,
                })
            } else {
                None
            };
            let tree = match tree {
                Some(mut t) if six => {
                    t.root.crc = Some(d.u32()?);
                    t.root.used.crc = Some(d.u32()?);
                    Some(t)
                }
                t => t,
            };
            let tree = match (tree, has_meta) {
                (Some(mut t), true) => {
                    t.meta = Some(crate::tree::meta::MetaRoot {
                        tree: d.u64()?,
                        height: d.u8()?,
                        generation: d.u32()?,
                        child_crcs: six,
                        crc: if six { Some(d.u32()?) } else { None },
                    });
                    Some(t)
                }
                (t, _) => t,
            };
            let ckpt = if d.bool()? {
                let len = d.u64()?;
                let crc = d.u32()?;
                let runs = d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?;
                Some(Ckpt {
                    runs,
                    len,
                    crc,
                    copy: Vec::new(),
                })
            } else {
                None
            };
            Ok(Super {
                seq,
                device_id,
                shard,
                salt,
                head_lsn,
                ckpt,
                v2,
                chain,
                tree,
                clean: false,
            })
        };
        let mut s = parse(&mut d).ok()?;
        let end = d.position();
        let crc = d.u32().ok()?;
        if crc32c(&buf[..end]) != crc {
            return None;
        }
        // The directory's copy, if any (D269). A damaged one is no copy:
        // the superblock itself is sound.
        let at = d.position();
        let copy = |d: &mut Dec<'_>| -> Result<Vec<(u64, u64)>, DecodeError> {
            if d.u64()? != DIR_COPY_MAGIC {
                return Err(DecodeError::Magic(0));
            }
            let runs = d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?;
            let end = d.position();
            (crc32c(&buf[at..end]) == d.u32()?)
                .then_some(runs)
                .ok_or(DecodeError::Checksum)
        };
        // Then whether its free space was discarded (D545), after the copy
        // or where the copy would be. A damaged record is no record: the
        // free space is discarded again, which is safe.
        let mut at = d.position();
        if let Ok(runs) = copy(&mut d) {
            if let Some(c) = s.ckpt.as_mut() {
                c.copy = runs;
            }
            at = d.position();
        }
        let mut d = Dec::new(buf.get(at..)?);
        let clean = |d: &mut Dec<'_>| -> Result<bool, DecodeError> {
            if d.u64()? != DISC_MAGIC {
                return Err(DecodeError::Magic(0));
            }
            let flags = d.u8()?;
            let end = d.position();
            (crc32c(&buf[at..at + end]) == d.u32()?)
                .then_some(flags & 1 == 1)
                .ok_or(DecodeError::Checksum)
        };
        s.clean = clean(&mut d).unwrap_or(false);
        Some(s)
    }
}

/// Where a checkpoint page is (D105).
#[derive(Debug, Clone, PartialEq, Eq)]
struct PageLoc {
    runs: Vec<(u64, u64)>,
    len: u64,
    crc: u32,
}

/// Freed extents on their way to a discard (D275), by generation: `next`
/// (freed since the running checkpoint began) moves to `sealing` when one
/// begins, and `sealing` to `ready` once it is named, so discards go out
/// in batches after each checkpoint, merged into long runs. A block is
/// freed only once the commit that frees it is durable, and recovery
/// drops only a commit never acknowledged, so a freed block is never
/// needed again; what keeps a discard safe is that only the parts still
/// free are discarded ([`Shard::take_discards`]). Each is merged runs,
/// start to length, in blocks.
#[derive(Default)]
struct Discards {
    next: BTreeMap<u64, u64>,
    sealing: BTreeMap<u64, u64>,
    ready: BTreeMap<u64, u64>,
    /// What the last checkpoint's superblock freed (the pages and
    /// directory it replaced): ready once another superblock names a
    /// checkpoint, the next one's or [`Shard::seal_discards`]'s copy, so
    /// both slots name one that doesn't need them.
    after_seal: BTreeMap<u64, u64>,
    /// Blocks taken for discards not yet done.
    taken: u64,
    /// What was freed while the last checkpoint was written, which its
    /// pages may already show (paged checkpoints, D105): replay from it
    /// can't tell, so a superblock isn't clean while any waits (D545).
    /// Discarded as `next` is, after the next checkpoint.
    window: BTreeMap<u64, u64>,
}

/// Adds `[s, s + n)` to merged runs.
fn add_run(runs: &mut BTreeMap<u64, u64>, mut s: u64, mut n: u64) {
    if n == 0 {
        return;
    }
    if let Some((&ps, &pn)) = runs.range(..=s).next_back()
        && ps + pn >= s
    {
        n = (s + n).max(ps + pn) - ps;
        s = ps;
        runs.remove(&ps);
    }
    while let Some((&ns, &nn)) = runs.range(s..).next()
        && ns <= s + n
    {
        n = (s + n).max(ns + nn) - s;
        runs.remove(&ns);
    }
    runs.insert(s, n);
}

fn merge_runs(into: &mut BTreeMap<u64, u64>, from: BTreeMap<u64, u64>) {
    for (s, n) in from {
        add_run(into, s, n);
    }
}

/// Where a checkpoint is on the device ([`Shard::checkpoint_layout`]), as
/// runs of blocks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointLayout {
    pub directory: Vec<(u64, u64)>,
    /// The directory's second copy (D269); empty without one.
    pub directory_copy: Vec<(u64, u64)>,
    pub pages: Vec<Vec<(u64, u64)>>,
}

/// A fuzzy checkpoint being written (01-implementation-notes.md I33): only
/// the pages changed since the last one began (D105).
struct Fuzzy {
    /// Log position replay will start from once this checkpoint is named,
    /// and the checksum the record there chains to (D266).
    start_lsn: u64,
    start_chain: u32,
    next_revision: u64,
    next_group: u64,
    /// Changed pages still to write, by bound, in key order.
    todo: std::collections::VecDeque<Option<ObjKey>>,
    /// The page being written.
    cur: Option<Cur>,
    /// Pages written, by bound.
    written: BTreeMap<Option<ObjKey>, PageLoc>,
    /// Pages of the last checkpoint this one replaces or drops.
    replaced: Vec<Option<ObjKey>>,
    /// The block-map tree as of `start_lsn` (HS22): its pages are durable
    /// from the start, so replay from `start_lsn` applies every record over
    /// exactly the tree it followed.
    tree_root: Option<crate::tree::map::Root>,
    /// The metadata tree as of `start_lsn` (X3).
    meta_root: Option<crate::tree::meta::MetaRoot>,
}

/// A checkpoint whose pages and directory are written and whose
/// superblock is next: its writer writes and flushes the superblock once
/// the round's writes are durable, and [`Shard::seal_done`] then moves the
/// log's head and frees what it replaced.
struct Seal {
    /// The superblock, by byte offset: its slot, then in the second format
    /// its mirror (D267).
    sup: Vec<(u64, AlignedBuf)>,
    seq: u64,
    head_lsn: u64,
    ckpt: Ckpt,
    pages: BTreeMap<Option<ObjKey>, PageLoc>,
    /// Extents of the pages it replaced, freed once it is named.
    free: Vec<(u64, u64)>,
    /// The superblock, for [`Shard::seal_discards`] to name again.
    rec: Super,
}

/// A changed page being written. It is cut into pieces of about
/// `page_bytes`, each a page of its own; an empty page other than the
/// first is dropped, its range joining the page before.
struct Cur {
    /// The page's bound, and the bound of the piece being encoded.
    first: Option<ObjKey>,
    piece: Option<ObjKey>,
    /// The next page's bound: where this page ends.
    end: Option<ObjKey>,
    /// The last object encoded; the next slice continues after it.
    last: Option<ObjKey>,
    /// The piece so far, and whether it holds an object.
    buf: Enc,
    objects: bool,
}

/// Objects in a checkpoint are each preceded by 1; 0 ends them.
fn next_object(d: &mut Dec<'_>) -> Result<bool, EngineError> {
    match d.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        v => Err(EngineError::Corrupt(format!("checkpoint record {v}"))),
    }
}

fn page_head() -> Enc {
    let mut e = Enc::new();
    e.u64(PAGE_MAGIC);
    e
}

/// A record as read back from the log.
struct LogRecord {
    lsn: u64,
    group: u64,
    nblocks: u64,
    lists: Vec<RList>,
    /// The payload checksum, which the next record chains to (D266).
    pcrc: u32,
}

/// A log record's header, past its magic, version, LSN and checksum.
struct Header {
    group: u64,
    nblocks: u64,
    plen: usize,
    pcrc: u32,
    /// The payload checksum of the record before (D266); 0 in the first
    /// format.
    prev: u32,
}

/// Where the last open spent its time, phase by phase (M4; 08-engine.md
/// §7.6): for benchmarks and logs.
#[derive(Debug, Clone, Copy, Default)]
pub struct OpenTimes {
    /// Reading and decoding the checkpoint's directory and pages.
    pub checkpoint: std::time::Duration,
    /// Reading the log after the checkpoint.
    pub scan: std::time::Duration,
    /// Copying the index for a replay and applying the records, with the
    /// check that the last group's data reached the media.
    pub replay: std::time::Duration,
    /// Rebuilding the free-space allocator from the index.
    pub allocator: std::time::Duration,
    /// Applying deferred writes and writing the checkpoint at open.
    pub finish: std::time::Duration,
    /// Records replayed.
    pub records: u64,
}

/// A page of deep scrub's list over the index (D452): its page number,
/// the checksum the link to it records (`None` for a page only the last
/// checkpoint names, or where links keep none), whether it is the metadata
/// tree's, and for a value-chain page the leaf that named its chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexPage {
    pub pno: u64,
    pub want: Option<u32>,
    pub meta: bool,
    pub leaf: Option<u64>,
}

/// An index page a call needed and didn't read (D462, #571 R1): its page
/// number, the checksum its parent records for it where known, and
/// whether it is the metadata tree's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexMiss {
    pub pno: u64,
    pub want: Option<u32>,
    pub meta: bool,
}

/// What [`Shard::seal_discards`] did (D545).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscardSeal {
    /// Nothing: something freed before the checkpoint still waits, or a
    /// checkpoint, a commit round or a discard is under way.
    NotNow,
    /// The checkpoint named again: what it freed is ready to discard.
    Named,
    /// The superblock says every block free at its checkpoint is
    /// discarded.
    Clean,
}

/// What deep scrub did about a damaged index page (D453).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexRepair {
    /// Written back to its place from the page cache.
    Rewritten,
    /// A page only the last checkpoint named, made unneeded by a new one.
    Checkpointed,
}

/// Counters, for tests and status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardStats {
    pub objects: u64,
    pub free_blocks: u64,
    pub data_blocks: u64,
    pub log_used_blocks: u64,
    pub log_blocks: u64,
    pub pending_blocks: u64,
    pub checkpoints: u64,
    pub commits: u64,
    pub records: u64,
    /// Size of the last checkpoint (the serialized index), in bytes.
    pub checkpoint_bytes: u64,
    /// Slices written by fuzzy checkpoints, and checkpoints finished
    /// synchronously because the log ran short.
    pub checkpoint_slices: u64,
    pub checkpoint_forced: u64,
    /// Log blocks written since the shard was opened.
    pub log_blocks_written: u64,
    /// Checkpoint bytes written (pages and directories) since opened.
    pub checkpoint_bytes_written: u64,
    /// Pages of the last checkpoint, and pages written since opened (D105).
    pub checkpoint_pages: u64,
    pub checkpoint_pages_written: u64,
    /// The last checkpoint's directory, in bytes: written by every
    /// checkpoint, whatever changed.
    pub checkpoint_directory_bytes: u64,
    /// Damaged checkpoint pages and directories found by scrub since
    /// opened, each rewritten by a checkpoint (D269).
    pub checkpoint_damage: u64,
    /// Index pages deep scrub found damaged since opened (D452), and of
    /// them those written over from the cache and those a checkpoint made
    /// unneeded (D453); the others failed the shard.
    pub index_damage: u64,
    pub index_rewritten: u64,
    pub index_checkpointed: u64,
    /// Freed blocks waiting for a discard, and blocks discarded since
    /// opened (D275).
    pub discard_queued_blocks: u64,
    pub discarded_blocks: u64,
}

/// Totals over the whole index. Computing them walks every block map, so
/// they are separate from [`ShardStats`], which costs nothing to read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexStats {
    /// Extent runs in the index (one per contiguous mapped range).
    pub runs: u64,
    /// Objects whose block map is dense (D43).
    pub dense_objects: u64,
    /// Estimated memory of every block map, in bytes.
    pub map_bytes: u64,
}

/// The log read ahead in large reads while it is scanned at open (D417):
/// a record's header and then its body were each a synchronous read, 8–13 s
/// for a quarter of a 1 GiB log on an NVMe file (02-benchmarks.md,
/// 2026-11-28). The window never reads past `end`, where the ring's pass
/// from the head ends.
struct ReadAhead {
    buf: AlignedBuf,
    /// The LSN of the window's first block, and its blocks.
    at: u64,
    len: u64,
    end: u64,
}

impl ReadAhead {
    /// 16 MiB a read, as [`Shard::header_after`] reads the rest of the ring.
    const CHUNK: u64 = 4096;

    fn new(end: u64) -> Self {
        Self {
            buf: AlignedBuf::zeroed(0),
            at: 0,
            len: 0,
            end,
        }
    }

    /// Log blocks `[lsn, lsn + n)`, which must end by `end`.
    fn blocks(&mut self, sh: &Shard, lsn: u64, n: u64) -> Result<&[u8], EngineError> {
        if lsn < self.at || lsn + n > self.at + self.len {
            let len = n.max(Self::CHUNK).min(self.end - lsn);
            if self.buf.len() < len as usize * BLOCK {
                self.buf = AlignedBuf::zeroed(len as usize * BLOCK);
            }
            sh.read_log_into(lsn, &mut self.buf[..len as usize * BLOCK])?;
            (self.at, self.len) = (lsn, len);
        }
        let off = (lsn - self.at) as usize * BLOCK;
        Ok(&self.buf[off..off + n as usize * BLOCK])
    }
}

/// One shard of a device.
/// One round of a commit, planned by [`Shard::commit_begin`] and waiting
/// for its writes (I199).
pub struct Round {
    /// Data extents and the log record, by byte offset on the device.
    writes: Vec<(u64, WriteBuf)>,
    /// Log blocks the record takes; 0 when nothing in the round changed.
    nblocks: u64,
    freed: Vec<(u64, u64)>,
    results: Vec<Result<Committed, OpError>>,
    /// A checkpoint the round completes, named after its writes.
    seal: Option<Seal>,
}

impl Round {
    /// The writes to make, by byte offset, which the caller then owns: an
    /// asynchronous writer keeps them until the device is done with them.
    /// They include the shard's upkeep (checkpoint pages, deferred writes
    /// applied in place), so that no commit round writes in the shard's
    /// own device calls. Empty when the round changed nothing, and then
    /// nothing is flushed.
    pub fn take_writes(&mut self) -> Vec<(u64, WriteBuf)> {
        std::mem::take(&mut self.writes)
    }

    /// The superblock of a checkpoint the round completes, by byte
    /// offset (its slot, then its mirror in the second format, D267):
    /// written and flushed only once the writes above are durable, before
    /// [`Shard::commit_end`].
    pub fn take_seal(&mut self) -> Option<Vec<(u64, AlignedBuf)>> {
        let s = self.seal.as_mut()?;
        Some(std::mem::take(&mut s.sup))
    }
}

pub struct Shard {
    dev: Arc<dyn BlockDev>,
    region: Region,
    open_times: OpenTimes,
    /// The second shard format (D266, D267, D270): chained log records,
    /// superblock mirrors at the end of the log ring, dense block maps
    /// relative to the data start.
    v2: bool,
    /// Whether its tree may hold references to content objects (format 7,
    /// [`Shard::allow_references`]).
    refs: bool,
    /// Blocks of the log ring that hold records: the region's, less the
    /// mirrors in the second format.
    ring: u64,
    /// The payload checksum of the last record written, which the next one
    /// names (D266).
    chain: u32,
    device_id: u128,
    shard: u32,
    index: Index,
    alloc: Allocator,
    /// The block-map tree on a device formatted for it (HS22, D436), and
    /// the pages it takes new ones from: drawn from `alloc` before each
    /// round, and given back what checkpoints free.
    tree: Option<crate::tree::SharedTree>,
    tree_pages: std::rc::Rc<std::cell::RefCell<Vec<u64>>>,
    /// What the round being planned drew from `tree_pages`, to say why
    /// when the trees run out of pages in it (I529).
    round_note: RoundNote,
    /// Why the shard failed, where more is known than the error: the
    /// round's draws on the trees' pages when they ran out (I529).
    failure_note: Option<String>,
    /// The metadata tree, on a device with metadata trees (X3, D439).
    meta: Option<crate::tree::SharedMeta>,
    /// Bytes the trees' page caches may hold (D442): three quarters for
    /// the block-map tree, a quarter for the metadata tree.
    index_cache: u64,
    /// Deferred in-place writes not yet applied (physical block -> data).
    pending: BTreeMap<u64, Box<[u8]>>,
    /// Deferred writes being applied in the round in flight, read from
    /// here until they are on the device.
    applying: BTreeMap<u64, Box<[u8]>>,
    /// More deferred blocks than this are applied in the next round.
    pending_limit: usize,
    /// Writes upkeep made, which the next round's writer makes, or
    /// [`Shard::write_staged`] in the shard's own device calls: deferred
    /// blocks in place, and the checkpoint in progress's pages and
    /// directory (dropped with it if it is abandoned).
    staged: Vec<(u64, AlignedBuf)>,
    staged_ckpt: Vec<(u64, AlignedBuf)>,
    /// The trees' pages a checkpoint's start staged (D444): written with
    /// the next round, before the superblock that names them, and kept
    /// even when the checkpoint is abandoned, since the pages' cache has
    /// let them go.
    staged_tree: Vec<(u64, WriteBuf)>,
    /// A checkpoint ready to be named.
    sealing: Option<Seal>,
    salt: u32,
    super_seq: u64,
    head_lsn: u64,
    tail_lsn: u64,
    next_group: u64,
    next_revision: u64,
    ckpt: Option<Ckpt>,
    poisoned: bool,
    /// How far a conversion to the tree got, for the log when it fails.
    converted: (&'static str, u64, u64),
    /// A round begun by [`Shard::commit_begin`] waits for its writes.
    in_flight: bool,
    /// Physical extents allocated in the current commit round. A write is
    /// never deferred onto them: recovery checks the last round's new
    /// extents against the checksums their `Map` recorded, which an
    /// in-place write of the same round would contradict.
    round_fresh: BTreeMap<u64, u64>,
    /// Writes smaller than this onto blocks the object holds are deferred.
    defer_max: usize,
    /// The current checkpoint's pages, by bound (the superblock names
    /// their directory, `ckpt`).
    pages: BTreeMap<Option<ObjKey>, PageLoc>,
    /// The blob of a checkpoint from before pages, freed once a paged one
    /// replaces it.
    legacy_blob: Vec<(u64, u64)>,
    /// Digests of large objects at the revision they were taken
    /// ([`Shard::digest`]): hashing a table of hundreds of megabytes takes
    /// the reactor for most of a second, and backfill and scrub ask again
    /// and again while it doesn't change.
    digests: std::cell::RefCell<HashMap<ObjKey, (u64, u64)>>,
    page_bytes: usize,
    ckpt_pages_written: u64,
    /// A checkpoint found no room and was abandoned: changes that take
    /// space are refused until one completes (it is retried once the room
    /// it needs is free).
    ckpt_stalled: bool,
    /// Thousandths of the data region past which changes that grow the
    /// used space are refused (04-decisions.md D27); 0: none.
    full_ratio: u16,
    /// A fuzzy checkpoint in progress.
    fuzzy: Option<Fuzzy>,
    slice_bytes: usize,
    opened_lsn: u64,
    ckpt_written: u64,
    /// Opening read the checkpoint directory's second copy (D269).
    directory_copy_read: bool,
    /// Deep scrub's list of the index's pages, each with the checksum its
    /// parent records and whether it is the metadata tree's (D452): made
    /// at the start of a pass.
    index_scrub: Vec<IndexPage>,
    /// The current trees' links, page to (checksum, metadata tree's), as of
    /// the checkpoint count beside them: what a page that fails its first
    /// check is looked up in, made again only after a checkpoint.
    index_now: (u64, HashMap<u64, (Option<u32>, bool)>),
    /// Checkpoints that staged the trees' pages: `index_now` is current
    /// when its first element equals it (I536).
    link_gen: u64,
    /// Times deep scrub walked the trees for `index_now` (I536).
    index_links_built: u64,
    /// Inside [`Shard::without_index_reads`]: nothing may change (D462).
    no_index_reads: bool,
    /// Damaged checkpoint pages and directories scrub found (D269).
    checkpoint_damage: u64,
    /// Index pages deep scrub found damaged (D452), and of them those it
    /// wrote over from the cache or made unneeded by a checkpoint (D453).
    index_damage: u64,
    index_rewritten: u64,
    index_checkpointed: u64,
    /// Freed blocks to discard (D275); `None`: off.
    discards: Option<Discards>,
    /// The superblock last written, which [`Shard::seal_discards`] names
    /// again; and whether this open found a clean one (D545).
    cur_super: Option<Super>,
    opened_clean: bool,
    /// Blocks discarded since opened.
    discarded: u64,
    checkpoint_slices: u64,
    checkpoint_forced: u64,
    checkpoints: u64,
    commits: u64,
    records: u64,
    /// Reads in flight on the device ([`Shard::read_begin`]), by the
    /// generation they began in: extents freed since may still be read,
    /// so they wait in `held` until those reads end (D190).
    reads: BTreeMap<u64, usize>,
    read_gen: u64,
    /// Extents freed while reads were in flight, by the generation they
    /// were freed in.
    held: std::collections::VecDeque<(u64, Vec<(u64, u64)>)>,
}

/// A read planned by [`Shard::read_begin`]: the device reads to make into
/// its buffer, then [`ReadPlan::finish`] checks their checksums. The shard
/// keeps the extents it reads until [`Shard::read_end`].
pub struct ReadPlan {
    generation: u64,
    out: AlignedBuf,
    lb0: u64,
    /// (byte offset on the device, offset in `out`, length) of each run.
    ios: Vec<(u64, usize, usize)>,
    crcs: Vec<(u64, u32)>,
    /// Blocks in content objects (format 7): (first logical block,
    /// reference), maximal. Their part of the buffer is left for the
    /// caller.
    refs: Vec<(u64, crate::Reference)>,
    /// The pool of the object read: where its content objects are.
    pool: u32,
}

impl ReadPlan {
    /// The device reads to make, as (byte offset on the device, offset in
    /// the buffer, length); empty when every block was a hole or in
    /// memory.
    pub fn ios(&self) -> &[(u64, usize, usize)] {
        &self.ios
    }

    /// Takes the buffer the reads land in, for a caller that hands it to
    /// the device and gives it back to [`ReadPlan::finish`].
    pub fn take_buf(&mut self) -> AlignedBuf {
        std::mem::replace(&mut self.out, AlignedBuf::zeroed(0))
    }

    /// The blocks of the read that are in content objects (dedup, format
    /// 7), as (first logical block, reference): the caller reads them
    /// there, into their part of the buffer, which the shard leaves.
    pub fn references(&self) -> &[(u64, crate::Reference)] {
        &self.refs
    }

    /// Takes [`ReadPlan::references`]: a caller that reads them itself
    /// does so before [`ReadPlan::finish`], which otherwise refuses the
    /// read, never answering a reference's blocks as zeros.
    pub fn take_references(&mut self) -> Vec<(u64, crate::Reference)> {
        std::mem::take(&mut self.refs)
    }

    /// The pool of the object read, whose content objects its references
    /// name (34-dedup.md §37.10.1).
    pub fn pool(&self) -> u32 {
        self.pool
    }

    /// The first logical block of the read.
    pub fn first_block(&self) -> u64 {
        self.lb0
    }

    fn untaken(&self) -> Result<(), EngineError> {
        match self.refs.first() {
            Some(&(lblock, _)) => Err(EngineError::Referenced { lblock }),
            None => Ok(()),
        }
    }

    /// The data, once the device reads into `buf` are done, with every
    /// block read from the device checked against its CRC.
    pub fn finish(self, buf: AlignedBuf) -> Result<AlignedBuf, EngineError> {
        self.untaken()?;
        for &(lb, crc) in &self.crcs {
            let at = ((lb - self.lb0) as usize) * BLOCK;
            if crc32c(&buf[at..at + BLOCK]) != crc {
                return Err(EngineError::Checksum { lblock: lb });
            }
        }
        Ok(buf)
    }

    /// [`ReadPlan::finish`], with the CRC of each 4 KiB block of the
    /// data, as an answer to a read carries them. A block read from the
    /// device has the CRC it was just checked against, not one computed
    /// again: whatever happens to the bytes from here on, the reader's
    /// own check finds it. A hole's, or that of a block still in memory,
    /// is computed here.
    pub fn finish_crcs(self, buf: AlignedBuf) -> Result<(AlignedBuf, Vec<u32>), EngineError> {
        self.untaken()?;
        let mut known: Vec<Option<u32>> = vec![None; buf.len() / BLOCK];
        for &(lb, crc) in &self.crcs {
            let i = (lb - self.lb0) as usize;
            if crc32c(&buf[i * BLOCK..(i + 1) * BLOCK]) != crc {
                return Err(EngineError::Checksum { lblock: lb });
            }
            known[i] = Some(crc);
        }
        let crcs = known
            .iter()
            .enumerate()
            .map(|(i, c)| c.unwrap_or_else(|| crc32c(&buf[i * BLOCK..(i + 1) * BLOCK])))
            .collect();
        Ok((buf, crcs))
    }
}

/// Whether `blk` starts like a shard superblock of either format: a device
/// whose own superblock copies are gone still has its shards (D271).
pub(crate) fn holds_super(blk: &[u8]) -> bool {
    blk.get(..8)
        .map(|m| u64::from_le_bytes(m.try_into().unwrap()))
        .is_some_and(|m| {
            m == SUPER_MAGIC
                || m == SUPER_MAGIC2
                || m == SUPER_MAGIC3
                || m == SUPER_MAGIC4
                || m == SUPER_MAGIC5
        })
}

/// Parses a record header of the second format (`v2`) or the first: its
/// LSN, header checksum and the rest. Neither checksum is checked.
fn parse_header(blk: &[u8], v2: bool) -> Option<(u64, u32, Header)> {
    let mut d = Dec::new(blk);
    let r = (|| -> Result<_, DecodeError> {
        let magic = d.u32()?;
        let version = d.u16()?;
        let _flags = d.u16()?;
        let rlsn = d.u64()?;
        let group = d.u64()?;
        let nblocks = d.u32()? as u64;
        let plen = d.u32()? as usize;
        let pcrc = d.u32()?;
        let prev = if v2 {
            let prev = d.u32()?;
            let _zero = d.u32()?;
            prev
        } else {
            0
        };
        let hcrc = d.u32()?;
        let h = Header {
            group,
            nblocks,
            plen,
            pcrc,
            prev,
        };
        Ok((magic, version, rlsn, hcrc, h))
    })();
    let (magic, version, rlsn, hcrc, h) = r.ok()?;
    let want = if v2 { LOG_VERSION2 } else { LOG_VERSION };
    (magic == LOG_MAGIC && version == want).then_some((rlsn, hcrc, h))
}

/// Blocks of a region's log ring that hold records (D267).
fn ring_blocks(region: &Region, v2: bool) -> u64 {
    region.log_blocks - if v2 { MIRRORS } else { 0 }
}

/// Byte offsets of superblock `seq`: its slot, and in the second format its
/// mirror at the end of the log ring (D267).
fn super_slots(region: &Region, v2: bool, seq: u64) -> Vec<u64> {
    let mut at = vec![(region.start + seq % 2) * BLOCK as u64];
    if v2 {
        at.push((region.log_start() + ring_blocks(region, true) + seq % 2) * BLOCK as u64);
    }
    at
}

/// The seed `crc` was computed from over `data`. CRC32C is affine in its
/// seed, so the seed solves 32 equations over GF(2); `None` if none does.
fn crc_seed(data: &[u8], crc: u32) -> Option<u32> {
    let base = crc32c_append(0, data);
    // By leading bit: what a combination of seed bits changes, and the
    // combination.
    let mut basis: [Option<(u32, u32)>; 32] = [None; 32];
    let reduce = |basis: &[Option<(u32, u32)>; 32], mut v: u32, mut c: u32| {
        for bit in (0..32).rev() {
            if v >> bit & 1 == 1
                && let Some((bv, bc)) = basis[bit]
            {
                v ^= bv;
                c ^= bc;
            }
        }
        (v, c)
    };
    for i in 0..32 {
        let (v, c) = reduce(&basis, crc32c_append(1 << i, data) ^ base, 1 << i);
        if v != 0 {
            basis[31 - v.leading_zeros() as usize] = Some((v, c));
        }
    }
    let (v, c) = reduce(&basis, crc ^ base, 0);
    (v == 0).then_some(c)
}

fn random_u32() -> u32 {
    let mut v = 0u32;
    // SAFETY: getrandom writes at most 4 bytes into `v`, which outlives the call.
    let r = unsafe { libc::getrandom(&mut v as *mut u32 as *mut libc::c_void, 4, 0) };
    if r == 4 {
        v
    } else {
        // Fall back to the clock; the salt guards against stale blocks, not
        // against an adversary who can predict it.
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        (t.as_nanos() as u32) ^ std::process::id()
    }
}

impl Shard {
    /// Formats an empty shard in `region`, in the second format.
    pub fn format(
        dev: Arc<dyn BlockDev>,
        region: Region,
        device_id: u128,
        shard: u32,
    ) -> Result<(), EngineError> {
        Self::format_as(dev, region, device_id, shard, true)
    }

    /// Formats an empty shard in `region`, in the second format (`v2`) or
    /// the first.
    pub fn format_as(
        dev: Arc<dyn BlockDev>,
        region: Region,
        device_id: u128,
        shard: u32,
        v2: bool,
    ) -> Result<(), EngineError> {
        Self::format_with(
            dev, region, device_id, shard, v2, false, false, false, false,
        )
    }

    /// Formats an empty shard, with its block maps in a tree when `tree`
    /// (HS22, D436; second format only), its metadata in one when `meta`,
    /// the tree's checksums in its leaves when `inline` (format 5, D449;
    /// with both trees) and its links with their pages' checksums when
    /// `child_crcs` (format 6, D452; with format 5).
    #[allow(clippy::too_many_arguments)]
    pub fn format_with(
        dev: Arc<dyn BlockDev>,
        region: Region,
        device_id: u128,
        shard: u32,
        v2: bool,
        tree: bool,
        meta: bool,
        inline: bool,
        child_crcs: bool,
    ) -> Result<(), EngineError> {
        assert!(v2 || !tree, "the tree needs the second shard format");
        assert!(tree || !meta, "the metadata tree needs the block-map tree");
        assert!(meta || !inline, "format 5 has both trees");
        assert!(inline || !child_crcs, "format 6 is format 5's layout");
        let tree = tree.then(|| TreeRec {
            root: crate::tree::map::Root {
                crcs: crate::tree::radix::Radix::new(region.start + region.blocks),
                used: crate::tree::radix::Radix::bitmap(region.start + region.blocks, child_crcs),
                inline,
                child_crcs,
                ..Default::default()
            },
            next_number: 1,
            meta: meta.then(|| crate::tree::meta::MetaRoot {
                child_crcs,
                ..Default::default()
            }),
        });
        let s = Super {
            seq: 1,
            device_id,
            shard,
            salt: random_u32(),
            head_lsn: 0,
            ckpt: None,
            v2,
            chain: 0,
            tree,
            clean: false,
        };
        let buf = s.encode();
        let zero = AlignedBuf::zeroed(BLOCK);
        // In the slot its number names, as every later superblock is, so
        // the first checkpoint's goes beside it instead of over it.
        let mut io = vec![];
        for (at, b) in super_slots(&region, v2, s.seq)
            .into_iter()
            .zip([&buf, &buf])
        {
            io.push((at, &b[..]));
        }
        for at in super_slots(&region, v2, s.seq + 1) {
            io.push((at, &zero[..]));
        }
        io.push((region.log_start() * BLOCK as u64, &zero[..]));
        dev.write_batch(&io)?;
        dev.flush()?;
        Ok(())
    }

    /// Opens a shard of the second format: recovers it from its checkpoint
    /// and log, then writes a fresh checkpoint under a new salt.
    pub fn open(
        dev: Arc<dyn BlockDev>,
        region: Region,
        device_id: u128,
        shard: u32,
    ) -> Result<Self, EngineError> {
        Self::open_as(dev, region, device_id, shard, true)
    }

    /// Opens a shard of the second format (`v2`) or the first.
    pub fn open_as(
        dev: Arc<dyn BlockDev>,
        region: Region,
        device_id: u128,
        shard: u32,
        v2: bool,
    ) -> Result<Self, EngineError> {
        // Both slots, and in the second format their mirrors (D267).
        let at: Vec<u64> = [1, 2]
            .into_iter()
            .flat_map(|seq| super_slots(&region, v2, seq))
            .collect();
        let mut bufs: Vec<AlignedBuf> = at.iter().map(|_| AlignedBuf::zeroed(BLOCK)).collect();
        let mut reads: Vec<(u64, &mut [u8])> = at
            .iter()
            .copied()
            .zip(bufs.iter_mut().map(|b| &mut b[..]))
            .collect();
        dev.read_batch(&mut reads)?;
        let supers: Vec<Super> = bufs
            .iter()
            .filter_map(|b| Super::decode(b))
            .filter(|s| s.device_id == device_id && s.shard == shard && s.v2 == v2)
            .collect();
        let unreadable = supers.len() < at.len();
        let sup = supers
            .into_iter()
            .max_by_key(|s| s.seq)
            // Formatting writes every shard before the device superblock,
            // so a shard without one is damaged, not blank.
            .ok_or_else(|| EngineError::Corrupt(format!("shard {shard}: no valid superblock")))?;

        let mut sh = Shard {
            refs: false,
            dev,
            region,
            v2,
            ring: ring_blocks(&region, v2),
            chain: sup.chain,
            device_id,
            shard,
            index: Index::default(),
            alloc: Allocator::default(),
            pending: BTreeMap::new(),
            applying: BTreeMap::new(),
            pending_limit: PENDING_LIMIT,
            staged: Vec::new(),
            staged_ckpt: Vec::new(),
            staged_tree: Vec::new(),
            sealing: None,
            salt: sup.salt,
            super_seq: sup.seq,
            head_lsn: sup.head_lsn,
            tail_lsn: sup.head_lsn,
            next_group: 1,
            next_revision: 1,
            digests: Default::default(),
            ckpt: sup.ckpt.clone(),
            poisoned: false,
            converted: ("", 0, 0),
            in_flight: false,
            round_fresh: BTreeMap::new(),
            defer_max: DEFER_MAX,
            pages: BTreeMap::new(),
            legacy_blob: Vec::new(),
            page_bytes: PAGE_BYTES,
            ckpt_pages_written: 0,
            ckpt_stalled: false,
            full_ratio: 0,
            fuzzy: None,
            slice_bytes: SLICE_BYTES,
            opened_lsn: 0,
            ckpt_written: 0,
            directory_copy_read: false,
            index_scrub: Vec::new(),
            index_now: (u64::MAX, HashMap::new()),
            link_gen: 0,
            index_links_built: 0,
            no_index_reads: false,
            checkpoint_damage: 0,
            index_damage: 0,
            index_rewritten: 0,
            index_checkpointed: 0,
            discards: None,
            cur_super: Some(sup.clone()),
            opened_clean: false,
            discarded: 0,
            checkpoint_slices: 0,
            checkpoint_forced: 0,
            checkpoints: 0,
            commits: 0,
            records: 0,
            reads: BTreeMap::new(),
            read_gen: 0,
            held: Default::default(),
            open_times: OpenTimes::default(),
            tree: None,
            tree_pages: Default::default(),
            round_note: RoundNote::default(),
            failure_note: None,
            meta: None,
            index_cache: INDEX_CACHE,
        };
        let mut t = std::time::Instant::now();
        let lap = |t: &mut std::time::Instant| {
            let d = t.elapsed();
            *t = std::time::Instant::now();
            d
        };
        if let Some(c) = &sup.ckpt {
            sh.load_checkpoint(c)?;
        }
        sh.index.base = sh.dense_base();
        if let Some(t) = sup.tree {
            sh.attach_tree(t);
            sh.load_meta()?;
        }
        sh.open_times.checkpoint = lap(&mut t);
        let mut records = sh.scan_log()?;
        sh.open_times.scan = lap(&mut t);
        // Records are written only under a salt a durable superblock names,
        // so a whole record under another salt where the log stops means the
        // newer superblock was lost, not torn (D267).
        let stop = records.last().map_or(sh.head_lsn, |r| r.lsn + r.nblocks);
        if unreadable && sh.head_lsn + sh.ring > stop && sh.foreign_record(stop)? {
            return Err(EngineError::Corrupt(format!(
                "shard {shard}: a superblock is unreadable and the log at LSN {stop} \
                 holds a record its salt doesn't name"
            )));
        }
        let (mut base_index, base_rev, base_group) = (
            std::mem::take(&mut sh.index),
            sh.next_revision,
            sh.next_group,
        );
        // Replay, then check the last group's new data; if some didn't reach
        // the media, drop that record and everything after it, and replay
        // again from the checkpoint. The checkpoint's index is copied only
        // for a replay, which may need it again: a copy of a large index
        // takes seconds (I188).
        let mut dropped = Vec::new();
        let mut pass = 0;
        let mut fx = loop {
            sh.index = if pass > 0 && sh.tree.is_some() {
                // The tree holds the first pass's changes: read the
                // checkpoint and the tree's root again instead (a copy
                // would share the tree).
                if let Some(c) = &sup.ckpt {
                    sh.load_checkpoint(c)?;
                } else {
                    sh.index = Index::default();
                }
                sh.index.base = sh.dense_base();
                sh.attach_tree(sup.tree.expect("a shard with a tree"));
                sh.load_meta()?;
                std::mem::take(&mut sh.index)
            } else if records.is_empty() || sh.tree.is_some() {
                std::mem::take(&mut base_index)
            } else {
                base_index.clone()
            };
            pass += 1;
            if sh.tree.is_some() {
                sh.provisional_tree_pages(&records)?;
            }
            sh.next_revision = base_rev;
            sh.next_group = base_group;
            sh.tail_lsn = sh.head_lsn;
            let mut fx = Effects::default();
            for r in &records {
                for l in &r.lists {
                    sh.index.apply(l, &mut fx);
                    for op in &l.ops {
                        if let ROp::SetRevision(v) = op {
                            sh.next_revision = sh.next_revision.max(v + 1);
                        }
                    }
                }
                sh.next_group = sh.next_group.max(r.group + 1);
                sh.tail_lsn = r.lsn + r.nblocks;
            }
            match sh.first_unwritten(&records, &fx)? {
                None => break fx,
                Some(i) => dropped.extend(records.drain(i..).map(|r| r.lsn)),
            }
        };
        // The next record names the last one kept (D266).
        sh.chain = records.last().map_or(sup.chain, |r| r.pcrc);
        sh.index.settle_tentative(&mut fx);
        sh.pending = fx.pending;
        sh.open_times.records = records.len() as u64;
        sh.open_times.replay = lap(&mut t);
        sh.rebuild_allocator()?;
        sh.open_times.allocator = lap(&mut t);
        sh.apply_deferred()?;
        // Records dropped above would replay under the old salt if the
        // shard keeps it, and look like damage (D266, D267) otherwise.
        if !dropped.is_empty() {
            let zero = AlignedBuf::zeroed(BLOCK);
            let io: Vec<(u64, &[u8])> = dropped
                .iter()
                .map(|l| (sh.log_pos(*l), &zero[..]))
                .collect();
            sh.dev.write_batch(&io)?;
            sh.dev.flush()?;
        }
        // A clean superblock (D545): the space free at its checkpoint was
        // discarded, so only what the log freed since is queued, and what
        // this open's checkpoint frees. What the run before wrote after
        // that checkpoint and nothing named (a commit never acknowledged,
        // a checkpoint's pages or tree pages not yet named) isn't known
        // here and waits until it is written again: a drive's spare area,
        // never data.
        if sup.clean {
            let mut d = Discards::default();
            for &(s, n) in &fx.freed {
                add_run(&mut d.next, s, n);
            }
            sh.discards = Some(d);
            sh.opened_clean = true;
        }
        let salt = sh.salt;
        sh.salt = random_u32();
        if let Err(e) = sh.checkpoint() {
            if !matches!(e, EngineError::NoSpace) {
                return Err(e);
            }
            // A full shard opens without its fresh checkpoint: it keeps
            // the salt its superblock names, so the records it writes
            // replay.
            sh.poisoned = false;
            sh.salt = salt;
        }
        sh.opened_lsn = sh.tail_lsn;
        sh.ckpt_written = 0;
        sh.ckpt_pages_written = 0;
        sh.open_times.finish = lap(&mut t);
        Ok(sh)
    }

    /// Converts a shard of the first format to the second (D266, D267,
    /// D270; D274): its log emptied by a checkpoint, the ring gives its last
    /// two blocks to the superblock mirrors, dense block maps count from the
    /// data start, and a checkpoint of every page under a new salt names it
    /// all. Until the device's superblock carries the flag (see
    /// [`crate::upgrade`]), a crash leaves the shard as it was: the first
    /// format's open reads neither the new superblock nor the new records,
    /// and the pages the old checkpoint names are untouched. On an error the
    /// shard is poisoned; opened again, it is in the first format.
    pub fn upgrade(&mut self) -> Result<(), EngineError> {
        self.check()?;
        if self.v2 {
            return Ok(());
        }
        if self.head_lsn != self.tail_lsn || self.fuzzy.is_some() {
            self.checkpoint()?;
        }
        if self.head_lsn != self.tail_lsn {
            return Err(EngineError::NoSpace);
        }
        self.v2 = true;
        self.ring = ring_blocks(&self.region, true);
        self.index.rebase(self.region.data_start());
        self.index.mark(None);
        for b in self.index.bounds.clone() {
            self.index.mark(Some(b));
        }
        self.salt = random_u32();
        self.chain = 0;
        let r = self.checkpoint();
        if r.is_err() {
            self.poisoned = true;
        }
        r
    }

    /// Moves the shard's block maps into a new tree (HS22 X2c, D436): an
    /// operator's conversion, as [`Shard::upgrade`] is for the second
    /// format. Deferred writes are applied and the log checkpointed
    /// first; then every object gets a number and its runs go into the
    /// tree, and a full checkpoint names the tree. Until that checkpoint's
    /// superblock is written, the shard opens as it was: the tree's pages
    /// are in free space. The tree keeps its checksums in its leaves
    /// (format 5, D449) and its links their pages' checksums (format 6,
    /// D452); a shard of format 3, 4 or 5 gets a new block-map tree built
    /// from its old one (D451) and a new metadata tree (format 3's first),
    /// both built beside the old ones, whose pages are freed once the new
    /// ones are named.
    pub fn convert_to_tree(&mut self) -> Result<(), EngineError> {
        self.check()?;
        if self.meta.is_some() && self.has_child_crcs() {
            return Ok(());
        }
        if !self.v2 {
            return Err(EngineError::Corrupt(
                "convert the device to the second format first (D274)".into(),
            ));
        }
        self.apply_deferred()?;
        if self.head_lsn != self.tail_lsn || self.fuzzy.is_some() {
            self.checkpoint()?;
        }
        if self.head_lsn != self.tail_lsn {
            return Err(EngineError::NoSpace);
        }
        let r = self.fill_tree();
        if r.is_err() {
            self.poisoned = true;
        }
        r
    }

    fn fill_tree(&mut self) -> Result<(), EngineError> {
        if self.tree.is_some() {
            // Block maps are in a tree already (X2, format 3, 4 or 5): in
            // a new one whose leaves carry the checksums and whose links
            // carry their pages' (D452), then metadata in a new tree whose
            // links do too.
            let mut old = self.rebuild_tree()?;
            if let Some(m) = self.meta.clone() {
                old.extend(m.get().pages()?);
                old.extend(m.get().held_pages());
            }
            self.fill_meta()?;
            // The new trees are named: the old ones' pages, the table's
            // and the bitmap's are free.
            for p in old {
                self.alloc.free(p, 1);
            }
            return Ok(());
        }
        let end = self.region.start + self.region.blocks;
        self.attach_tree(TreeRec {
            root: crate::tree::map::Root {
                crcs: crate::tree::radix::Radix::new(end),
                used: crate::tree::radix::Radix::bitmap(end, true),
                inline: true,
                child_crcs: true,
                ..Default::default()
            },
            next_number: 1,
            meta: None,
        });
        let tree = self.tree.clone().expect("attached");
        let keys: Vec<ObjKey> = self.index.objects.keys().cloned().collect();
        for (i, k) in keys.iter().enumerate() {
            let number = i as u64 + 1;
            self.converted = ("block maps", i as u64, keys.len() as u64);
            self.top_up_tree_pages()?;
            let o = self.index.objects.get_mut(k).expect("listed");
            let runs = o.blocks.runs();
            o.blocks = crate::index::BlockMap::Tree(crate::tree::TreeRef {
                number,
                tree: Some(tree.clone()),
            });
            // A long run (a VM image written in order) takes a
            // checksum-table page per 1,020 blocks: mapped in pieces the
            // reserve covers, topped up between them, or a run of a few
            // GiB would empty it (prism2's device 2).
            let piece =
                (self.tree_reserve() / 4).max(1) as usize * crate::tree::page::CRCS_PER_PAGE;
            for (lb, pb, crcs) in runs {
                for (i, c) in crcs.chunks(piece).enumerate() {
                    let off = (i * piece) as u64;
                    self.top_up_tree_pages()?;
                    tree.get().map(number, lb + off, pb + off, c)?;
                }
            }
        }
        self.index.next_number = keys.len() as u64 + 1;
        self.tree_error()?;
        // Every object's record changes: rewrite every page.
        self.index.mark(None);
        for b in self.index.bounds.clone() {
            self.index.mark(Some(b));
        }
        self.fill_meta()
    }

    /// A new block-map tree whose leaves carry the checksums (D451) and
    /// whose links carry their pages' (D452), with
    /// every object's runs and the checksums the old tree's table holds,
    /// object numbers kept; the index then refers to it. Returns the old
    /// tree's pages, for the caller to free once a checkpoint names the
    /// new one.
    fn rebuild_tree(&mut self) -> Result<Vec<u64>, EngineError> {
        use crate::index::BlockMap;
        let old = self.tree.clone().expect("a tree to rebuild");
        let end = self.region.start + self.region.blocks;
        let seed = crc32c_append(
            crc32c(&self.device_id.to_le_bytes()),
            &self.shard.to_le_bytes(),
        );
        let (frames, _) = self.cache_frames();
        let new = crate::tree::TreeCell::new(crate::tree::map::MapTree::open(
            self.dev.clone(),
            seed,
            Box::new(TreePages(self.tree_pages.clone())),
            frames,
            crate::tree::map::Root {
                crcs: crate::tree::radix::Radix::new(end),
                used: crate::tree::radix::Radix::bitmap(end, true),
                inline: true,
                child_crcs: true,
                ..Default::default()
            },
        ));
        let piece = (self.tree_reserve() / 4).max(1) as usize * 500;
        let keys: Vec<ObjKey> = self.index.objects.keys().cloned().collect();
        for (i, k) in keys.iter().enumerate() {
            self.converted = ("block maps", i as u64, keys.len() as u64);
            let o = self.index.objects.get(k).expect("listed");
            let BlockMap::Tree(r) = &o.blocks else {
                continue;
            };
            let number = r.number;
            // Read through the old tree: its table has the checksums.
            let runs = o.blocks.runs();
            if let Some(e) = old.take_error() {
                return Err(e);
            }
            // A page of leaf a 500 blocks or so: mapped in pieces the
            // reserve covers, topped up between them (I487).
            for (lb, pb, crcs) in runs {
                for (j, c) in crcs.chunks(piece).enumerate() {
                    let off = (j * piece) as u64;
                    self.top_up_tree_pages()?;
                    new.get().map(number, lb + off, pb + off, c)?;
                }
            }
        }
        let mut pages = old.get().pages()?;
        pages.extend(old.get().held_pages());
        let next = self.index.next_number;
        self.index.attach(new.clone(), next);
        self.tree = Some(new);
        // New trees: deep scrub walks them again (I536).
        self.link_gen += 1;
        Ok(pages)
    }

    /// Lets the shard take references to content objects ([`Op::Refer`]),
    /// once its device has format 7 ([`crate::enable_references`]):
    /// only into a tree of format 6's layout, which a device of format 7
    /// has.
    pub fn allow_references(&mut self) {
        self.refs = self.has_child_crcs();
    }

    /// Whether the shard takes references (format 7).
    pub fn has_references(&self) -> bool {
        self.refs
    }

    /// Whether the shard's block-map tree keeps its checksums in its
    /// leaves (format 5, D449).
    pub fn has_leaf_crcs(&self) -> bool {
        self.tree.as_ref().is_some_and(|t| t.get().inline())
    }

    /// Whether the shard's trees' links carry the checksums of the pages
    /// they name (format 6, D452).
    pub fn has_child_crcs(&self) -> bool {
        self.tree.as_ref().is_some_and(|t| t.get().child_crcs())
            && self
                .meta
                .as_ref()
                .is_some_and(|m| m.get().root().child_crcs)
    }

    /// Writes every object's metadata into a new metadata tree (X3), then
    /// a checkpoint that names it and drops the checkpoint's pages.
    fn fill_meta(&mut self) -> Result<(), EngineError> {
        let seed = crc32c_append(
            crc32c(&self.device_id.to_le_bytes()),
            &self.shard.to_le_bytes(),
        );
        let (frames, meta_frames) = self.cache_frames();
        let _ = frames;
        let m = crate::tree::MetaCell::new(crate::tree::meta::MetaTree::open(
            self.dev.clone(),
            seed,
            Box::new(TreePages(self.tree_pages.clone())),
            meta_frames,
            crate::tree::meta::MetaRoot {
                child_crcs: true,
                ..Default::default()
            },
        ));
        self.meta = Some(m.clone());
        // New trees: deep scrub walks them again (I536).
        self.link_gen += 1;
        self.index.meta = Some(m.clone());
        let keys: Vec<ObjKey> = self.index.objects.keys().cloned().collect();
        for (i, k) in keys.iter().enumerate() {
            self.converted = ("metadata", i as u64, keys.len() as u64);
            // An object's entries (a bucket's index, or a value of a few
            // MiB) can take more pages than the reserve holds: they go in
            // in pieces, the reserve topped up for each (prism2's device
            // 2's second attempt).
            let entries = self.index.meta_entries(k);
            let mut at = 0;
            while at < entries.len() {
                let mut end = at;
                let mut bytes = 0u64;
                while end < entries.len() && (end == at || bytes < META_PIECE) {
                    bytes += (entries[end].0.len() + entries[end].1.len()) as u64;
                    end += 1;
                }
                self.top_up_tree_pages_for(bytes)?;
                m.run(|t| {
                    for (key, v) in &entries[at..end] {
                        t.put(key, v)?;
                    }
                    Ok(())
                });
                self.tree_error()?;
                at = end;
            }
        }
        self.converted = ("checkpoint", 0, 0);
        self.checkpoint()
    }

    /// Gives the region's last block up to the device, for its backup
    /// superblock (D271), if nothing uses it: the shard's region is then one
    /// block shorter, which the device superblock records. Whether it was
    /// free.
    pub fn give_up_last_block(&mut self) -> bool {
        let last = self.region.start + self.region.blocks - 1;
        if self.region.data_blocks() < 2 || !self.alloc.reserve(last, 1) {
            return false;
        }
        self.region.blocks -= 1;
        true
    }

    /// How far the last conversion to the tree got: the step (block
    /// maps, metadata or the checkpoint), and objects done of how many.
    pub fn conversion_progress(&self) -> (&'static str, u64, u64) {
        self.converted
    }

    /// Whether the shard is in the second format (D266, D267, D270).
    /// For tests: checks that the tree's bitmap holds exactly the blocks
    /// its items map, and that every item belongs to an object (HS22).
    pub fn check_tree_space(&self) -> Result<(), String> {
        let Some(t) = &self.tree else {
            return Ok(());
        };
        let numbers: std::collections::HashSet<u64> = self
            .index
            .objects
            .values()
            .filter_map(|o| match &o.blocks {
                crate::index::BlockMap::Tree(r) => Some(r.number),
                _ => None,
            })
            .collect();
        let mut tree = t.get();
        let mut mapped: Vec<u64> = Vec::new();
        for it in tree.all_items().map_err(|e| e.to_string())? {
            if !numbers.contains(&it.object) {
                return Err(format!(
                    "entries of object {} that no object has",
                    it.object
                ));
            }
            if let crate::tree::mapleaf::What::Mapped { physical, .. } = it.what {
                mapped.extend(physical..physical + it.count);
            }
        }
        mapped.sort_unstable();
        let bits: Vec<u64> = tree
            .used_runs()
            .map_err(|e| e.to_string())?
            .into_iter()
            .flat_map(|(p, n)| p..p + n)
            .collect();
        if let Some(m) = &self.meta {
            let mut want: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
            use crate::index::meta_keys;
            for (k, o) in &self.index.objects {
                want.push((
                    meta_keys::key(k, meta_keys::RECORD, &[]),
                    crate::index::meta_record(o),
                ));
                for (a, v) in &o.attrs {
                    want.push((meta_keys::key(k, meta_keys::ATTR, a), v.clone()));
                }
                for (kk, v) in &o.kv {
                    want.push((meta_keys::key(k, meta_keys::KV, kk), v.clone()));
                }
            }
            want.sort();
            let got = m.get().scan(&[], &[]).map_err(|e| e.to_string())?;
            if got != want {
                let first = got
                    .iter()
                    .zip(&want)
                    .position(|(a, b)| a != b)
                    .unwrap_or(got.len().min(want.len()));
                return Err(format!(
                    "the metadata tree has {} entries, the index {}; first difference at {first}",
                    got.len(),
                    want.len()
                ));
            }
        }
        if bits != mapped {
            let b: std::collections::BTreeSet<u64> = bits.iter().copied().collect();
            let m: std::collections::BTreeSet<u64> = mapped.iter().copied().collect();
            return Err(format!(
                "the bitmap has {} blocks, the items map {}: mapped not set {:?}, set not mapped {:?}",
                bits.len(),
                mapped.len(),
                m.difference(&b).collect::<Vec<_>>(),
                b.difference(&m).collect::<Vec<_>>()
            ));
        }
        Ok(())
    }

    /// Whether the shard keeps its object metadata in a metadata tree too:
    /// the on-device index's final layout (HS22 X3).
    pub fn has_meta_tree(&self) -> bool {
        self.meta.is_some()
    }

    /// Whether the shard's block maps are in its tree (HS22).
    pub fn has_tree(&self) -> bool {
        self.tree.is_some()
    }

    pub fn is_v2(&self) -> bool {
        self.v2
    }

    fn rebuild_allocator(&mut self) -> Result<(), EngineError> {
        let mut used: Vec<(u64, u64)> = match &self.tree {
            None => self.index.used_extents().collect(),
            Some(t) => {
                // The tree's pages, those replaced since the last durable
                // checkpoint, and its bitmap of the blocks it maps (D412):
                // no leaf is read.
                self.tree_pages.borrow_mut().clear();
                let mut tree = t.get();
                let mut used: Vec<(u64, u64)> = tree
                    .pages()?
                    .into_iter()
                    .chain(tree.held_pages())
                    .map(|p| (p, 1))
                    .collect();
                used.extend(tree.used_runs()?);
                if let Some(m) = &self.meta {
                    let mut m = m.get();
                    used.extend(m.pages()?.into_iter().chain(m.held_pages()).map(|p| (p, 1)));
                }
                used
            }
        };
        if let Some(c) = &self.ckpt {
            used.extend(c.runs.iter().copied());
        }
        used.extend(self.legacy_blob.iter().copied());
        used.extend(self.pages.values().flat_map(|p| p.runs.iter().copied()));
        // One pass over the extents sorted (D417).
        let mut a = Allocator::from_used(self.region.data_start(), self.region.data_blocks(), used)
            .map_err(|(s, n)| {
                EngineError::Corrupt(format!(
                    "extent {s}+{n} is outside the data region or used twice"
                ))
            })?;
        // The directory's copy last, and only if its blocks are free: a
        // build from before copies reads past it, and may have written
        // over it before this one opened the device again (D269).
        if let Some(c) = self.ckpt.as_mut() {
            let mut taken = Vec::new();
            for &(s, n) in &c.copy {
                if !a.reserve(s, n) {
                    for &(s, n) in &taken {
                        a.free(s, n);
                    }
                    taken.clear();
                    c.copy.clear();
                    break;
                }
                taken.push((s, n));
            }
        }
        self.alloc = a;
        Ok(())
    }

    /// Opens the block-map tree a superblock names and gives it to the
    /// index's objects (HS22). Deferred writes are for hard disks (D38),
    /// and the tree isn't for them yet: off.
    fn attach_tree(&mut self, rec: TreeRec) {
        let seed = crc32c_append(
            crc32c(&self.device_id.to_le_bytes()),
            &self.shard.to_le_bytes(),
        );
        let (frames, meta_frames) = self.cache_frames();
        let tree = crate::tree::map::MapTree::open(
            self.dev.clone(),
            seed,
            Box::new(TreePages(self.tree_pages.clone())),
            frames,
            rec.root,
        );
        let cell = crate::tree::TreeCell::new(tree);
        self.index.attach(cell.clone(), rec.next_number);
        self.tree = Some(cell);
        self.defer_max = 0;
        self.meta = rec.meta.map(|root| {
            crate::tree::MetaCell::new(crate::tree::meta::MetaTree::open(
                self.dev.clone(),
                seed,
                Box::new(TreePages(self.tree_pages.clone())),
                meta_frames,
                root,
            ))
        });
    }

    /// On a shard with a metadata tree (X3): loads every object from it
    /// into the index, which keeps them in memory (D439), and lets the
    /// index write changes through to it.
    fn load_meta(&mut self) -> Result<(), EngineError> {
        use crate::index::{BlockMap, Object, meta_keys};
        let Some(m) = self.meta.clone() else {
            return Ok(());
        };
        let tree = self
            .tree
            .clone()
            .expect("a metadata tree comes with a tree");
        let entries = m.get().scan(&[], &[])?;
        let mut objects: BTreeMap<ObjKey, Object> = BTreeMap::new();
        for (k, v) in entries {
            let mut d = Dec::new(&k);
            let key = ObjKey::decode(&mut d)?;
            let at = d.position();
            let (kind, name) = (k[at], &k[at + 1..]);
            let o = objects.entry(key).or_default();
            match kind {
                meta_keys::RECORD => {
                    let mut d = Dec::new(&v);
                    o.size = d.u64()?;
                    o.revision = d.u64()?;
                    o.blocks = BlockMap::Tree(crate::tree::TreeRef {
                        number: d.u64()?,
                        tree: Some(tree.clone()),
                    });
                }
                meta_keys::ATTR => {
                    o.attrs.insert(name.to_vec(), v);
                }
                meta_keys::KV => o.kv_put(name.to_vec(), v),
                k => {
                    return Err(EngineError::Corrupt(format!(
                        "shard {}: metadata entry of kind {k}",
                        self.shard
                    )));
                }
            }
        }
        if let Some((k, _)) = objects
            .iter()
            .find(|(_, o)| !matches!(o.blocks, BlockMap::Tree(_)))
        {
            return Err(EngineError::Corrupt(format!(
                "shard {}: object {k:?} has metadata but no record",
                self.shard
            )));
        }
        self.index.objects = objects;
        self.index.bounds.clear();
        self.index.meta = Some(m);
        Ok(())
    }

    /// Fills the tree's page reserve from the allocator, for the pages a
    /// round's changes copy or add.
    fn top_up_tree_pages(&mut self) -> Result<(), EngineError> {
        if self.tree.is_none() {
            return Ok(());
        }
        let want = self.tree_reserve();
        if (self.tree_pages.borrow().len() as u64) < want / 2 {
            self.tree_pages_at_least(want)?;
        }
        Ok(())
    }

    /// Tops the reserve up for changes of about `bytes` of keys and
    /// values: two pages for each page of them (leaves split half full,
    /// and their copies), and the reserve's half besides, for the paths
    /// above them.
    fn top_up_tree_pages_for(&mut self, bytes: u64) -> Result<(), EngineError> {
        self.top_up_tree_pages()?;
        if self.tree.is_none() && self.meta.is_none() {
            return Ok(());
        }
        let pages = 2 * bytes.div_ceil(crate::tree::page::PAGE as u64);
        self.tree_pages_at_least(pages + self.tree_reserve() / 2)
    }

    /// About how many bytes `list` writes into the trees, to size the
    /// reserve: the entries it sets, those of an object it takes over, and
    /// the checksums of the blocks it writes (eight bytes a block: the
    /// checksum table, and a packed leaf's copy). An entry in the metadata
    /// tree is its key and value under the object's prefix, with its slot
    /// and lengths: for small entries of an object with a long name, more
    /// than twice its key and value (I608).
    fn tree_bytes(&self, list: &OpList) -> u64 {
        if self.tree.is_none() && self.meta.is_none() {
            return 0;
        }
        // The prefix, the entry's kind, a slot, the key's and value's
        // lengths and the value's tag (`tree::meta`'s leaf entry).
        let extra = if self.meta.is_some() {
            (crate::index::meta_keys::prefix(&list.key).len() + 1 + 2 + 2 + 2 + 1) as u64
        } else {
            0
        };
        let entry = |k: usize, v: usize| (k + v) as u64 + extra;
        let entries = |k: &ObjKey| -> u64 {
            self.index.objects.get(k).map_or(0, |o| {
                o.attrs
                    .iter()
                    .chain(&o.kv)
                    .map(|(a, v)| entry(a.len(), v.len()))
                    .sum()
            })
        };
        list.ops
            .iter()
            .map(|op| match op {
                Op::SetAttr(k, v) | Op::KvPut(k, v) => entry(k.len(), v.len()),
                Op::Write { data, .. } => 8 * (data.len() as u64).div_ceil(BLOCK as u64),
                Op::Refer { reference, .. } => 48 + 4 * reference.crcs.len() as u64,
                Op::Take(src) => entries(src),
                _ => 0,
            })
            .sum::<u64>()
            // Two pages each: the leaf, and the inner page above it.
            + self.leaves_touched(list) * crate::tree::page::PAGE as u64
    }

    /// The metadata tree's leaves `list`'s entries may copy that hold the
    /// object's entries already, beyond the pages their bytes take: one
    /// for each entry set or removed, at most one for each the object
    /// has; each also copies the inner page above it. Small changes scattered over a large table copy a leaf each
    /// (I608). After a `Delete` in the list the entries go into an empty
    /// range, which their bytes account for.
    fn leaves_touched(&self, list: &OpList) -> u64 {
        if self.meta.is_none() {
            return 0;
        }
        let Some(o) = self.index.objects.get(&list.key) else {
            return 0;
        };
        let mut n = 0u64;
        for op in &list.ops {
            match op {
                Op::Delete => break,
                Op::SetAttr(..) | Op::RmAttr(_) | Op::KvPut(..) | Op::KvDel(_) => n += 1,
                _ => {}
            }
        }
        n.min((o.kv.len() + o.attrs.len()) as u64 + 1)
    }

    /// Fills the reserve to `want` pages, if it holds fewer.
    fn tree_pages_at_least(&mut self, want: u64) -> Result<(), EngineError> {
        let have = self.tree_pages.borrow().len() as u64;
        if have >= want {
            return Ok(());
        }
        let runs = self.alloc.alloc(want - have).ok_or(EngineError::NoSpace)?;
        let mut r = self.tree_pages.borrow_mut();
        for (s, n) in runs {
            r.extend(s..s + n);
        }
        Ok(())
    }

    /// Before replay, before the allocator exists: fills the tree's reserve
    /// with blocks nothing can be using: not the checkpoint's pages and
    /// directory, not the tree's pages or the blocks it maps at its root,
    /// and not any block a record being replayed maps.
    fn provisional_tree_pages(&mut self, records: &[LogRecord]) -> Result<(), EngineError> {
        let t = self.tree.clone().expect("a shard with a tree");
        let mut used: Vec<(u64, u64)> = Vec::new();
        {
            let mut tree = t.get();
            used.extend(tree.pages()?.into_iter().map(|p| (p, 1)));
            used.extend(tree.used_runs()?);
        }
        if let Some(m) = &self.meta {
            used.extend(m.get().pages()?.into_iter().map(|p| (p, 1)));
        }
        if let Some(c) = &self.ckpt {
            used.extend(c.runs.iter().copied());
            used.extend(c.copy.iter().copied());
        }
        used.extend(self.legacy_blob.iter().copied());
        used.extend(self.pages.values().flat_map(|p| p.runs.iter().copied()));
        for r in records {
            for l in &r.lists {
                for op in &l.ops {
                    if let ROp::Map { pblock, crcs, .. } = op {
                        used.push((*pblock, crcs.len() as u64));
                    }
                }
            }
        }
        // Overlaps are expected here (a record replayed over a tree that
        // already has it): merge rather than refuse.
        used.retain(|e| e.1 > 0);
        used.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(used.len());
        for (s, n) in used {
            match merged.last_mut() {
                Some((ms, mn)) if s <= *ms + *mn => *mn = (*mn).max(s + n - *ms),
                _ => merged.push((s, n)),
            }
        }
        let start = self.region.data_start();
        let end = start + self.region.data_blocks();
        merged.retain(|&(s, n)| s + n > start && s < end);
        for e in merged.iter_mut() {
            let (s, t) = (e.0.max(start), (e.0 + e.1).min(end));
            *e = (s, t - s);
        }
        let mut a = Allocator::from_used(start, self.region.data_blocks(), merged)
            .map_err(|(s, n)| EngineError::Corrupt(format!("extent {s}+{n} at open")))?;
        // Enough for replay's copies: a few pages a record, as a round's.
        let want = (8 * records.len() as u64 + self.tree_reserve()).min(a.free_blocks());
        let runs = a.alloc(want).unwrap_or_default();
        let mut r = self.tree_pages.borrow_mut();
        r.clear();
        for (s, n) in runs {
            r.extend(s..s + n);
        }
        Ok(())
    }

    /// The page cache's frames for the block-map tree and the metadata
    /// tree, from [`Shard::set_index_cache`]'s budget (D442).
    fn cache_frames(&self) -> (usize, usize) {
        let frames = (self.index_cache / BLOCK as u64) as usize;
        if self.meta.is_some() || self.tree.is_none() {
            (frames * 3 / 4, frames / 4)
        } else {
            (frames, frames / 4)
        }
    }

    /// Sets how much memory the trees' page caches may hold (HS22 X4,
    /// D442): clean pages beyond it are evicted, and when dirty pages fill
    /// half of it a checkpoint starts, writing them so they can be.
    /// The trees' page caches' budget now, in bytes.
    pub fn index_cache(&self) -> u64 {
        self.index_cache
    }

    pub fn set_index_cache(&mut self, bytes: u64) {
        self.index_cache = bytes.max(64 * BLOCK as u64);
        let (frames, meta_frames) = self.cache_frames();
        if let Some(t) = &self.tree {
            t.get().set_cache(frames);
        }
        if let Some(m) = &self.meta {
            m.get().set_cache(meta_frames);
        }
    }

    /// The trees' page caches, for gauges: (hits, reads, evictions,
    /// bytes cached, bytes dirty), both trees together.
    pub fn index_cache_stats(&self) -> (u64, u64, u64, u64, u64) {
        let mut out = (0, 0, 0, 0, 0);
        let mut add = |(st, cached, dirty): (crate::tree::pool::PoolStats, usize, usize)| {
            out.0 += st.hits;
            out.1 += st.reads;
            out.2 += st.evictions;
            out.3 += (cached * BLOCK) as u64;
            out.4 += (dirty * BLOCK) as u64;
        };
        if let Some(t) = &self.tree {
            add(t.get().cache());
        }
        if let Some(m) = &self.meta {
            add(m.get().cache());
        }
        out
    }

    /// Index pages read from the device so far, in this thread's own
    /// calls, and the nanoseconds those reads took (#571's counters, R0):
    /// each one held the caller, a reactor, for that long.
    pub fn index_reads(&self) -> (u64, u64) {
        let mut out = (0, 0);
        for st in [
            self.tree.as_ref().map(|t| t.get().cache().0),
            self.meta.as_ref().map(|m| m.get().cache().0),
        ]
        .into_iter()
        .flatten()
        {
            out.0 += st.reads;
            out.1 += st.read_ns;
        }
        out
    }

    /// Runs `f`, a call that only reads, reading no index page from the
    /// device (D462, #571 R1): if it needed pages the cache doesn't hold,
    /// its result is dropped and those pages are returned, to be read
    /// elsewhere ([`Shard::take_index_pages`]) before it runs again. Only
    /// for calls that change nothing: one that changes the trees fails
    /// (`no_index_reads` is checked where changes begin).
    pub fn without_index_reads<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> T,
    ) -> Result<T, Vec<IndexMiss>> {
        self.set_index_reads(false);
        let out = f(self);
        self.set_index_reads(true);
        let mut misses = Vec::new();
        if let Some(t) = &self.tree {
            misses.extend(
                t.get()
                    .take_misses()
                    .into_iter()
                    .map(|(pno, want)| IndexMiss {
                        pno,
                        want,
                        meta: false,
                    }),
            );
        }
        if let Some(m) = &self.meta {
            misses.extend(
                m.get()
                    .take_misses()
                    .into_iter()
                    .map(|(pno, want)| IndexMiss {
                        pno,
                        want,
                        meta: true,
                    }),
            );
        }
        if misses.is_empty() {
            Ok(out)
        } else {
            Err(misses)
        }
    }

    /// Whether a call inside [`Shard::without_index_reads`] has missed an
    /// index page so far: what it computed is then incomplete, and isn't
    /// kept (the digest cache).
    fn index_missed(&self) -> bool {
        self.no_index_reads
            && (self.tree.as_ref().is_some_and(|t| t.get().has_misses())
                || self.meta.as_ref().is_some_and(|m| m.get().has_misses()))
    }

    fn set_index_reads(&mut self, on: bool) {
        self.no_index_reads = !on;
        if let Some(t) = &self.tree {
            t.get().set_no_reads(!on);
        }
        if let Some(m) = &self.meta {
            m.get().set_no_reads(!on);
        }
    }

    /// Takes in index pages read elsewhere for [`Shard::without_index_reads`],
    /// each checked against its own checksum and the one its parent records
    /// (D452). Returns how many were taken (a page cached meanwhile keeps
    /// the cached copy). A page that fails is an error, as the same read in
    /// the call itself would have been.
    pub fn take_index_pages(&mut self, pages: &[(IndexMiss, &[u8])]) -> Result<usize, EngineError> {
        let mut n = 0;
        for (m, bytes) in pages {
            let taken = match (m.meta, &self.tree, &self.meta) {
                (false, Some(t), _) => t.get().insert_read(m.pno, bytes, m.want)?,
                (true, _, Some(t)) => t.get().insert_read(m.pno, bytes, m.want)?,
                _ => false,
            };
            n += taken as usize;
        }
        Ok(n)
    }

    /// Reads `misses` from the device in one batch, in the caller's thread:
    /// for tests, and for callers without a ring of their own.
    pub fn read_index_pages(&self, misses: &[IndexMiss]) -> Result<Vec<AlignedBuf>, EngineError> {
        let mut bufs: Vec<AlignedBuf> = misses.iter().map(|_| AlignedBuf::zeroed(BLOCK)).collect();
        let mut reads: Vec<(u64, &mut [u8])> = misses
            .iter()
            .zip(bufs.iter_mut())
            .map(|(m, b)| (m.pno * BLOCK as u64, &mut b[..]))
            .collect();
        self.dev.read_batch(&mut reads)?;
        Ok(bufs)
    }

    /// Index pages read from the device and written to it so far, by the
    /// trees' caches: for benchmarks.
    pub fn index_page_io(&self) -> (u64, u64) {
        let mut out = (0, 0);
        for st in [
            self.tree.as_ref().map(|t| t.get().cache().0),
            self.meta.as_ref().map(|m| m.get().cache().0),
        ]
        .into_iter()
        .flatten()
        {
            out.0 += st.reads;
            out.1 += st.writes;
        }
        out
    }

    /// The trees' staged pages are written: their cache may evict them.
    fn trees_written(&mut self) {
        if let Some(t) = &self.tree {
            t.get().written();
        }
        if let Some(m) = &self.meta {
            m.get().written();
        }
    }

    /// Whether a tree's dirty pages call for a checkpoint now (D442).
    fn tree_pressure(&self) -> bool {
        self.tree.as_ref().is_some_and(|t| t.get().pressure())
            || self.meta.as_ref().is_some_and(|m| m.get().pressure())
    }

    /// Pages the tree's reserve is filled to: [`TREE_RESERVE`], or a
    /// sixteenth of a small shard's data region.
    fn tree_reserve(&self) -> u64 {
        TREE_RESERVE.min(self.region.data_blocks() / 16).max(16)
    }

    /// The first error the tree met since the last look, as the shard's.
    fn tree_error(&self) -> Result<(), EngineError> {
        match self
            .tree
            .as_ref()
            .and_then(|t| t.take_error())
            .or_else(|| self.meta.as_ref().and_then(|m| m.take_error()))
        {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// The round's draws on the trees' pages, for a failure's log line.
    fn round_note_text(&self) -> String {
        let n = &self.round_note;
        let dirty = |c: Option<(crate::tree::pool::PoolStats, usize, usize)>| {
            c.map_or("-".to_string(), |(_, cached, dirty)| {
                format!("{dirty} of {cached}")
            })
        };
        let mut out = format!(
            "the trees' pages ran out: reserve {} at the round's start, {} after its checkpoint step ({}), target {}; dirty pages: block map {}, metadata {}; {} blocks free",
            n.reserve_at_start,
            n.reserve_after_checkpoint,
            if n.checkpointed {
                "a checkpoint began or ended"
            } else {
                "no checkpoint"
            },
            self.tree_reserve(),
            dirty(self.tree.as_ref().map(|t| t.get().cache())),
            dirty(self.meta.as_ref().map(|m| m.get().cache())),
            self.alloc.free_blocks(),
        );
        for (what, before, after) in &n.lists {
            out.push_str(&format!("; list [{what}]: reserve {before} -> {after}"));
        }
        out
    }

    /// Why the shard failed, where more is known than its error (I529).
    pub fn failure_note(&self) -> Option<&str> {
        self.failure_note.as_deref()
    }

    fn read_extents(&self, runs: &[(u64, u64)], len: u64) -> Result<AlignedBuf, EngineError> {
        let nblocks: u64 = runs.iter().map(|r| r.1).sum();
        if len > nblocks * BLOCK as u64 {
            return Err(EngineError::Corrupt("checkpoint length".into()));
        }
        let mut buf = AlignedBuf::zeroed((nblocks.max(1) as usize) * BLOCK);
        let mut reads = Vec::new();
        let mut rest: &mut [u8] = &mut buf;
        for &(s, n) in runs {
            let (head, tail) = rest.split_at_mut(n as usize * BLOCK);
            reads.push((s * BLOCK as u64, head));
            rest = tail;
        }
        self.dev.read_batch(&mut reads)?;
        Ok(buf)
    }

    /// Loads the checkpoint named by the superblock: its directory, then
    /// the pages it lists (or, from before pages, the one blob). The
    /// checkpoint may be fuzzy (objects written at different times after
    /// `head_lsn`); replay from `head_lsn` brings it to the state the log
    /// describes.
    fn load_checkpoint(&mut self, c: &Ckpt) -> Result<(), EngineError> {
        let dir = match self.read_directory(&c.runs, c) {
            Some(d) => d,
            // The second copy (D269), when the first can't be read or
            // fails its checksum; the fresh checkpoint every open writes
            // replaces both.
            None if !c.copy.is_empty() => {
                self.directory_copy_read = true;
                self.read_directory(&c.copy, c)
                    .ok_or_else(|| EngineError::Corrupt("checkpoint directory checksum".into()))?
            }
            None => return Err(EngineError::Corrupt("checkpoint directory checksum".into())),
        };
        let dir = &dir[..c.len as usize];
        let mut d = Dec::new(dir);
        match d.u64()? {
            DIR_MAGIC => self.load_blob(&mut d),
            DIR2_MAGIC => self.load_pages(&mut d),
            _ => Err(EngineError::Corrupt("checkpoint directory magic".into())),
        }
    }

    /// One copy of a checkpoint's directory at `runs`, if it reads and
    /// matches the superblock's checksum.
    fn read_directory(&self, runs: &[(u64, u64)], c: &Ckpt) -> Option<AlignedBuf> {
        let dir = self.read_extents(runs, c.len).ok()?;
        (crc32c(&dir[..c.len as usize]) == c.crc).then_some(dir)
    }

    /// A checkpoint from before pages: one blob, which the next checkpoint
    /// replaces with pages.
    fn load_blob(&mut self, d: &mut Dec<'_>) -> Result<(), EngineError> {
        let blob_len = d.u64()?;
        let blob_crc = d.u32()?;
        let runs = d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?;
        d.finish()?;
        let blob = self.read_extents(&runs, blob_len)?;
        let data = &blob[..blob_len as usize];
        if crc32c(data) != blob_crc {
            return Err(EngineError::Corrupt("checkpoint checksum".into()));
        }
        let mut d = Dec::new(data);
        if d.u64()? != CKPT_MAGIC {
            return Err(EngineError::Corrupt("checkpoint magic".into()));
        }
        self.next_revision = d.u64()?;
        self.next_group = d.u64()?;
        let lsn = d.u64()?;
        if lsn != self.head_lsn {
            return Err(EngineError::Corrupt("checkpoint LSN".into()));
        }
        let mut index = Index::default();
        while next_object(&mut d)? {
            let (k, o) = crate::index::decode_object(&mut d, 0)?;
            index.objects.insert(k, o);
        }
        d.finish()?;
        index.first_dirty = true;
        self.index = index;
        self.legacy_blob = runs;
        Ok(())
    }

    /// A paged checkpoint (D105): every page is read in one batch.
    fn load_pages(&mut self, d: &mut Dec<'_>) -> Result<(), EngineError> {
        self.next_revision = d.u64()?;
        self.next_group = d.u64()?;
        if d.u64()? != self.head_lsn {
            return Err(EngineError::Corrupt("checkpoint LSN".into()));
        }
        let n = d.u64()?;
        let mut pages = BTreeMap::new();
        for i in 0..n {
            let bound = if d.bool()? {
                Some(ObjKey::decode(d)?)
            } else {
                None
            };
            if (i == 0) != bound.is_none() {
                return Err(EngineError::Corrupt("checkpoint page bounds".into()));
            }
            let len = d.u64()?;
            let crc = d.u32()?;
            let runs = d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?;
            pages.insert(bound, PageLoc { runs, len, crc });
        }
        d.finish()?;
        if pages.len() as u64 != n {
            return Err(EngineError::Corrupt("checkpoint page bounds".into()));
        }
        let runs: Vec<(u64, u64)> = pages.values().flat_map(|p| p.runs.clone()).collect();
        let nblocks: u64 = runs.iter().map(|r| r.1).sum();
        let all = self.read_extents(&runs, nblocks * BLOCK as u64)?;
        let mut index = Index::default();
        let mut at = 0usize;
        let bounds: Vec<Option<ObjKey>> = pages.keys().cloned().collect();
        for (i, (bound, p)) in pages.iter().enumerate() {
            let blocks: u64 = p.runs.iter().map(|r| r.1).sum();
            if p.len > blocks * BLOCK as u64 {
                return Err(EngineError::Corrupt("checkpoint page length".into()));
            }
            let data = &all[at..at + p.len as usize];
            at += (blocks as usize) * BLOCK;
            if crc32c(data) != p.crc {
                return Err(EngineError::Corrupt("checkpoint page checksum".into()));
            }
            let mut d = Dec::new(data);
            if d.u64()? != PAGE_MAGIC {
                return Err(EngineError::Corrupt("checkpoint page magic".into()));
            }
            let end = bounds.get(i + 1).and_then(|b| b.as_ref());
            while next_object(&mut d)? {
                let (k, o) = crate::index::decode_object(&mut d, self.dense_base())?;
                if bound.as_ref().is_some_and(|b| k < *b) || end.is_some_and(|e| k >= *e) {
                    return Err(EngineError::Corrupt(
                        "checkpoint object outside its page".into(),
                    ));
                }
                index.objects.insert(k, o);
            }
            d.finish()?;
        }
        index.bounds = pages.keys().flatten().cloned().collect();
        self.index = index;
        self.pages = pages;
        Ok(())
    }

    fn log_pos(&self, lsn: u64) -> u64 {
        (self.region.log_start() + lsn % self.ring) * BLOCK as u64
    }

    /// Reads `n` log blocks starting at `lsn`, following the ring's wrap.
    fn read_log(&self, lsn: u64, n: u64) -> Result<AlignedBuf, EngineError> {
        let mut buf = AlignedBuf::zeroed(n as usize * BLOCK);
        self.read_log_into(lsn, &mut buf)?;
        Ok(buf)
    }

    /// Fills `buf` with log blocks starting at `lsn`.
    fn read_log_into(&self, lsn: u64, buf: &mut [u8]) -> Result<(), EngineError> {
        let n = (buf.len() / BLOCK) as u64;
        let first = (self.ring - lsn % self.ring).min(n);
        let (a, b) = buf.split_at_mut(first as usize * BLOCK);
        let mut reads = vec![(self.log_pos(lsn), a)];
        if n > first {
            reads.push((self.log_pos(lsn + first), b));
        }
        self.dev.read_batch(&mut reads)?;
        Ok(())
    }

    /// Parses the header in `blk` if it is a record header of the shard's
    /// format written at `lsn` under the current salt.
    fn header(&self, blk: &[u8], lsn: u64) -> Option<Header> {
        let (rlsn, hcrc, h) = parse_header(blk, self.v2)?;
        (rlsn == lsn && crc32c_append(self.salt, &blk[..self.hlen() - 4]) == hcrc).then_some(h)
    }

    /// The length of a record header in the shard's format.
    fn hlen(&self) -> usize {
        if self.v2 { HEADER_LEN2 } else { HEADER_LEN }
    }

    /// What dense block maps count from (D270).
    fn dense_base(&self) -> u64 {
        if self.v2 { self.region.data_start() } else { 0 }
    }

    /// Reads records from `head_lsn` until the first block that isn't the
    /// next valid record. A valid record header after that block means the
    /// block was damaged, not torn (D266): only the last round can be torn,
    /// and its record is the last one written.
    fn scan_log(&self) -> Result<Vec<LogRecord>, EngineError> {
        let mut out = Vec::new();
        let mut lsn = self.head_lsn;
        let mut chain = self.chain;
        let mut ahead = ReadAhead::new(self.head_lsn + self.ring);
        while lsn - self.head_lsn < self.ring {
            let Some(h) = self.header(ahead.blocks(self, lsn, 1)?, lsn) else {
                break;
            };
            let nblocks = h.nblocks;
            if nblocks == 0
                || nblocks > self.ring / 2
                || self.hlen() + h.plen > nblocks as usize * BLOCK
                || lsn + nblocks - self.head_lsn > self.ring
            {
                break;
            }
            let full = ahead.blocks(self, lsn, nblocks)?;
            let payload = &full[self.hlen()..self.hlen() + h.plen];
            if crc32c_append(self.salt, payload) != h.pcrc {
                break;
            }
            // A whole record that doesn't name the one before it follows
            // another history: a record between was lost or replaced
            // (D266).
            if self.v2 && h.prev != chain {
                return Err(EngineError::Corrupt(format!(
                    "shard {}: the log record at LSN {lsn} doesn't follow the one before it",
                    self.shard
                )));
            }
            chain = h.pcrc;
            let mut d = Dec::new(payload);
            let lists = match d.seq(8, RList::decode) {
                Ok(l) if d.finish().is_ok() => l,
                _ => {
                    return Err(EngineError::Corrupt(format!(
                        "log record at LSN {lsn} passed its checksums but doesn't decode"
                    )));
                }
            };
            out.push(LogRecord {
                lsn,
                group: h.group,
                nblocks,
                lists,
                pcrc: h.pcrc,
            });
            lsn += nblocks;
        }
        if let Some(later) = self.header_after(lsn)? {
            return Err(EngineError::Corrupt(format!(
                "shard {}: the log record at LSN {lsn} is damaged and the one at LSN {later} \
                 after it is valid",
                self.shard
            )));
        }
        Ok(out)
    }

    /// Whether the log at `lsn` holds a whole record written there under
    /// another salt: its header names `lsn`, and its payload checksum holds
    /// under the salt its header checksum was seeded with.
    fn foreign_record(&self, lsn: u64) -> Result<bool, EngineError> {
        let hdr = self.read_log(lsn, 1)?;
        let Some((rlsn, hcrc, h)) = parse_header(&hdr, self.v2) else {
            return Ok(false);
        };
        if rlsn != lsn
            || h.nblocks == 0
            || h.nblocks > self.ring / 2
            || self.hlen() + h.plen > h.nblocks as usize * BLOCK
        {
            return Ok(false);
        }
        let Some(salt) = crc_seed(&hdr[..self.hlen() - 4], hcrc) else {
            return Ok(false);
        };
        if salt == self.salt {
            return Ok(false);
        }
        let full = if h.nblocks == 1 {
            hdr
        } else {
            self.read_log(lsn, h.nblocks)?
        };
        Ok(crc32c_append(salt, &full[self.hlen()..self.hlen() + h.plen]) == h.pcrc)
    }

    /// Looks through the rest of the ring after the block at `lsn` for a
    /// record header written there under the current salt. Blocks from an
    /// earlier pass of the ring carry an older LSN, and blocks from earlier
    /// opens another salt, so neither passes.
    fn header_after(&self, lsn: u64) -> Result<Option<u64>, EngineError> {
        // 16 MiB a read, into one buffer: 1 MiB reads, or a fresh buffer
        // for each, make a 1 GiB ring several times slower (02-benchmarks.md).
        const CHUNK: u64 = 4096;
        let end = self.head_lsn + self.ring;
        let mut at = lsn + 1;
        let mut buf = AlignedBuf::zeroed(((end - at.min(end)).min(CHUNK) as usize) * BLOCK);
        while at < end {
            let n = (end - at).min(CHUNK);
            let buf = &mut buf[..n as usize * BLOCK];
            self.read_log_into(at, buf)?;
            for (i, blk) in buf.chunks(BLOCK).enumerate() {
                if self.header(blk, at + i as u64).is_some() {
                    return Ok(Some(at + i as u64));
                }
            }
            at += n;
        }
        Ok(None)
    }

    /// Finds the first record of the last commit group whose new data
    /// didn't all reach the media. Only blocks the replayed index still
    /// maps to the same place are checked: a block mapped and freed within
    /// the group may since have been reused (by the next round, or by the
    /// checkpoint an earlier recovery wrote), and its contents don't matter.
    fn first_unwritten(
        &self,
        records: &[LogRecord],
        fx: &Effects,
    ) -> Result<Option<usize>, EngineError> {
        let Some(last) = records.last().map(|r| r.group) else {
            return Ok(None);
        };
        let first = records.iter().position(|r| r.group == last).unwrap();
        // Each block a record mapped: (record, object, logical block,
        // physical block). A later `Take` moves an object's blocks to
        // another key, so its entries follow; the object it replaces had
        // its blocks freed.
        let mut maps: Vec<(usize, ObjKey, u64, u64)> = Vec::new();
        for (i, rec) in records.iter().enumerate().skip(first) {
            for l in &rec.lists {
                for op in &l.ops {
                    match op {
                        ROp::Map { lb, pblock, crcs } => {
                            for k in 0..crcs.len() as u64 {
                                maps.push((i, l.key.clone(), lb + k, pblock + k));
                            }
                        }
                        ROp::Take(src) => {
                            maps.retain(|m| m.1 != l.key);
                            for m in maps.iter_mut().filter(|m| m.1 == *src) {
                                m.1 = l.key.clone();
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        for (i, key, lb, pblock) in maps {
            let Some(o) = self.index.objects.get(&key) else {
                continue;
            };
            let Loc::Mapped { pblock: pb, crc } = o.lookup(lb) else {
                continue;
            };
            if pb != pblock || fx.pending.contains_key(&pb) || self.applying.contains_key(&pb) {
                continue;
            }
            let mut buf = AlignedBuf::zeroed(BLOCK);
            self.dev.read(pb * BLOCK as u64, &mut buf)?;
            if crc32c(&buf) != crc {
                // A log record lands in the data region only by a
                // misdirected write, which also lost a record after this
                // one: the group was acknowledged, not torn.
                let rlsn = u64::from_le_bytes(buf[8..16].try_into().unwrap());
                if self.header(&buf, rlsn).is_some() {
                    return Err(EngineError::Corrupt(format!(
                        "shard {}: block {pb} holds the log record for LSN {rlsn}",
                        self.shard
                    )));
                }
                return Ok(Some(i));
            }
        }
        Ok(None)
    }

    /// Whether the shard has failed (D268): every call now refuses.
    pub fn is_failed(&self) -> bool {
        self.poisoned
    }

    fn check(&self) -> Result<(), EngineError> {
        if self.poisoned {
            Err(EngineError::Poisoned)
        } else {
            Ok(())
        }
    }

    /// Commits a batch of operation lists. Each list is atomic and sees the
    /// effects of the lists before it. The outer error means the shard
    /// failed (I/O) and is poisoned; inner errors refuse single lists.
    pub fn commit(
        &mut self,
        batch: Vec<OpList>,
    ) -> Result<Vec<Result<Committed, OpError>>, EngineError> {
        let mut results = Vec::with_capacity(batch.len());
        let mut rest: std::collections::VecDeque<OpList> = batch.into();
        while !rest.is_empty() {
            let mut round = self.commit_begin(&mut rest)?;
            let writes = round.take_writes();
            let io: Vec<(u64, &[u8])> = writes.iter().map(|(o, b)| (*o, &b[..])).collect();
            let mut r = if io.is_empty() {
                Ok(())
            } else {
                self.dev.write_batch(&io).and_then(|()| self.dev.flush())
            };
            if let (Ok(()), Some(sup)) = (&r, round.take_seal()) {
                let io: Vec<(u64, &[u8])> = sup.iter().map(|(o, b)| (*o, &b[..])).collect();
                r = self.dev.write_batch(&io).and_then(|()| self.dev.flush());
            }
            results.append(&mut self.commit_end(round, r)?);
        }
        self.commit_done();
        Ok(results)
    }

    /// Plans one round of a commit (I199): takes lists from the front of
    /// `lists` up to what one log record holds, resolves them and applies
    /// them to the index, and returns the writes that make them durable.
    /// The caller writes them, flushes, and hands the outcome to
    /// [`Shard::commit_end`]; nothing else may use the shard in between,
    /// since the index already shows the round. [`Shard::commit`] does all
    /// of it at once.
    pub fn commit_begin(
        &mut self,
        lists: &mut std::collections::VecDeque<OpList>,
    ) -> Result<Round, EngineError> {
        assert!(
            !self.no_index_reads,
            "a commit inside without_index_reads (D462): only calls that change nothing"
        );
        self.check()?;
        assert!(!self.in_flight, "a commit round is already in flight");
        // Short of room for the reserve: nothing has changed yet, and each
        // list asks for its pages before it is planned, so those that
        // can't have them are refused (I513), not the shard failed.
        match self.top_up_tree_pages() {
            Ok(()) | Err(EngineError::NoSpace) => {}
            Err(e) => {
                self.poisoned = true;
                return Err(e);
            }
        }
        self.round_note = RoundNote {
            reserve_at_start: self.tree_pages.borrow().len(),
            ..RoundNote::default()
        };
        match self
            .commit_round(lists)
            .and_then(|r| self.tree_error().map(|()| r))
        {
            Ok(r) => {
                self.in_flight = !r.writes.is_empty() || r.seal.is_some();
                Ok(r)
            }
            Err(e) => {
                if matches!(e, EngineError::NoSpace) {
                    self.failure_note = Some(self.round_note_text());
                }
                self.poisoned = true;
                Err(e)
            }
        }
    }

    /// Ends a round begun by [`Shard::commit_begin`], given whether its
    /// writes and the flush after them succeeded: the log advances and the
    /// extents the round freed can be reused. A failed write poisons the
    /// shard, as in [`Shard::commit`].
    pub fn commit_end(
        &mut self,
        round: Round,
        io: std::io::Result<()>,
    ) -> Result<Vec<Result<Committed, OpError>>, EngineError> {
        self.in_flight = false;
        self.applying.clear();
        if let Err(e) = io {
            self.poisoned = true;
            return Err(e.into());
        }
        if round.nblocks > 0 {
            self.tail_lsn += round.nblocks;
            self.records += 1;
        }
        self.trees_written();
        if let Some(seal) = round.seal {
            self.seal_done(seal);
        }
        self.free_after_reads(round.freed);
        Ok(round.results)
    }

    /// Counts a commit whose rounds have all ended.
    pub fn commit_done(&mut self) {
        self.commits += 1;
    }

    /// Sets the size below which overwrites of held blocks are deferred
    /// (spec/04-decisions.md D22; spec/01-implementation-notes.md I14). 0 redirects
    /// every write to new extents.
    pub fn set_defer_max(&mut self, bytes: usize) {
        self.defer_max = bytes;
    }

    /// Sets how many deferred blocks the shard holds before the next
    /// commit round applies them in place.
    pub fn set_pending_limit(&mut self, blocks: usize) {
        self.pending_limit = blocks;
    }

    /// Sets when block maps switch to and from the dense representation
    /// (D43). Takes effect for later changes; existing maps keep theirs.
    pub fn set_dense_policy(&mut self, policy: crate::DensePolicy) {
        self.index.policy = policy;
    }

    /// The largest list bound ([`estimate`]) the shard accepts.
    pub fn max_list_bytes(&self) -> usize {
        self.max_payload()
    }

    fn max_payload(&self) -> usize {
        (self.ring / 4) as usize * BLOCK - self.hlen()
    }

    fn commit_round(
        &mut self,
        lists: &mut std::collections::VecDeque<OpList>,
    ) -> Result<Round, EngineError> {
        if self.pending.len() > self.pending_limit {
            self.stage_deferred();
        }
        // Fuzzy checkpoints (D43): start one when a quarter of the log is
        // used, write a slice of it each round, and finish it at once if
        // the log reaches three quarters first.
        let used = self.tail_lsn - self.head_lsn;
        let (checkpoints_before, fuzzy_before) = (self.checkpoints, self.fuzzy.is_some());
        let can = !self.ckpt_stalled || self.alloc.free_blocks() >= self.checkpoint_reserve();
        let r = if !can {
            Ok(())
        } else if self.ckpt_stalled {
            // Room again: checkpoint now, which lifts the stall (nothing
            // that would grow the log is let through until then).
            self.checkpoint_inner()
        } else if used > self.ring * 3 / 4 || (self.fuzzy.is_some() && self.tree_pressure()) {
            if self.fuzzy.is_some() {
                self.checkpoint_forced += 1;
            }
            self.checkpoint_inner()
        } else if self.fuzzy.is_some() {
            let slice = if used > self.ring / 2 {
                self.slice_bytes.saturating_mul(8)
            } else {
                self.slice_bytes
            };
            self.checkpoint_slice(slice)
        } else if used > self.ring / 4 || (used > 0 && self.tree_pressure()) {
            self.checkpoint_start()
                .and_then(|()| self.checkpoint_slice(self.slice_bytes))
        } else {
            Ok(())
        };
        self.round_note.reserve_after_checkpoint = self.tree_pages.borrow().len();
        self.round_note.checkpointed =
            self.checkpoints != checkpoints_before || self.fuzzy.is_some() != fuzzy_before;
        match r {
            Err(EngineError::NoSpace) => self.abandon_checkpoint(),
            r => r?,
        }
        // A `Take` names its source, not what it holds: replayed over pages
        // of a checkpoint written on either side of it, it couldn't tell
        // which state they hold. So no checkpoint is in progress when one
        // is logged: replay then starts before it, over pages that are all
        // older, or after it.
        if self.fuzzy.is_some()
            && lists
                .iter()
                .any(|l| l.ops.iter().any(|o| matches!(o, Op::Take(_))))
        {
            match self.checkpoint_inner() {
                Err(EngineError::NoSpace) => self.abandon_checkpoint(),
                r => r?,
            }
        }
        // A stalled checkpoint can't move the log's head: a round takes at
        // most what the ring has left.
        let used = self.tail_lsn - self.head_lsn;
        let room = ((self.ring - used) as usize * BLOCK).saturating_sub(self.hlen());
        let budget = self.max_payload().min(room);
        self.round_fresh.clear();
        let mut results = Vec::new();
        let mut payload = Enc::new();
        payload.u32(0);
        let mut count = 0u32;
        let mut writes: Vec<(u64, WriteBuf)> = Vec::new();
        let mut fx = Effects {
            freed: Vec::new(),
            pending: std::mem::take(&mut self.pending),
            tentative: Default::default(),
        };
        while let Some(list) = lists.front() {
            let est = self.estimate(list);
            // A metadata tree's keys are bounded (D440): a list whose
            // attribute or key-value key would pass it is refused whole.
            if self.meta.is_some() && !meta_keys_fit(list) {
                lists.pop_front();
                results.push(Err(OpError::TooLarge));
                continue;
            }
            if est > budget {
                lists.pop_front();
                results.push(Err(if est > self.max_payload() {
                    OpError::TooLarge
                } else {
                    OpError::NoSpace
                }));
                continue;
            }
            if count > 0 && payload.len() + est > budget {
                break;
            }
            // The trees' pages this list may take: a value of a few MiB
            // takes more than the reserve holds between rounds. Without
            // room for them the list is refused before any of it is
            // planned, and the round goes on (I513): failing the shard
            // over a full device took every PG on it down.
            match self.top_up_tree_pages_for(self.tree_bytes(list)) {
                Ok(()) => {}
                // A list that only frees space may draw the reserve below
                // its low mark, down to a floor kept for such lists (#587):
                // growth stops at the low mark, so without this a device
                // with no free block could never free any.
                Err(EngineError::NoSpace)
                    if only_frees(list)
                        && self.tree_pages.borrow().len() as u64 >= FREEING_FLOOR => {}
                Err(EngineError::NoSpace) => {
                    lists.pop_front();
                    results.push(Err(OpError::NoSpace));
                    continue;
                }
                Err(e) => return Err(e),
            }
            let list = lists.pop_front().unwrap();
            let before = self.tree_pages.borrow().len();
            let summary = list_summary(&list, self.tree_bytes(&list));
            let mut others = Vec::new();
            let planned = self.plan(list, &mut fx, &mut writes, &mut others);
            if self.round_note.lists.len() < 16 {
                self.round_note
                    .lists
                    .push((summary, before, self.tree_pages.borrow().len()));
            }
            match planned {
                Ok((rl, c)) => {
                    // Other objects a list changed (`Absorb`), in the same
                    // record, so the change is atomic.
                    for o in others.iter().chain(std::iter::once(&rl)) {
                        if !o.ops.is_empty() {
                            o.encode(&mut payload);
                            count += 1;
                        }
                    }
                    results.push(Ok(c));
                }
                Err(e) => results.push(Err(e)),
            }
        }
        self.pending = fx.pending;
        // Upkeep's writes go with the round's: no ordering between them
        // matters until the flush, after which the superblock of a
        // checkpoint the round completes names it.
        let mut io: Vec<(u64, WriteBuf)> = std::mem::take(&mut self.staged)
            .into_iter()
            .map(|(at, b)| (at, b.into()))
            .chain(std::mem::take(&mut self.staged_tree))
            .chain(
                std::mem::take(&mut self.staged_ckpt)
                    .into_iter()
                    .map(|(at, b)| (at, b.into())),
            )
            .collect();
        let seal = self.sealing.take();
        if count == 0 {
            return Ok(Round {
                writes: io,
                nblocks: 0,
                freed: fx.freed,
                results,
                seal,
            });
        }
        payload.patch_u32(0, count);
        let group = self.next_group;
        self.next_group += 1;
        let rec = self.encode_record(group, payload.as_slice());
        let nblocks = (rec.len() / BLOCK) as u64;
        let lsn = self.tail_lsn;
        io.extend(writes.into_iter().map(|(pb, b)| (pb * BLOCK as u64, b)));
        let first = (self.ring - lsn % self.ring).min(nblocks);
        if nblocks > first {
            // The record wraps around the ring: two writes.
            let (a, b) = rec.split_at(first as usize * BLOCK);
            for (at, part) in [(lsn, a), (lsn + first, b)] {
                let mut buf = AlignedBuf::zeroed(part.len());
                buf.copy_from_slice(part);
                io.push((self.log_pos(at), buf.into()));
            }
        } else {
            io.push((self.log_pos(lsn), rec.into()));
        }
        Ok(Round {
            writes: io,
            nblocks,
            freed: fx.freed,
            results,
            seal,
        })
    }

    /// Encodes the record at the log's tail; in the second format it names
    /// the record before, and becomes the one the next names (D266).
    fn encode_record(&mut self, group: u64, payload: &[u8]) -> AlignedBuf {
        let nblocks = (self.hlen() + payload.len()).div_ceil(BLOCK);
        let mut buf = AlignedBuf::zeroed(nblocks * BLOCK);
        let mut e = Enc::with_capacity(self.hlen());
        let pcrc = crc32c_append(self.salt, payload);
        e.u32(LOG_MAGIC)
            .u16(if self.v2 { LOG_VERSION2 } else { LOG_VERSION })
            .u16(0)
            .u64(self.tail_lsn)
            .u64(group)
            .u32(nblocks as u32)
            .u32(payload.len() as u32)
            .u32(pcrc);
        if self.v2 {
            e.u32(self.chain).u32(0);
        }
        self.chain = pcrc;
        let hcrc = crc32c_append(self.salt, e.as_slice());
        e.u32(hcrc);
        buf[..self.hlen()].copy_from_slice(e.as_slice());
        buf[self.hlen()..self.hlen() + payload.len()].copy_from_slice(payload);
        buf
    }

    /// Validates one list, resolves its operations and applies them to the
    /// index. Validation happens before anything changes, so a refused list
    /// leaves no trace.
    fn plan(
        &mut self,
        list: OpList,
        fx: &mut Effects,
        writes: &mut Vec<(u64, WriteBuf)>,
        others: &mut Vec<RList>,
    ) -> Result<(RList, Committed), OpError> {
        let key = list.key;
        let cur = self.index.objects.get(&key).map_or(0, |o| o.revision);
        let mut need = 0u64;
        let mut mutates = false;
        // Whether the list can take space (data or index); one that only
        // frees is let through on a full shard, so it can be emptied.
        let mut grows = false;
        // Whether it grows the used space past what it frees (D27's
        // `full`): a new object, or a write to blocks the object doesn't
        // hold yet. Keys and attributes of an object that exists don't
        // count: leases and volume headers are kept so, and their index
        // space comes from the room above `full`.
        let mut takes_room = false;
        let held = self.index.objects.get(&key);
        for op in &list.ops {
            match op {
                Op::AssertRevision(r) if *r != cur => {
                    return Err(OpError::AssertFailed { current: cur });
                }
                Op::AssertExists if cur == 0 => return Err(OpError::AssertFailed { current: 0 }),
                Op::AssertAbsent if cur != 0 => {
                    return Err(OpError::AssertFailed { current: cur });
                }
                Op::AssertRevision(_) | Op::AssertExists | Op::AssertAbsent => {}
                Op::Write { off, data, crcs } => {
                    if off % BLOCK as u64 != 0 || data.len() % BLOCK != 0 {
                        return Err(OpError::Unaligned);
                    }
                    if crcs.as_ref().is_some_and(|c| c.len() != data.len() / BLOCK) {
                        return Err(OpError::Crcs);
                    }
                    need += (data.len() / BLOCK) as u64;
                    mutates = true;
                    grows = true;
                    let n = (data.len() / BLOCK) as u64;
                    takes_room |= !held.is_some_and(|o| o.all_mapped(off / BLOCK as u64, n));
                }
                Op::Zero { off, len } => {
                    if off % BLOCK as u64 != 0 || len % BLOCK as u64 != 0 {
                        return Err(OpError::Unaligned);
                    }
                    mutates = true;
                }
                Op::Absorb(src) | Op::Take(src) if *src == key => {
                    return Err(OpError::SelfAbsorb);
                }
                Op::Refer { off, reference } => {
                    if !self.refs {
                        return Err(OpError::NoReferences);
                    }
                    if off % BLOCK as u64 != 0 {
                        return Err(OpError::Unaligned);
                    }
                    let end = (off / BLOCK as u64).saturating_add(reference.crcs.len() as u64);
                    if !reference.is_valid() || end > crate::tree::mapleaf::MAX_BLOCK + 1 {
                        return Err(OpError::BadReference);
                    }
                    // It frees blocks: let through on a full shard.
                    mutates = true;
                    takes_room |= held.is_none();
                }
                Op::Delete
                | Op::Truncate(_)
                | Op::KvDel(_)
                | Op::KvDelRange(..)
                | Op::RmAttr(_)
                | Op::Absorb(_)
                | Op::Take(_) => mutates = true,
                _ => {
                    mutates = true;
                    grows = true;
                    takes_room |= held.is_none();
                }
            }
        }
        if !mutates {
            return Ok((
                RList {
                    key,
                    ops: Vec::new(),
                },
                Committed { revision: cur },
            ));
        }
        let free = self.alloc.free_blocks();
        if need > free || (grows && (self.ckpt_stalled || need + self.checkpoint_reserve() > free))
        {
            return Err(OpError::NoSpace);
        }
        let total = self.region.data_blocks();
        if takes_room
            && self.full_ratio > 0
            && self.used_blocks() + need > Self::limit(total, self.full_ratio)
        {
            return Err(OpError::NoSpace);
        }
        let mut rops = Vec::new();
        let step = |idx: &mut Index, fx: &mut Effects, rop: ROp, rops: &mut Vec<ROp>| {
            // In a tree (HS22): the object's number goes in the log first,
            // and before whatever creates it, so replay uses the same one.
            if idx.tree.is_some() && !matches!(rop, ROp::Take(_)) {
                let n = match idx.number_of(&key) {
                    Some(n) if rops.is_empty() => Some(n),
                    Some(_) => None,
                    None if !matches!(rop, ROp::Delete | ROp::Drop(_)) => Some(idx.next_number),
                    None => None,
                };
                if let Some(n) = n {
                    let num = ROp::Number(n);
                    idx.apply_op(&key, &num, fx);
                    rops.push(num);
                }
            }
            idx.apply_op(&key, &rop, fx);
            rops.push(rop);
        };
        // Whether the object exists at this point of the list: `Delete`
        // ends it, `Take` of a missing source changes nothing, and any
        // other changing operation (re)creates it.
        let mut alive = cur != 0;
        for op in list.ops {
            match &op {
                Op::AssertRevision(_) | Op::AssertExists | Op::AssertAbsent => {}
                Op::Delete => alive = false,
                Op::Take(src) => alive |= self.index.objects.contains_key(src),
                _ => alive = true,
            }
            match op {
                Op::AssertRevision(_) | Op::AssertExists | Op::AssertAbsent | Op::Touch => {}
                Op::Write { off, data, crcs } => {
                    if data.is_empty() {
                        continue;
                    }
                    let lb = off / BLOCK as u64;
                    let n = (data.len() / BLOCK) as u64;
                    // CRCs that came with the data were checked against it
                    // when it arrived; computing them again here would
                    // also bless data damaged since (I306).
                    let crcs = crcs.unwrap_or_else(|| data.chunks(BLOCK).map(crc32c).collect());
                    // Never under a read in flight, which may have
                    // planned the old data from the device (D190).
                    let mut deferred_pbs: Vec<u64> = Vec::new();
                    let deferred = data.len() < self.defer_max
                        && self.reads.is_empty()
                        && self.index.objects.get(&key).is_some_and(|o| {
                            // One lookup of the range: a tree's walks its
                            // leaves once (HS22).
                            let locs = o.lookup_range(lb, n);
                            let ok = locs.iter().all(|l| match l {
                                Loc::Mapped { pblock, .. } => {
                                    !in_ranges(&self.round_fresh, *pblock)
                                }
                                // A reference is replaced by new blocks.
                                Loc::Hole | Loc::Ref(_) => false,
                            });
                            if ok {
                                deferred_pbs = locs
                                    .iter()
                                    .map(|l| match l {
                                        Loc::Mapped { pblock, .. } => *pblock,
                                        _ => unreachable!("checked above"),
                                    })
                                    .collect();
                            }
                            ok
                        });
                    if deferred {
                        let pbs = std::mem::take(&mut deferred_pbs);
                        step(
                            &mut self.index,
                            fx,
                            ROp::Deferred(Box::new(DeferredWrite {
                                lb,
                                data: data.into_vec(),
                                crcs,
                                pbs,
                            })),
                            &mut rops,
                        );
                    } else {
                        let runs = self.alloc.alloc(n).expect("space checked");
                        let mut done = 0usize;
                        for (pb, len) in runs {
                            self.round_fresh.insert(pb, len);
                            let len = len as usize;
                            // A received payload starts on a block, and so
                            // does every run of it: written as it is (I343).
                            let run = data.slice(done * BLOCK..(done + len) * BLOCK);
                            writes.push((
                                pb,
                                if run.is_aligned() {
                                    WriteBuf::Shared(run)
                                } else {
                                    AlignedBuf::from_slice(&run).into()
                                },
                            ));
                            step(
                                &mut self.index,
                                fx,
                                ROp::Map {
                                    lb: lb + done as u64,
                                    pblock: pb,
                                    crcs: crcs[done..done + len].to_vec(),
                                },
                                &mut rops,
                            );
                            done += len;
                        }
                    }
                    let end = off + n * BLOCK as u64;
                    let size = self.index.objects.get(&key).map_or(0, |o| o.size);
                    if end > size {
                        step(&mut self.index, fx, ROp::SetSize(end), &mut rops);
                    }
                }
                Op::Zero { off, len } => step(
                    &mut self.index,
                    fx,
                    ROp::Unmap {
                        lb: off / BLOCK as u64,
                        n: len / BLOCK as u64,
                    },
                    &mut rops,
                ),
                Op::Truncate(size) => {
                    let lb = size.div_ceil(BLOCK as u64);
                    step(
                        &mut self.index,
                        fx,
                        ROp::Unmap {
                            lb,
                            n: u64::MAX - lb,
                        },
                        &mut rops,
                    );
                    step(&mut self.index, fx, ROp::SetSize(size), &mut rops);
                }
                Op::SetAttr(k, v) => step(&mut self.index, fx, ROp::SetAttr(k, v), &mut rops),
                Op::RmAttr(k) => step(&mut self.index, fx, ROp::RmAttr(k), &mut rops),
                Op::KvPut(k, v) => step(&mut self.index, fx, ROp::KvPut(k, v), &mut rops),
                Op::KvDel(k) => step(&mut self.index, fx, ROp::KvDel(k), &mut rops),
                Op::KvDelRange(a, b) => step(&mut self.index, fx, ROp::KvDelRange(a, b), &mut rops),
                Op::Delete => {
                    // The tree drops the object's entries by number, even
                    // when replayed over a checkpoint without it.
                    if let Some(n) = self.index.number_of(&key) {
                        step(&mut self.index, fx, ROp::Drop(n), &mut rops);
                    }
                    step(&mut self.index, fx, ROp::Delete, &mut rops)
                }
                Op::Take(src) => {
                    if self.index.objects.contains_key(&src) {
                        // What this object held before goes, by number.
                        if let Some(n) = self.index.number_of(&key) {
                            step(&mut self.index, fx, ROp::Drop(n), &mut rops);
                        }
                        step(&mut self.index, fx, ROp::Take(src), &mut rops);
                    }
                }
                Op::Refer { off, reference } => {
                    let lb = off / BLOCK as u64;
                    let end = (lb + reference.crcs.len() as u64) * BLOCK as u64;
                    step(
                        &mut self.index,
                        fx,
                        ROp::Ref {
                            lb,
                            r: Box::new(reference),
                        },
                        &mut rops,
                    );
                    let size = self.index.objects.get(&key).map_or(0, |o| o.size);
                    if end > size {
                        step(&mut self.index, fx, ROp::SetSize(end), &mut rops);
                    }
                }
                Op::Absorb(src) => {
                    let Some(s) = self.index.objects.get(&src) else {
                        continue;
                    };
                    let ssize = s.size;
                    let mine = self.index.objects.get(&key);
                    // The source's blocks this object lacks, as runs.
                    let mut moves: Vec<(u64, u64, Vec<u32>)> = Vec::new();
                    for (lb, pb, crcs) in s.blocks.runs() {
                        for (i, crc) in crcs.into_iter().enumerate() {
                            let (l, p) = (lb + i as u64, pb + i as u64);
                            if mine.is_some_and(|o| o.all_mapped(l, 1)) {
                                continue;
                            }
                            match moves.last_mut() {
                                Some((ml, mp, mc))
                                    if *ml + mc.len() as u64 == l && *mp + mc.len() as u64 == p =>
                                {
                                    mc.push(crc)
                                }
                                _ => moves.push((l, p, vec![crc])),
                            }
                        }
                    }
                    // Its references this object lacks, cut where it holds
                    // blocks (format 7): they own no blocks, so the
                    // source's drop frees nothing of theirs.
                    let mut ref_moves: Vec<(u64, crate::Reference)> = Vec::new();
                    for (lb, r) in s.blocks.references() {
                        let mut from = None;
                        for k in 0..=r.crcs.len() as u64 {
                            let lack = k < r.crcs.len() as u64
                                && !mine.is_some_and(|o| o.all_mapped(lb + k, 1));
                            match (lack, from) {
                                (true, None) => from = Some(k),
                                (false, Some(f)) => {
                                    ref_moves.push((lb + f, r.slice(f, k - f)));
                                    from = None;
                                }
                                _ => {}
                            }
                        }
                    }
                    // The source gives the moved blocks up, then is deleted:
                    // only the blocks this object overrides are freed.
                    let mut sops: Vec<ROp> = moves
                        .iter()
                        .map(|(l, _, c)| ROp::Forget {
                            lb: *l,
                            n: c.len() as u64,
                        })
                        .collect();
                    if let Some(n) = self.index.number_of(&src) {
                        sops.insert(0, ROp::Number(n));
                        sops.push(ROp::Drop(n));
                    }
                    sops.push(ROp::Delete);
                    for op in &sops {
                        self.index.apply_op(&src, op, fx);
                    }
                    others.push(RList {
                        key: src,
                        ops: sops,
                    });
                    for (lb, pblock, crcs) in moves {
                        step(
                            &mut self.index,
                            fx,
                            ROp::Map { lb, pblock, crcs },
                            &mut rops,
                        );
                    }
                    for (lb, r) in ref_moves {
                        step(
                            &mut self.index,
                            fx,
                            ROp::Ref { lb, r: Box::new(r) },
                            &mut rops,
                        );
                    }
                    let size = self.index.objects.get(&key).map_or(0, |o| o.size);
                    if ssize > size {
                        step(&mut self.index, fx, ROp::SetSize(ssize), &mut rops);
                    }
                }
            }
        }
        // A list that ends with the object deleted leaves no revision; one
        // that ends with it existing (even a `Touch` of an absent object,
        // which resolves to nothing else) gives it the next revision, and
        // `SetRevision` creates it if needed.
        let revision = if alive {
            let r = self.next_revision;
            self.next_revision += 1;
            step(&mut self.index, fx, ROp::SetRevision(r), &mut rops);
            r
        } else {
            0
        };
        Ok((RList { key, ops: rops }, Committed { revision }))
    }

    /// Writes deferred data in place (without a flush: the log still holds
    /// it until the next checkpoint), in this shard's own device calls.
    pub fn apply_deferred(&mut self) -> Result<(), EngineError> {
        self.check()?;
        assert!(!self.in_flight, "a commit round is in flight");
        self.stage_deferred();
        self.write_staged()
    }

    /// Moves the deferred blocks to `staged`, as writes in place, one per
    /// run of consecutive blocks; reads find them in `applying` until
    /// they are written.
    fn stage_deferred(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending);
        let mut run: Option<(u64, Vec<u8>)> = None;
        for (pb, data) in &pending {
            match &mut run {
                Some((start, v)) if *start + (v.len() / BLOCK) as u64 == *pb => {
                    v.extend_from_slice(data)
                }
                _ => {
                    if let Some((s, v)) = run.take() {
                        self.staged
                            .push((s * BLOCK as u64, AlignedBuf::from_slice(&v)));
                    }
                    run = Some((*pb, data.to_vec()));
                }
            }
        }
        if let Some((s, v)) = run {
            self.staged
                .push((s * BLOCK as u64, AlignedBuf::from_slice(&v)));
        }
        self.applying.extend(pending);
    }

    /// Makes what upkeep staged outside a commit round, in this shard's
    /// own device calls: the writes, then a checkpoint's superblock after
    /// a flush. A failure poisons the shard.
    fn write_staged(&mut self) -> Result<(), EngineError> {
        let mut writes = std::mem::take(&mut self.staged);
        writes.append(&mut self.staged_ckpt);
        let tree = std::mem::take(&mut self.staged_tree);
        let seal = self.sealing.take();
        let io: Vec<(u64, &[u8])> = writes
            .iter()
            .map(|(o, b)| (*o, &b[..]))
            .chain(tree.iter().map(|(o, b)| (*o, &b[..])))
            .collect();
        let mut r = if io.is_empty() {
            Ok(())
        } else {
            self.dev.write_batch(&io)
        };
        if let (Ok(()), Some(s)) = (&r, &seal) {
            let sup: Vec<(u64, &[u8])> = s.sup.iter().map(|(o, b)| (*o, &b[..])).collect();
            r = self
                .dev
                .flush()
                .and_then(|()| self.dev.write_batch(&sup))
                .and_then(|()| self.dev.flush());
        }
        self.applying.clear();
        if r.is_ok() {
            self.trees_written();
        }
        if let Err(e) = r {
            self.poisoned = true;
            return Err(e.into());
        }
        if let Some(s) = seal {
            self.seal_done(s);
        }
        Ok(())
    }

    /// Writes a checkpoint of the index and moves the log's head to its
    /// tail, so the whole ring is free again.
    pub fn checkpoint(&mut self) -> Result<(), EngineError> {
        assert!(
            !self.no_index_reads,
            "a checkpoint inside without_index_reads (D462)"
        );
        self.check()?;
        assert!(!self.in_flight, "a commit round is in flight");
        let r = self.checkpoint_inner();
        match &r {
            Err(EngineError::NoSpace) => self.abandon_checkpoint(),
            Err(_) => self.poisoned = true,
            Ok(()) => {}
        }
        r?;
        self.write_staged()
    }

    /// Gives up a checkpoint that found no room: frees the pages it wrote,
    /// puts back the page bounds it cut or dropped, and marks every page it
    /// was to write, so the next one writes them. The shard stays usable;
    /// changes that take space are refused until a checkpoint completes.
    fn abandon_checkpoint(&mut self) {
        self.ckpt_stalled = true;
        // The trees' staged pages go out anyway: their cache let them go.
        if !self.staged_tree.is_empty() {
            let w = std::mem::take(&mut self.staged_tree);
            let io: Vec<(u64, &[u8])> = w.iter().map(|(o, b)| (*o, &b[..])).collect();
            if self.dev.write_batch(&io).is_err() {
                self.poisoned = true;
            } else {
                self.trees_written();
            }
        }
        // Pages not yet written go with it: their extents are free again.
        self.staged_ckpt.clear();
        let Some(f) = self.fuzzy.take() else { return };
        for loc in f.written.values() {
            for &(s, n) in &loc.runs {
                self.alloc.free(s, n);
                // Written, never named: discarded at once.
                if let Some(d) = self.discards.as_mut() {
                    add_run(&mut d.ready, s, n);
                }
            }
        }
        // The bounds are the last checkpoint's pages again; a mark on a
        // bound that goes moves to the page that now holds its range.
        self.index.bounds = self.pages.keys().flatten().cloned().collect();
        let marks = std::mem::take(&mut self.index.dirty);
        for b in marks {
            let page = self.index.page_of(&b).cloned();
            self.index.mark(page);
        }
        for p in f.replaced.iter().chain(f.todo.iter()) {
            let page = match p {
                Some(b) => self.index.page_of(b).cloned(),
                None => None,
            };
            self.index.mark(page);
        }
    }

    /// Starts or stops discarding freed blocks (D275). Started right after
    /// opening, while nothing is in the log since the checkpoint every open
    /// writes, every free block is queued too, so space freed before a
    /// crash, or by a build without discards, is discarded once; unless the
    /// open found a clean superblock (D545), whose free space was discarded
    /// already, and which queued what the log freed since.
    pub fn set_discard(&mut self, on: bool) {
        if !on {
            self.discards = None;
            return;
        }
        if self.discards.is_some() {
            return;
        }
        let mut d = Discards::default();
        if self.head_lsn == self.tail_lsn && self.fuzzy.is_none() && self.sealing.is_none() {
            for (s, n) in self.alloc.free_within(0, u64::MAX) {
                add_run(&mut d.ready, s, n);
            }
        }
        self.discards = Some(d);
    }

    /// Whether this open found a clean superblock (D545): only what the
    /// log freed since its checkpoint was queued to discard.
    pub fn opened_clean(&self) -> bool {
        self.opened_clean
    }

    /// The free extents, as runs of blocks. For tests and diagnostics.
    pub fn free_extents(&self) -> Vec<(u64, u64)> {
        self.alloc.free_within(0, u64::MAX)
    }

    /// Names the last checkpoint again in a new superblock, once nothing
    /// freed before it waits for a discard (D545), so a start after a crash
    /// discards only what the log frees since, not every free block. Two
    /// steps, each a superblock written and flushed: the first (`dup` set)
    /// lets go of what the checkpoint itself freed, which then waits for
    /// discards; the second marks the superblock clean. A checkpoint's
    /// superblock is never clean, so each checkpoint needs both again.
    /// Does nothing while a checkpoint or commit round runs, a discard is
    /// taken, or anything freed before the checkpoint is queued.
    pub fn seal_discards(&mut self, dup: bool) -> Result<DiscardSeal, EngineError> {
        self.check()?;
        let Some(d) = self.discards.as_ref() else {
            return Ok(DiscardSeal::NotNow);
        };
        if self.in_flight
            || self.fuzzy.is_some()
            || self.sealing.is_some()
            || !d.ready.is_empty()
            || !d.sealing.is_empty()
            || !d.window.is_empty()
            || d.taken > 0
        {
            return Ok(DiscardSeal::NotNow);
        }
        let Some(mut sup) = self.cur_super.clone() else {
            return Ok(DiscardSeal::NotNow);
        };
        let step = if !d.after_seal.is_empty() {
            if !dup {
                return Ok(DiscardSeal::NotNow);
            }
            DiscardSeal::Named
        } else if sup.clean {
            return Ok(DiscardSeal::Clean);
        } else {
            DiscardSeal::Clean
        };
        sup.seq = self.super_seq + 1;
        sup.clean = step == DiscardSeal::Clean;
        let buf = sup.encode();
        let io: Vec<(u64, &[u8])> = super_slots(&self.region, self.v2, sup.seq)
            .into_iter()
            .map(|at| (at, &buf[..]))
            .collect();
        if let Err(e) = self.dev.write_batch(&io).and_then(|()| self.dev.flush()) {
            self.poisoned = true;
            return Err(e.into());
        }
        self.super_seq = sup.seq;
        self.cur_super = Some(sup);
        if let Some(d) = self.discards.as_mut() {
            let after = std::mem::take(&mut d.after_seal);
            merge_runs(&mut d.ready, after);
        }
        Ok(step)
    }

    /// Up to `max_blocks` of freed blocks ready to discard (D275), as runs
    /// of blocks: only the parts still free, which stay out of the
    /// allocator until [`Shard::discards_done`] returns them, so nothing
    /// is written there while the discard is in flight. Parts reused since
    /// they were freed are dropped from the queue. At most an eighth of the
    /// free space is taken at once, so writes go on meanwhile.
    pub fn take_discards(&mut self, max_blocks: u64) -> Vec<(u64, u64)> {
        let max_blocks = max_blocks.min(self.alloc.free_blocks() / DISCARD_SHARE);
        let Some(d) = self.discards.as_mut().filter(|_| !self.poisoned) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        // Queued blocks looked at: those reused since count too, so that a
        // queue of them can't make one call long.
        let mut seen = 0;
        while seen < max_blocks {
            let Some((s, n)) = d.ready.pop_first() else {
                break;
            };
            let n = if n > max_blocks - seen {
                let keep = max_blocks - seen;
                d.ready.insert(s + keep, n - keep);
                keep
            } else {
                n
            };
            seen += n;
            for (fs, fn_) in self.alloc.free_within(s, n) {
                let reserved = self.alloc.reserve(fs, fn_);
                debug_assert!(reserved, "a free run reserves");
                out.push((fs, fn_));
            }
        }
        d.taken += out.iter().map(|r| r.1).sum::<u64>();
        out
    }

    /// Discards made for [`Shard::take_discards`]'s runs have ended, well
    /// (`ok`) or not: the blocks are free again.
    pub fn discards_done(&mut self, runs: &[(u64, u64)], ok: bool) {
        if let Some(d) = self.discards.as_mut() {
            let n: u64 = runs.iter().map(|r| r.1).sum();
            d.taken = d.taken.saturating_sub(n);
        }
        for &(s, n) in runs {
            self.alloc.free(s, n);
            if ok {
                self.discarded += n;
            }
        }
    }

    /// Where the last checkpoint is on the device: its directory, the
    /// directory's copy (empty without one), and each page, in key order.
    /// For tests and diagnostics.
    pub fn checkpoint_layout(&self) -> CheckpointLayout {
        CheckpointLayout {
            directory: self.ckpt.as_ref().map_or(Vec::new(), |c| c.runs.clone()),
            directory_copy: self.ckpt.as_ref().map_or(Vec::new(), |c| c.copy.clone()),
            pages: self.pages.values().map(|p| p.runs.clone()).collect(),
        }
    }

    /// Whether opening read the checkpoint directory's second copy, the
    /// first being damaged (D269).
    pub fn directory_copy_read(&self) -> bool {
        self.directory_copy_read
    }

    /// Reads page `i` of the last checkpoint (in key order) and checks it
    /// against the directory (D269). A damaged one, or one that can't be
    /// read, is marked changed and a checkpoint written at once, so a
    /// restart never needs it; returns whether it was damaged. Past the
    /// last page, nothing is read. The caller holds the shard between
    /// commit rounds.
    pub fn scrub_checkpoint_page(&mut self, i: usize) -> Result<bool, EngineError> {
        self.check()?;
        let Some((bound, p)) = self.pages.iter().nth(i) else {
            return Ok(false);
        };
        let sound = self
            .read_extents(&p.runs, p.len)
            .is_ok_and(|b| crc32c(&b[..p.len as usize]) == p.crc);
        if sound {
            return Ok(false);
        }
        // Its range's page now: a fuzzy checkpoint may have cut or dropped
        // bounds since this one was named.
        let page = match bound {
            Some(b) => self.index.page_of(b).cloned(),
            None => None,
        };
        self.index.mark(page);
        self.checkpoint_damage += 1;
        self.rewrite_checkpoint()?;
        Ok(true)
    }

    /// The pass's list of index pages (D452). For tests and diagnostics.
    pub fn index_scrub_list(&self) -> &[IndexPage] {
        &self.index_scrub
    }

    /// Starts a pass of deep scrub over the index (D452): lists every page
    /// of the trees with the checksum its parent records, reading only
    /// inner pages, and the pages the last checkpoint names that the trees
    /// have replaced since; returns how many. The metadata tree's value
    /// chains join the list as scrub reads the leaves that name them, so
    /// it grows during the pass ([`Shard::index_scrub_list`]). 0 for a
    /// shard without trees. An inner page the listing reads from the
    /// device and finds wrong wasn't cached, so it can't be written back:
    /// the shard fails (D268).
    pub fn index_scrub_start(&mut self) -> Result<usize, EngineError> {
        self.check()?;
        let links = self.scrub_lookup(Self::current_links)?;
        let mut list: Vec<IndexPage> = links
            .iter()
            .map(|(&pno, &(want, meta))| IndexPage {
                pno,
                want,
                meta,
                leaf: None,
            })
            .collect();
        list.sort_by_key(|p| p.pno);
        // No parent of the current trees records these; each is checked
        // against its own checksum (D453).
        list.extend(self.held_index_pages().into_iter().map(|pno| IndexPage {
            pno,
            want: None,
            meta: false,
            leaf: None,
        }));
        self.index_links_built += 1;
        self.index_now = (self.link_gen, links);
        self.index_scrub = list;
        Ok(self.index_scrub.len())
    }

    /// The current trees' links but their value chains: inner pages read,
    /// which the cache keeps (D411), leaves named.
    fn current_links(&mut self) -> Result<HashMap<u64, (Option<u32>, bool)>, EngineError> {
        let mut out = HashMap::new();
        if let Some(t) = &self.tree {
            out.extend(t.get().links()?.into_iter().map(|(p, w)| (p, (w, false))));
        }
        if let Some(m) = &self.meta {
            out.extend(
                m.get()
                    .links_shallow()?
                    .into_iter()
                    .map(|(p, w)| (p, (w, true))),
            );
        }
        Ok(out)
    }

    /// Runs a lookup scrub needs; an error from it (a page it read that
    /// isn't what its parent names, or one that can't be read) is damage
    /// that can't be written back: counted, and the shard fails (D268)
    /// rather than scrub stopping with the damage unseen.
    fn scrub_lookup<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        f(self).inspect_err(|_| {
            self.index_damage += 1;
            self.poisoned = true;
        })
    }

    /// Pages replaced since the last checkpoint that it still names, both
    /// trees'.
    fn held_index_pages(&self) -> Vec<u64> {
        let mut out = Vec::new();
        if let Some(t) = &self.tree {
            out.extend(t.get().held_pages());
        }
        if let Some(m) = &self.meta {
            out.extend(m.get().held_pages());
        }
        out
    }

    /// What names page `entry.pno` now, with the checksum it records:
    /// `None` if nothing does. A value-chain page is looked up in the
    /// chains of the leaf that named it, if that leaf is still current;
    /// any other in the current links, made again only once a checkpoint
    /// has happened since they were.
    fn named_now(&mut self, entry: &IndexPage) -> Result<Option<(Option<u32>, bool)>, EngineError> {
        if self.index_now.0 != self.link_gen {
            self.index_links_built += 1;
            self.index_now = (self.link_gen, self.current_links()?);
        }
        let Some(leaf) = entry.leaf else {
            return Ok(self.index_now.1.get(&entry.pno).copied());
        };
        // Still the metadata tree's: its number may have gone to another
        // page, of either tree, since.
        let Some(&(want, true)) = self.index_now.1.get(&leaf) else {
            return Ok(None);
        };
        let m = self
            .meta
            .clone()
            .expect("a value chain is the metadata tree's");
        let chains = m.get().chains_of(leaf, want)?;
        Ok(chains
            .into_iter()
            .find(|c| c.0 == entry.pno)
            .map(|(_, w)| (w, true)))
    }

    /// Reads page `i` of the pass [`Shard::index_scrub_start`] listed from
    /// the device, past the cache (D452, D453):
    ///
    /// - a page the last checkpoint names that the trees have replaced
    ///   since is checked against its own checksum; damaged, a checkpoint
    ///   written now makes it unneeded;
    /// - any other against its own checksum and the one its parent records.
    ///   One that fails is looked up again (the trees may have moved on
    ///   since the list was made) and read again; damage that remains is
    ///   written back from the cache where the cache holds the page as its
    ///   parent names it, and otherwise fails the shard (D268), whose data
    ///   the other copies rebuild.
    ///
    /// Returns the repair made, if any. Past the list, nothing is read.
    /// The caller holds the shard between commit rounds.
    pub fn scrub_index_page(&mut self, i: usize) -> Result<Option<IndexRepair>, EngineError> {
        self.check()?;
        let Some(&entry) = self.index_scrub.get(i) else {
            return Ok(None);
        };
        let pno = entry.pno;
        // Replaced since the last checkpoint, now: listed so at the start
        // or since.
        if self.held_index_pages().contains(&pno) {
            return self.scrub_held_page(pno);
        }
        if self.check_index_page(&entry).is_ok() {
            return Ok(None);
        }
        // Still named so? Changed since the list, it is checked next pass.
        let Some((want, meta)) = self.scrub_lookup(|sh| sh.named_now(&entry))? else {
            return Ok(None);
        };
        let now = IndexPage {
            want,
            meta,
            ..entry
        };
        let Err(e) = self.check_index_page(&now) else {
            return Ok(None);
        };
        self.index_damage += 1;
        let rewritten = match (meta, &self.tree, &self.meta) {
            (false, Some(t), _) => t.get().rewrite(pno, want),
            (true, _, Some(m)) => m.get().rewrite(pno, want),
            _ => Ok(false),
        };
        if matches!(rewritten, Ok(true)) && self.check_index_page(&now).is_ok() {
            self.index_rewritten += 1;
            return Ok(Some(IndexRepair::Rewritten));
        }
        self.poisoned = true;
        Err(e)
    }

    /// A page the last checkpoint names that the trees have replaced since
    /// (D453): read from the device against its own checksum. Damaged, it
    /// is made unneeded by a checkpoint written now, which names the
    /// current trees instead, as a damaged checkpoint page is (D269).
    fn scrub_held_page(&mut self, pno: u64) -> Result<Option<IndexRepair>, EngineError> {
        let read = |sh: &Self| -> Result<(), EngineError> {
            let mut b = AlignedBuf::zeroed(BLOCK);
            sh.dev.read(pno * BLOCK as u64, &mut b)?;
            let seed = crc32c_append(crc32c(&sh.device_id.to_le_bytes()), &sh.shard.to_le_bytes());
            crate::tree::page::check(&b, pno, seed).map(|_| ())
        };
        if read(self).is_ok() || read(self).is_ok() {
            return Ok(None);
        }
        self.index_damage += 1;
        self.checkpoint()?;
        self.index_checkpointed += 1;
        Ok(Some(IndexRepair::Checkpointed))
    }

    /// Checks a page on the device; a metadata page found sound adds the
    /// value-chain pages it names to the pass's list, each with the leaf
    /// that named its chain.
    fn check_index_page(&mut self, page: &IndexPage) -> Result<(), EngineError> {
        match (page.meta, &self.tree, &self.meta) {
            (false, Some(t), _) => t.get().check_on_device(page.pno, page.want),
            (true, _, Some(m)) => {
                let more = m.get().check_on_device(page.pno, page.want)?;
                let leaf = page.leaf.or(Some(page.pno));
                self.index_scrub
                    .extend(more.into_iter().map(|(pno, want)| IndexPage {
                        pno,
                        want,
                        meta: true,
                        leaf,
                    }));
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Reads both copies of the last checkpoint's directory (D269). If one
    /// is damaged, or the checkpoint is from before copies, a checkpoint
    /// is written at once, with both; returns whether one was damaged.
    pub fn scrub_checkpoint_directory(&mut self) -> Result<bool, EngineError> {
        self.check()?;
        let Some(c) = self.ckpt.clone() else {
            return Ok(false);
        };
        let damaged = self.read_directory(&c.runs, &c).is_none()
            || (!c.copy.is_empty() && self.read_directory(&c.copy, &c).is_none());
        self.checkpoint_damage += damaged as u64;
        if damaged || c.copy.is_empty() {
            self.rewrite_checkpoint()?;
        }
        Ok(damaged)
    }

    /// Writes a checkpoint now for scrub's repairs: first finishes one
    /// that is running (its pages were chosen before the mark), then
    /// writes the pages marked since.
    fn rewrite_checkpoint(&mut self) -> Result<(), EngineError> {
        if self.fuzzy.is_some() {
            self.checkpoint()?;
        }
        self.checkpoint()
    }

    /// True while a fuzzy checkpoint is being written.
    pub fn checkpoint_in_progress(&self) -> bool {
        self.fuzzy.is_some()
    }

    /// Sets how many checkpoint bytes each commit round writes while a
    /// fuzzy checkpoint runs (tests make it small to get many slices). 0
    /// holds a checkpoint until the log forces it (benchmarks of replay).
    pub fn set_checkpoint_slice(&mut self, bytes: usize) {
        self.slice_bytes = bytes;
    }

    /// Finishes a checkpoint now: starts one if none is running, and
    /// writes every remaining slice.
    fn checkpoint_inner(&mut self) -> Result<(), EngineError> {
        if self.fuzzy.is_none() {
            self.checkpoint_start()?;
        }
        while self.fuzzy.is_some() {
            self.checkpoint_slice(usize::MAX)?;
        }
        Ok(())
    }

    /// Blocks the next checkpoint may need, kept free for it: every page
    /// written anew (the pages it replaces are freed only once it is
    /// named) and the directory, with room for the index to grow until
    /// then. Without it, a full shard's checkpoint fails and poisons it.
    fn checkpoint_reserve(&self) -> u64 {
        let blocks = |len: u64| len.div_ceil(BLOCK as u64);
        let pages: u64 = self.pages.values().map(|p| blocks(p.len) + 1).sum();
        let legacy: u64 = self.legacy_blob.iter().map(|r| r.1).sum();
        // The directory and its copy (D269).
        let dir = 2 * self.ckpt.as_ref().map_or(1, |c| blocks(c.len));
        let base = pages + legacy + dir + 1;
        base + base / 4 + 8
    }

    /// Refuses, past `thousandths` of the data region, changes that grow
    /// the used space (04-decisions.md D27): new objects, and writes to
    /// blocks an object doesn't hold. Overwrites, an existing object's keys
    /// and attributes, deletes and the rest go on, in the room above it. 0
    /// lifts the limit.
    pub fn set_full_ratio(&mut self, thousandths: u16) {
        self.full_ratio = thousandths;
    }

    /// Whether the used space is past `thousandths` of the data region
    /// (D27's thresholds, D182's `backfillfull`).
    pub fn past(&self, thousandths: u16) -> bool {
        self.used_blocks() > Self::limit(self.region.data_blocks(), thousandths)
    }

    fn used_blocks(&self) -> u64 {
        self.region.data_blocks() - self.alloc.free_blocks()
    }

    fn limit(total: u64, thousandths: u16) -> u64 {
        (total as u128 * thousandths as u128 / 1000) as u64
    }

    /// Sets the size at which checkpoint pages are cut (tests make it
    /// small to get many pages).
    pub fn set_checkpoint_page(&mut self, bytes: usize) {
        self.page_bytes = bytes.max(1);
    }

    /// Starts a fuzzy checkpoint at the current log position: replay will
    /// start there, so everything before it must be in the checkpoint or
    /// durable in place (deferred writes are applied now, and flushed
    /// before the superblock names the checkpoint). It writes the pages
    /// changed since the last one began (D105): a page nothing changed
    /// since then holds what replay from here needs.
    fn checkpoint_start(&mut self) -> Result<(), EngineError> {
        let _timed = crate::work::Staging::start();
        self.stage_deferred();
        // Freed so far: discarded once this checkpoint is named (D275).
        if let Some(d) = self.discards.as_mut() {
            let next = std::mem::take(&mut d.next);
            merge_runs(&mut d.sealing, next);
            let window = std::mem::take(&mut d.window);
            merge_runs(&mut d.sealing, window);
        }
        if self.meta.is_none() && !self.pages.contains_key(&None) {
            // A new shard: the first page is always written.
            self.index.mark(None);
        }
        let todo = self.index.take_dirty().into();
        // With a metadata tree (X3) the checkpoint writes no pages: the
        // tree holds the objects, and any pages from before go.
        let (todo, replaced) = if self.meta.is_some() {
            self.index.bounds.clear();
            (Default::default(), self.pages.keys().cloned().collect())
        } else {
            (todo, Vec::new())
        };
        let child_crcs = self.has_child_crcs();
        let mut links_delta: Vec<LinksDelta> = Vec::new();
        self.fuzzy = Some(Fuzzy {
            start_lsn: self.tail_lsn,
            start_chain: self.chain,
            next_revision: self.next_revision,
            next_group: self.next_group,
            todo,
            cur: None,
            written: BTreeMap::new(),
            replaced,
            // The trees as of here: their pages go with this round's
            // writes, durable before the superblock that names them.
            tree_root: match &self.tree {
                Some(t) => {
                    let retired = t.get().retired_pages();
                    let (root, w) = t.get().stage();
                    links_delta.push((false, retired, written_links(&w, false, child_crcs)));
                    self.staged_tree.extend(w);
                    Some(root)
                }
                None => None,
            },
            meta_root: match &self.meta {
                Some(m) => {
                    let retired = m.get().retired_pages();
                    let (root, w) = m.get().stage();
                    links_delta.push((true, retired, written_links(&w, true, child_crcs)));
                    self.staged_tree.extend(w);
                    Some(root)
                }
                None => None,
            },
        });
        // Deep scrub's map of what names each page, kept up to date with
        // what this checkpoint changed rather than walked again (I536).
        let current = self.index_now.0 == self.link_gen;
        self.link_gen += 1;
        if current {
            let links = &mut self.index_now.1;
            for (meta, retired, written) in links_delta {
                for pno in retired {
                    links.remove(&pno);
                }
                for (pno, want) in written {
                    links.insert(pno, (want, meta));
                }
            }
            self.index_now.0 = self.link_gen;
        }
        Ok(())
    }

    /// Encodes changed pages until about `budget` bytes are done, writing
    /// each piece as it is cut, and finishes the checkpoint once every
    /// changed page is written.
    fn checkpoint_slice(&mut self, budget: usize) -> Result<(), EngineError> {
        let mut f = self.fuzzy.take().expect("a checkpoint in progress");
        let r = self.write_pages(&mut f, budget);
        match r {
            Ok(true) => self.checkpoint_finish(f),
            Ok(false) => {
                self.fuzzy = Some(f);
                self.checkpoint_slices += 1;
                Ok(())
            }
            Err(e) => {
                self.fuzzy = Some(f);
                Err(e)
            }
        }
    }

    /// Returns whether every changed page is written.
    fn write_pages(&mut self, f: &mut Fuzzy, budget: usize) -> Result<bool, EngineError> {
        use std::ops::Bound;
        if budget == 0 {
            return Ok(false);
        }
        let mut spent = 0usize;
        loop {
            let mut c = match f.cur.take() {
                Some(c) => c,
                None => {
                    let Some(first) = f.todo.pop_front() else {
                        return Ok(true);
                    };
                    // A page dropped since it was marked: its range is the
                    // page before's, which the change marked too.
                    if first
                        .as_ref()
                        .is_some_and(|b| !self.index.bounds.contains(b))
                    {
                        continue;
                    }
                    let end = match &first {
                        None => self.index.bounds.iter().next(),
                        Some(b) => self
                            .index
                            .bounds
                            .range((Bound::Excluded(b), Bound::Unbounded))
                            .next(),
                    }
                    .cloned();
                    f.replaced.push(first.clone());
                    Cur {
                        piece: first.clone(),
                        first,
                        end,
                        last: None,
                        buf: page_head(),
                        objects: false,
                    }
                }
            };
            let lo = match (&c.last, &c.piece) {
                (Some(k), _) => Bound::Excluded(k.clone()),
                (None, Some(b)) => Bound::Included(b.clone()),
                (None, None) => Bound::Unbounded,
            };
            let hi = match &c.end {
                Some(e) => Bound::Excluded(e.clone()),
                None => Bound::Unbounded,
            };
            let mut cut = None;
            let mut done = true;
            for (k, o) in self.index.objects.range((lo, hi)) {
                if c.objects && c.buf.len() >= self.page_bytes {
                    cut = Some(k.clone());
                    done = false;
                    break;
                }
                if spent >= budget {
                    done = false;
                    break;
                }
                let before = c.buf.len();
                c.buf.u8(1);
                crate::index::encode_object(k, o, &mut c.buf);
                spent += c.buf.len() - before;
                c.objects = true;
                c.last = Some(k.clone());
            }
            if let Some(k) = cut {
                // Cut here: the rest of the page is a page of its own.
                self.write_piece(f, &mut c)?;
                self.index.bounds.insert(k.clone());
                c.piece = Some(k);
                // Continue from the cut, not the last object: a key added
                // before the cut belongs to the piece just written's page.
                c.last = None;
                c.buf = page_head();
                c.objects = false;
                f.cur = Some(c);
                continue;
            }
            if !done {
                f.cur = Some(c);
                return Ok(false);
            }
            if !c.objects && c.piece.is_some() && c.piece == c.first {
                // Empty: drop the page, and its range joins the page
                // before. Nothing is lost: the range is empty now, so
                // every change marked on it is reflected, and later ones
                // mark the page before.
                let b = c.first.clone().expect("not the first page");
                self.index.bounds.remove(&b);
                self.index.dirty.remove(&b);
            } else {
                self.write_piece(f, &mut c)?;
            }
            if spent >= budget {
                return Ok(f.todo.is_empty());
            }
        }
    }

    /// Writes the piece `c` holds as a page.
    fn write_piece(&mut self, f: &mut Fuzzy, c: &mut Cur) -> Result<(), EngineError> {
        let mut buf = std::mem::replace(&mut c.buf, Enc::new());
        buf.u8(0);
        let bytes = buf.into_vec();
        let crc = crc32c(&bytes);
        let nblocks = bytes.len().div_ceil(BLOCK) as u64;
        let runs = self.alloc.alloc(nblocks).ok_or(EngineError::NoSpace)?;
        let mut at = 0usize;
        for &(s, n) in &runs {
            let end = ((at + n as usize) * BLOCK).min(bytes.len());
            self.staged_ckpt.push((
                s * BLOCK as u64,
                AlignedBuf::from_slice(&bytes[at * BLOCK..end]),
            ));
            at += n as usize;
        }
        self.ckpt_written += nblocks * BLOCK as u64;
        self.ckpt_pages_written += 1;
        f.written.insert(
            c.piece.clone(),
            PageLoc {
                runs,
                len: bytes.len() as u64,
                crc,
            },
        );
        Ok(())
    }

    /// Stages the directory and readies the superblock that points at the
    /// new checkpoint with the log's head at its start ([`Seal`]); once
    /// it is written, [`Shard::seal_done`] frees the pages it replaced.
    fn checkpoint_finish(&mut self, f: Fuzzy) -> Result<(), EngineError> {
        assert!(self.sealing.is_none(), "a checkpoint is already sealing");
        let mut pages = self.pages.clone();
        let mut free = Vec::new();
        for p in &f.replaced {
            if let Some(old) = pages.remove(p) {
                free.extend(old.runs);
            }
        }
        pages.extend(f.written.clone());
        debug_assert!(
            self.meta.is_some() && pages.is_empty()
                || pages
                    .keys()
                    .cloned()
                    .eq(std::iter::once(None).chain(self.index.bounds.iter().cloned().map(Some))),
            "checkpoint pages and index bounds differ"
        );
        let mut e = Enc::new();
        e.u64(DIR2_MAGIC)
            .u64(f.next_revision)
            .u64(f.next_group)
            .u64(f.start_lsn)
            .u64(pages.len() as u64);
        for (bound, p) in &pages {
            match bound {
                None => {
                    e.bool(false);
                }
                Some(k) => {
                    e.bool(true);
                    k.encode(&mut e);
                }
            }
            e.u64(p.len).u32(p.crc).seq(&p.runs, |e, (s, n)| {
                e.u64(*s).u64(*n);
            });
        }
        let dir = e.into_vec();
        let dir_crc = crc32c(&dir);
        let nblocks = dir.len().div_ceil(BLOCK) as u64;
        let dir_runs = match self.alloc.alloc(nblocks) {
            Some(r) if r.len() <= MAX_CKPT_RUNS => r,
            Some(r) => {
                for (s, n) in r {
                    self.alloc.free(s, n);
                }
                self.fuzzy = Some(f);
                return Err(EngineError::NoSpace);
            }
            None => {
                self.fuzzy = Some(f);
                return Err(EngineError::NoSpace);
            }
        };
        // The directory's copy (D269), in blocks of its own; without room
        // for it, or past the runs a superblock holds, the checkpoint goes
        // on without one rather than stall.
        let copy_runs = match self.alloc.alloc(nblocks) {
            Some(r) if dir_runs.len() + r.len() <= MAX_CKPT_RUNS => r,
            Some(r) => {
                for (s, n) in r {
                    self.alloc.free(s, n);
                }
                Vec::new()
            }
            None => Vec::new(),
        };
        for runs in [&dir_runs, &copy_runs] {
            let mut done = 0usize;
            for &(s, n) in runs {
                let end = ((done + n as usize) * BLOCK).min(dir.len());
                self.staged_ckpt.push((
                    s * BLOCK as u64,
                    AlignedBuf::from_slice(&dir[done * BLOCK..end]),
                ));
                done += n as usize;
            }
            if !runs.is_empty() {
                self.ckpt_written += nblocks * BLOCK as u64;
            }
        }
        // Pages, directory, and every deferred write applied since the
        // start become durable (the flush after the round's writes)
        // before the superblock refers to them.
        let ckpt = Ckpt {
            runs: dir_runs,
            len: dir.len() as u64,
            crc: dir_crc,
            copy: copy_runs,
        };
        let sup = Super {
            seq: self.super_seq + 1,
            device_id: self.device_id,
            shard: self.shard,
            salt: self.salt,
            head_lsn: f.start_lsn,
            ckpt: Some(ckpt.clone()),
            v2: self.v2,
            chain: f.start_chain,
            // The tree as of the start, written then; the pages it replaced
            // are freed once this superblock is durable. Numbers are given
            // out up to now, so replay's new objects take later ones.
            tree: f.tree_root.map(|root| TreeRec {
                root,
                next_number: self.index.next_number,
                meta: f.meta_root,
            }),
            clean: false,
        };
        let buf = sup.encode();
        self.sealing = Some(Seal {
            rec: sup.clone(),
            sup: super_slots(&self.region, self.v2, sup.seq)
                .into_iter()
                .map(|at| (at, AlignedBuf::from_slice(&buf)))
                .collect(),
            seq: sup.seq,
            head_lsn: f.start_lsn,
            ckpt,
            pages,
            free,
        });
        Ok(())
    }

    /// Ends a checkpoint whose superblock is durable: the log's head moves
    /// to its start, and the pages and directory it replaced are free.
    fn seal_done(&mut self, seal: Seal) {
        let Seal {
            seq,
            head_lsn,
            ckpt,
            pages,
            mut free,
            rec,
            ..
        } = seal;
        self.super_seq = seq;
        self.cur_super = Some(rec);
        self.head_lsn = head_lsn;
        if let Some(m) = &self.meta {
            m.get().durable();
        }
        if let Some(t) = &self.tree {
            t.get().durable();
            let mut r = self.tree_pages.borrow_mut();
            let keep = 4 * TREE_RESERVE.min(self.region.data_blocks() / 16).max(16);
            while r.len() as u64 > keep {
                let p = r.pop().expect("over the limit");
                self.alloc.free(p, 1);
                // Never named by a superblock: discarded at once.
                if let Some(d) = self.discards.as_mut() {
                    add_run(&mut d.ready, p, 1);
                }
            }
        }
        if let Some(old) = self.ckpt.replace(ckpt) {
            free.extend(old.runs);
            free.extend(old.copy);
        }
        free.append(&mut self.legacy_blob);
        // Blocks freed before this checkpoint began are discarded now,
        // and what the one before it freed; what it frees waits for the
        // next superblock (D545), so the older slot never names a
        // checkpoint whose pages are gone.
        if let Some(d) = self.discards.as_mut() {
            let sealing = std::mem::take(&mut d.sealing);
            merge_runs(&mut d.ready, sealing);
            let before = std::mem::take(&mut d.after_seal);
            merge_runs(&mut d.ready, before);
            let window = std::mem::take(&mut d.next);
            merge_runs(&mut d.window, window);
            for &(s, n) in &free {
                add_run(&mut d.after_seal, s, n);
            }
        }
        for (s, n) in free {
            self.alloc.free(s, n);
        }
        self.pages = pages;
        self.checkpoints += 1;
        self.ckpt_stalled = false;
    }

    /// Reads `[off, off + len)` of an object. Holes read as zeros; every
    /// mapped block's checksum is verified.
    /// The device reads hold the caller's thread, and end before anything
    /// else can change the shard.
    pub fn read(&self, key: &ObjKey, off: u64, len: u64) -> Result<AlignedBuf, EngineError> {
        let plan = self.plan_object(key, off, len, false)?;
        self.tree_error()?;
        self.read_through(plan)
    }

    /// [`Shard::read`], with the blocks in content objects (format 7)
    /// left zero in the data and named beside it, for a caller that reads
    /// them there.
    pub fn read_referenced(
        &self,
        key: &ObjKey,
        off: u64,
        len: u64,
    ) -> Result<(AlignedBuf, Vec<(u64, crate::Reference)>), EngineError> {
        let mut plan = self.plan_object(key, off, len, false)?;
        self.tree_error()?;
        let refs = plan.take_references();
        Ok((self.read_through(plan)?, refs))
    }

    /// Plans a read of `[off, off + len)` of an object, for a caller that
    /// makes the device reads itself (on a reactor's ring) and then calls
    /// [`Shard::read_end`] and [`ReadPlan::finish`].
    pub fn read_begin(
        &mut self,
        key: &ObjKey,
        off: u64,
        len: u64,
    ) -> Result<ReadPlan, EngineError> {
        let plan = self.plan_object(key, off, len, false)?;
        self.tree_error()?;
        self.track(plan)
    }

    /// [`Shard::read_begin`], for a read whose buffer goes to the wire
    /// as it is (a client's read): it is a payload buffer by name
    /// ([`AlignedBuf::payload`]), a piece of the payload region where
    /// the process has one.
    pub fn read_payload_begin(
        &mut self,
        key: &ObjKey,
        off: u64,
        len: u64,
    ) -> Result<ReadPlan, EngineError> {
        let plan = self.plan_object(key, off, len, true)?;
        self.tree_error()?;
        self.track(plan)
    }

    fn plan_object(
        &self,
        key: &ObjKey,
        off: u64,
        len: u64,
        payload: bool,
    ) -> Result<ReadPlan, EngineError> {
        self.check()?;
        if !off.is_multiple_of(BLOCK as u64) || !len.is_multiple_of(BLOCK as u64) {
            return Err(EngineError::Unaligned);
        }
        if len > MAX_READ {
            return Err(EngineError::TooLong(len));
        }
        let o = self.index.objects.get(key).ok_or(EngineError::NotFound)?;
        let lb0 = off / BLOCK as u64;
        let locs = o.lookup_range(lb0, len / BLOCK as u64);
        let mut plan = self.plan_read(off, len, payload, |lb| locs[(lb - lb0) as usize].clone());
        plan.pool = key.pool;
        Ok(plan)
    }

    /// A read planned by [`Shard::read_begin`] or
    /// [`Shard::read_layered_begin`] has ended, or was abandoned: what it
    /// read no longer matters, so extents freed since it began can be
    /// reused once older reads end too.
    pub fn read_end(&mut self, plan: &ReadPlan) {
        if plan.ios.is_empty() {
            return;
        }
        let Some(n) = self.reads.get_mut(&plan.generation) else {
            return;
        };
        *n -= 1;
        if *n == 0 {
            self.reads.remove(&plan.generation);
        }
        // Extents freed in generation g may be read by reads begun in g or
        // before.
        let oldest = self.reads.keys().next().copied().unwrap_or(u64::MAX);
        while self.held.front().is_some_and(|(g, _)| *g < oldest) {
            let (_, freed) = self.held.pop_front().expect("checked above");
            for (s, n) in freed {
                self.alloc.free(s, n);
            }
        }
    }

    /// Reads in flight on the device.
    pub fn reads_in_flight(&self) -> usize {
        self.reads.values().sum()
    }

    /// Blocks freed but held for reads in flight.
    pub fn held_blocks(&self) -> u64 {
        self.held
            .iter()
            .flat_map(|(_, f)| f.iter().map(|(_, n)| *n))
            .sum()
    }

    /// Frees extents now, or once the reads in flight that may use them
    /// end.
    fn free_after_reads(&mut self, freed: Vec<(u64, u64)>) {
        if let Some(d) = self.discards.as_mut() {
            for &(s, n) in &freed {
                add_run(&mut d.next, s, n);
            }
        }
        if self.reads.is_empty() {
            for (s, n) in freed {
                self.alloc.free(s, n);
            }
        } else if !freed.is_empty() {
            self.held.push_back((self.read_gen, freed));
            self.read_gen += 1;
        }
    }

    /// Tracks a planned read as in flight. A plan made without index reads
    /// (D462, #571 R3) that missed a page is wrong and is dropped by
    /// [`Shard::without_index_reads`], so it is never tracked: a dropped
    /// plan nobody ends would hold back freed extents for good.
    fn track(&mut self, mut plan: ReadPlan) -> Result<ReadPlan, EngineError> {
        if self.index_missed() {
            return Err(EngineError::IndexMiss);
        }
        plan.generation = self.read_gen;
        if !plan.ios.is_empty() {
            *self.reads.entry(self.read_gen).or_default() += 1;
        }
        Ok(plan)
    }

    /// Makes a planned read's device reads in this call, holding the
    /// caller's thread.
    fn read_through(&self, mut plan: ReadPlan) -> Result<AlignedBuf, EngineError> {
        let mut buf = plan.take_buf();
        let r = {
            let mut reads: Vec<(u64, &mut [u8])> = Vec::with_capacity(plan.ios.len());
            let mut rest: &mut [u8] = &mut buf;
            let mut at = 0;
            for &(dev_off, buf_off, len) in &plan.ios {
                let (_, tail) = rest.split_at_mut(buf_off - at);
                let (head, tail) = tail.split_at_mut(len);
                reads.push((dev_off, head));
                rest = tail;
                at = buf_off + len;
            }
            self.dev.read_batch(&mut reads)
        };
        r?;
        plan.finish(buf)
    }

    /// Plans reading `[off, off + len)` with `locate` saying where each
    /// logical block is (physical block and CRC; none: a hole). Blocks
    /// whose deferred write is still in memory are copied now. With
    /// `payload` the buffer is a payload buffer by name
    /// ([`AlignedBuf::payload`]).
    fn plan_read(
        &self,
        off: u64,
        len: u64,
        payload: bool,
        locate: impl Fn(u64) -> Loc,
    ) -> ReadPlan {
        let mut out = match payload {
            true => AlignedBuf::payload(len as usize),
            false => AlignedBuf::zeroed(len as usize),
        };
        let lb0 = off / BLOCK as u64;
        let n = len / BLOCK as u64;
        // (first logical block, first physical block, count) of each run
        // to read from the device.
        let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
        let mut crcs: Vec<(u64, u32)> = Vec::new();
        let mut refs: Vec<(u64, crate::Reference)> = Vec::new();
        for i in 0..n {
            let lb = lb0 + i;
            let (pblock, crc) = match locate(lb) {
                Loc::Hole => continue,
                Loc::Mapped { pblock, crc } => (pblock, crc),
                Loc::Ref(r) => {
                    match refs.last_mut() {
                        Some((l, last))
                            if *l + last.crcs.len() as u64 == lb
                                && last.domain == r.domain
                                && last.content == r.content
                                && last.offset as usize + last.crcs.len() == r.offset as usize =>
                        {
                            last.crcs.extend(&r.crcs)
                        }
                        _ => refs.push((lb, *r)),
                    }
                    continue;
                }
            };
            {
                if let Some(d) = self.pending.get(&pblock).or(self.applying.get(&pblock)) {
                    let at = (i as usize) * BLOCK;
                    out[at..at + BLOCK].copy_from_slice(d);
                    continue;
                }
                crcs.push((lb, crc));
                match ranges.last_mut() {
                    Some((l, p, c)) if *l + *c == lb && *p + *c == pblock => *c += 1,
                    _ => ranges.push((lb, pblock, 1)),
                }
            }
        }
        let ios = ranges
            .iter()
            .map(|&(l, p, c)| {
                (
                    p * BLOCK as u64,
                    ((l - lb0) as usize) * BLOCK,
                    c as usize * BLOCK,
                )
            })
            .collect();
        ReadPlan {
            generation: 0,
            out,
            lb0,
            ios,
            crcs,
            refs,
            pool: 0,
        }
    }

    pub fn stat(&self, key: &ObjKey) -> Option<ObjStat> {
        self.index.objects.get(key).map(|o| ObjStat {
            size: o.size,
            revision: o.revision,
            blocks: o.block_count(),
            kv_bytes: o.kv_bytes,
        })
    }

    /// A digest of an object's content, from the index alone (no data is
    /// read): its size in blocks, each mapped block's number and CRC, its
    /// attributes and its key–value table. Two copies with equal digests
    /// read the same, so delta recovery and scrub compare digests
    /// (09-replication.md §8.5). A block of zeros counts as a hole, since a
    /// hole reads as zeros; FNV-1a keeps the digest the same on every node
    /// and version.
    pub fn digest(&self, key: &ObjKey) -> Option<u64> {
        let o = self.index.objects.get(key)?;
        // Every list that leaves an object gives it a revision of its own,
        // so a large object's digest is kept until its revision changes.
        // Revision 0 (an object from before revisions) is never trusted.
        let cache = Self::digest_kept(o);
        if cache
            && let Some((rev, d)) = self.digests.borrow().get(key)
            && *rev == o.revision
        {
            return Some(*d);
        }
        let d = Self::digest_of(o);
        // A call that missed an index page (D462) saw part of the block
        // map: its digest is wrong, and the call is run again.
        if cache && !self.index_missed() {
            let mut c = self.digests.borrow_mut();
            if c.len() >= DIGEST_CACHE_MAX {
                c.clear();
            }
            c.insert(key.clone(), (o.revision, d));
        }
        Some(d)
    }

    /// Whether an object's digest is kept until its revision changes.
    /// Revision 0 (an object from before revisions) is never trusted.
    fn digest_kept(o: &Object) -> bool {
        o.revision != 0
            && (o.kv.len() + o.attrs.len() >= DIGEST_CACHE_MIN
                || matches!(o.blocks, crate::index::BlockMap::Tree(_)))
    }

    fn digest_of(o: &Object) -> u64 {
        let mut h = Self::digest_head(o);
        for table in [&o.attrs, &o.kv] {
            h.u64(table.len() as u64);
            for (k, v) in table {
                h.bytes(k).bytes(v);
            }
        }
        h.0
    }

    /// The digest of an object's size and blocks, which come first.
    fn digest_head(o: &Object) -> Fnv {
        let mut h = Fnv::new();
        h.u64(o.size.div_ceil(BLOCK as u64));
        // A block in a content object (format 7) counts as the block it
        // reads as: copies compare without reading content, and a copy
        // converted and one not yet agree.
        for (lb, crcs) in o.blocks.held_crcs() {
            for (i, c) in crcs.iter().enumerate() {
                if *c != zero_block_crc() {
                    h.u64(lb + i as u64).u64(u64::from(*c));
                }
            }
        }
        h
    }

    /// Begins [`Shard::digest`] of an object that may take a while: the
    /// same digest, a part at a time ([`Shard::digest_part`]), so that the
    /// caller can serve other requests in between (I188). A table of
    /// 200 MB takes the better part of a second to hash, longer than a
    /// peer waits for a ping. A cached digest, or one of an object with
    /// few entries, or of one from before revisions, is done at once.
    pub fn digest_begin(&self, key: &ObjKey) -> Option<DigestPart> {
        let o = self.index.objects.get(key)?;
        if o.revision == 0 || o.kv.len() + o.attrs.len() < DIGEST_CACHE_MIN {
            // Kept still, if its block map is in the tree.
            return self.digest(key).map(DigestPart::Done);
        }
        if let Some((rev, d)) = self.digests.borrow().get(key)
            && *rev == o.revision
        {
            return Some(DigestPart::Done(*d));
        }
        let mut h = Self::digest_head(o);
        h.u64(o.attrs.len() as u64);
        Some(DigestPart::More(Digesting {
            key: key.clone(),
            revision: o.revision,
            h,
            kv: false,
            after: None,
        }))
    }

    /// Hashes about `budget` more bytes of a digest begun with
    /// [`Shard::digest_begin`]; `None` if the object changed or went
    /// meanwhile (begin again). The finished digest is cached as
    /// [`Shard::digest`] caches it.
    pub fn digest_part(&self, mut d: Digesting, budget: usize) -> Option<DigestPart> {
        use std::ops::Bound;
        let o = self.index.objects.get(&d.key)?;
        if o.revision != d.revision {
            return None;
        }
        let mut spent = 0;
        loop {
            let table = if d.kv { &o.kv } else { &o.attrs };
            let from = match &d.after {
                Some(k) => Bound::Excluded(k.clone()),
                None => Bound::Unbounded,
            };
            for (k, v) in table.range((from, Bound::Unbounded)) {
                d.h.bytes(k).bytes(v);
                spent += k.len() + v.len() + 16;
                if spent >= budget {
                    d.after = Some(k.clone());
                    return Some(DigestPart::More(d));
                }
            }
            if d.kv {
                break;
            }
            d.kv = true;
            d.after = None;
            d.h.u64(o.kv.len() as u64);
        }
        if !self.index_missed() {
            let mut c = self.digests.borrow_mut();
            if c.len() >= DIGEST_CACHE_MAX {
                c.clear();
            }
            c.insert(d.key, (d.revision, d.h.0));
        }
        Some(DigestPart::Done(d.h.0))
    }

    pub fn attrs(&self, key: &ObjKey) -> Option<&BTreeMap<Vec<u8>, Vec<u8>>> {
        self.index.objects.get(key).map(|o| &o.attrs)
    }

    pub fn kv_get(&self, key: &ObjKey, k: &[u8]) -> Option<&[u8]> {
        self.index
            .objects
            .get(key)
            .and_then(|o| o.kv.get(k))
            .map(|v| v.as_slice())
    }

    /// Up to `limit` keys and values of an object's table in
    /// `[start, end)` (no end: to the last key), in order.
    pub fn kv_scan(
        &self,
        key: &ObjKey,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let Some(o) = self.index.objects.get(key) else {
            return Vec::new();
        };
        use std::ops::Bound;
        let hi = match end {
            Some(e) => Bound::Excluded(e.to_vec()),
            None => Bound::Unbounded,
        };
        o.kv.range((Bound::Included(start.to_vec()), hi))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Keys of the objects in `[from, to)`.
    pub fn list(&self, from: &ObjKey, to: &ObjKey) -> Vec<ObjKey> {
        self.index
            .objects
            .range(from.clone()..to.clone())
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// The PGs this shard holds objects of, in order: one step through
    /// the index per PG, as keys sort by pool and PG first (D177's
    /// sweep of copies no longer served).
    pub fn held_pgs(&self) -> Vec<(u32, u32)> {
        let mut out = Vec::new();
        let mut next = self.index.objects.keys().next().map(|k| (k.pool, k.pg));
        while let Some((pool, pg)) = next {
            out.push((pool, pg));
            let (pool, pg) = match pg.checked_add(1) {
                Some(pg) => (pool, pg),
                None => match pool.checked_add(1) {
                    Some(pool) => (pool, 0),
                    None => break,
                },
            };
            let from = ObjKey::new(pool, pg, crate::types::Namespace::Vol, Vec::new(), 0);
            next = self
                .index
                .objects
                .range(from..)
                .next()
                .map(|(k, _)| (k.pool, k.pg));
        }
        out
    }

    /// Every object key in one PG, in order: a range of the index, as keys
    /// sort by pool and PG first (`Vol` is the least namespace). A filter
    /// of every object was a tenth of a reactor answering digests on the
    /// pilot (I491).
    pub fn list_pg(&self, pool: u32, pg: u32) -> Vec<ObjKey> {
        let from = ObjKey::new(pool, pg, crate::types::Namespace::Vol, Vec::new(), 0);
        self.index
            .objects
            .range(from..)
            .map(|(k, _)| k)
            .take_while(|k| k.pool == pool && k.pg == pg)
            .cloned()
            .collect()
    }

    /// At most `max` keys in one PG, of namespace `ns` or of every one, in
    /// order, from just after `after` (from the first if `None`): a large
    /// PG listed a slice at a time, so a caller on a reactor can yield
    /// between slices (#770, D576). Fewer than `max` when the slice
    /// reached the end.
    pub fn list_pg_slice(
        &self,
        pool: u32,
        pg: u32,
        ns: Option<crate::types::Namespace>,
        after: Option<&ObjKey>,
        max: usize,
    ) -> Vec<ObjKey> {
        use std::ops::Bound;
        let first = ns.unwrap_or(crate::types::Namespace::Vol);
        let lo = match after {
            Some(k) => Bound::Excluded(k.clone()),
            None => Bound::Included(ObjKey::new(pool, pg, first, Vec::new(), 0)),
        };
        self.index
            .objects
            .range((lo, Bound::Unbounded))
            .map(|(k, _)| k)
            .take_while(|k| k.pool == pool && k.pg == pg && ns.is_none_or(|n| k.ns == n))
            .take(max)
            .cloned()
            .collect()
    }

    /// How many references were added or moved into PG `pool`.`pg`'s
    /// objects since the shard opened (D576): unchanged across a sliced
    /// scan, the scan saw every reference exactly once.
    pub fn ref_moves(&self, pool: u32, pg: u32) -> u64 {
        self.index.ref_moves.get(&(pool, pg)).copied().unwrap_or(0)
    }

    /// Blocks mapped by at most `max` objects of one PG, from just after
    /// `after` (from the PG's first if `None`), and the last key counted
    /// while the PG may hold more: a PG is summed a slice at a time (D155).
    pub fn pg_blocks(
        &self,
        pool: u32,
        pg: u32,
        after: Option<&ObjKey>,
        max: usize,
    ) -> (u64, Option<ObjKey>) {
        use std::ops::Bound;
        let lo = match after {
            Some(k) => Bound::Excluded(k.clone()),
            None => Bound::Included(ObjKey::new(
                pool,
                pg,
                crate::types::Namespace::Vol,
                Vec::new(),
                0,
            )),
        };
        let mut blocks = 0;
        let mut last: Option<&ObjKey> = None;
        for (n, (k, o)) in self.index.objects.range((lo, Bound::Unbounded)).enumerate() {
            if (k.pool, k.pg) != (pool, pg) {
                return (blocks, None);
            }
            if n == max {
                return (blocks, last.cloned());
            }
            blocks += o.block_count();
            last = Some(k);
        }
        (blocks, None)
    }

    /// Where the last open spent its time (M4).
    pub fn open_times(&self) -> OpenTimes {
        self.open_times
    }

    pub fn stats(&self) -> ShardStats {
        ShardStats {
            objects: self.index.objects.len() as u64,
            free_blocks: self.alloc.free_blocks(),
            data_blocks: self.region.data_blocks(),
            log_used_blocks: self.tail_lsn - self.head_lsn,
            log_blocks: self.ring,
            pending_blocks: self.pending.len() as u64,
            checkpoints: self.checkpoints,
            commits: self.commits,
            records: self.records,
            checkpoint_bytes: self.pages.values().map(|p| p.len).sum(),
            checkpoint_pages: self.pages.len() as u64,
            checkpoint_pages_written: self.ckpt_pages_written,
            checkpoint_directory_bytes: self.ckpt.as_ref().map_or(0, |c| c.len),
            checkpoint_slices: self.checkpoint_slices,
            checkpoint_forced: self.checkpoint_forced,
            log_blocks_written: self.tail_lsn - self.opened_lsn,
            checkpoint_bytes_written: self.ckpt_written,
            checkpoint_damage: self.checkpoint_damage,
            index_damage: self.index_damage,
            index_rewritten: self.index_rewritten,
            index_checkpointed: self.index_checkpointed,
            discard_queued_blocks: self.discards.as_ref().map_or(0, |d| {
                [&d.next, &d.window, &d.sealing, &d.ready, &d.after_seal]
                    .iter()
                    .flat_map(|m| m.values())
                    .sum()
            }),
            discarded_blocks: self.discarded,
        }
    }

    /// Totals over the whole index (walks every block map: not for the
    /// I/O path).
    pub fn index_stats(&self) -> IndexStats {
        let mut st = IndexStats::default();
        for o in self.index.objects.values() {
            st.runs += o.blocks.run_count();
            st.dense_objects += o.blocks.is_dense() as u64;
            st.map_bytes += o.blocks.mem_bytes();
        }
        st
    }

    /// Deferred writes not yet applied in place (cheap).
    pub fn pending_blocks(&self) -> u64 {
        self.pending.len() as u64
    }

    pub fn region(&self) -> Region {
        self.region
    }

    /// The index, for consistency checks in tests.
    pub fn index(&self) -> &Index {
        &self.index
    }
}

fn in_ranges(ranges: &BTreeMap<u64, u64>, x: u64) -> bool {
    ranges
        .range(..=x)
        .next_back()
        .is_some_and(|(&s, &n)| x < s + n)
}

/// An upper bound on a list's encoded size in a log record. A list whose
/// bound exceeds [`Shard::max_list_bytes`] is refused with
/// [`OpError::TooLarge`].
impl Shard {
    /// [`estimate`], with the source objects of `Absorb` as they are now.
    fn estimate(&self, list: &OpList) -> usize {
        let mut n = estimate(list);
        for op in &list.ops {
            if let Op::Absorb(src) = op
                && let Some(s) = self.index.objects.get(src)
            {
                // A Forget and a Map per run, a CRC per block; a record
                // per reference (format 7), whose CRCs block_count counts.
                n += 64
                    + src.name.len()
                    + s.blocks.run_count() as usize * 48
                    + 4 * s.block_count() as usize
                    + s.blocks.references().len() * 80;
            }
        }
        n
    }

    /// Whether object `key` holds logical block `lb` (a hole doesn't).
    pub fn holds(&self, key: &ObjKey, lb: u64) -> bool {
        self.index
            .objects
            .get(key)
            .is_some_and(|o| o.all_mapped(lb, 1))
    }

    /// The content objects object `key`'s references name (dedup, format
    /// 7), as (domain, content id), each once; none if it doesn't exist:
    /// what dedup's sweep marks (34-dedup.md §37.10.6).
    pub fn referenced(&self, key: &ObjKey) -> Option<Vec<(u64, [u8; 32])>> {
        let o = self.index.objects.get(key)?;
        let mut out: Vec<(u64, [u8; 32])> = o
            .blocks
            .references()
            .into_iter()
            .map(|(_, r)| (r.domain, r.content))
            .collect();
        out.sort_unstable();
        out.dedup();
        Some(out)
    }

    /// How many of object `key`'s blocks read from content objects
    /// (dedup, format 7); none if it doesn't exist: what dedup's
    /// accounting counts as referenced (34-dedup.md §37.10.5, D555).
    pub fn referenced_blocks(&self, key: &ObjKey) -> Option<u64> {
        let o = self.index.objects.get(key)?;
        Some(
            o.blocks
                .references()
                .iter()
                .map(|(_, r)| r.crcs.len() as u64)
                .sum(),
        )
    }

    /// The first block of object `key` that is a reference (34-dedup.md
    /// §37.10.7): where an undo's partial rewrite starts reading (D567).
    /// None if it has none, or doesn't exist.
    pub fn first_referenced_block(&self, key: &ObjKey) -> Option<u64> {
        let o = self.index.objects.get(key)?;
        o.blocks.references().first().map(|(lb, _)| *lb)
    }

    /// The blocks object `key` maps, as (first block, count) in order,
    /// contiguous ones merged; none if it doesn't exist. What is neither
    /// in them nor a reference to a content object
    /// ([`Self::first_referenced_block`]) is a hole, which a layered read
    /// passes through (issue #158).
    pub fn held_runs(&self, key: &ObjKey) -> Option<Vec<(u64, u64)>> {
        let o = self.index.objects.get(key)?;
        let mut out: Vec<(u64, u64)> = Vec::new();
        for (lb, _, crcs) in o.blocks.runs() {
            let n = crcs.len() as u64;
            match out.last_mut() {
                Some((l, c)) if *l + *c == lb => *c += n,
                _ => out.push((lb, n)),
            }
        }
        Some(out)
    }

    /// The blocks of `[lb, lb + n)` that an object other than `key` holds,
    /// among those of its pool, PG and namespace whose names start with
    /// `key.name[..prefix]`, as (first block, count) in order, merged: for
    /// a volume chunk's version, its chunk's other versions and branches,
    /// which a layered read may fall through to (08-engine.md §7.2, D357).
    /// A block held as a reference to a content object counts (dedup,
    /// format 7): it reads as its data too (#833).
    pub fn held_elsewhere(&self, key: &ObjKey, prefix: usize, lb: u64, n: u64) -> Vec<(u64, u64)> {
        let stem = &key.name[..prefix.min(key.name.len())];
        let lo = ObjKey {
            name: stem.to_vec(),
            version: 0,
            ..key.clone()
        };
        let end = lb.saturating_add(n);
        let mut held = vec![false; n as usize];
        for (k, o) in self.index.objects.range(lo..) {
            if k.pool != key.pool || k.pg != key.pg || k.ns != key.ns || !k.name.starts_with(stem) {
                break;
            }
            if k == key {
                continue;
            }
            for (first, crcs) in o.blocks.held_crcs() {
                let (a, b) = (first.max(lb), (first + crcs.len() as u64).min(end));
                for x in a..b.max(a) {
                    held[(x - lb) as usize] = true;
                }
            }
        }
        let mut out: Vec<(u64, u64)> = Vec::new();
        for (i, h) in held.into_iter().enumerate() {
            if !h {
                continue;
            }
            let x = lb + i as u64;
            match out.last_mut() {
                Some((f, c)) if *f + *c == x => *c += 1,
                _ => out.push((x, 1)),
            }
        }
        out
    }

    /// A digest of which blocks object `key` holds, and how many (D223):
    /// copies with equal [`Shard::digest`]s that differ here differ only in
    /// blocks of zeros one holds where another has a hole. A block counts
    /// whether mapped or a reference (dedup), as in the digest, so a copy
    /// converted and one not yet agree. From the index.
    pub fn held(&self, key: &ObjKey) -> Option<(u64, u64)> {
        let o = self.index.objects.get(key)?;
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for (lb, crcs) in o.blocks.held_crcs() {
            let n = crcs.len() as u64;
            match runs.last_mut() {
                Some((l, c)) if *l + *c == lb => *c += n,
                _ => runs.push((lb, n)),
            }
        }
        let mut h = Fnv::new();
        let mut blocks = 0;
        for (lb, n) in runs {
            h.u64(lb).u64(n);
            blocks += n;
        }
        Some((h.0, blocks))
    }

    /// The versions of the object `key` names (every version of its pool,
    /// PG, namespace and name), oldest first.
    pub fn versions(&self, key: &ObjKey) -> Vec<u64> {
        let lo = ObjKey {
            version: 0,
            ..key.clone()
        };
        let hi = ObjKey {
            version: u64::MAX,
            ..key.clone()
        };
        self.index
            .objects
            .range(lo..=hi)
            .map(|(k, _)| k.version)
            .collect()
    }

    /// Reads `[off, off + len)` through `layers`, the first first: each
    /// block comes from the first object that holds it, and reads as zeros
    /// if none does (a volume chunk read at an epoch through its versions
    /// and its clone's parents, 08-engine.md §7.2). `NotFound` if no layer
    /// exists.
    pub fn read_layered(
        &self,
        layers: &[ObjKey],
        off: u64,
        len: u64,
    ) -> Result<AlignedBuf, EngineError> {
        let plan = self.plan_layered(layers, off, len, false)?;
        self.read_through(plan)
    }

    /// Plans [`Shard::read_layered`], as [`Shard::read_begin`] does.
    pub fn read_layered_begin(
        &mut self,
        layers: &[ObjKey],
        off: u64,
        len: u64,
    ) -> Result<ReadPlan, EngineError> {
        let plan = self.plan_layered(layers, off, len, false)?;
        self.track(plan)
    }

    /// [`Shard::read_layered_begin`], into a payload buffer by name, as
    /// [`Shard::read_payload_begin`].
    pub fn read_layered_payload_begin(
        &mut self,
        layers: &[ObjKey],
        off: u64,
        len: u64,
    ) -> Result<ReadPlan, EngineError> {
        let plan = self.plan_layered(layers, off, len, true)?;
        self.track(plan)
    }

    fn plan_layered(
        &self,
        layers: &[ObjKey],
        off: u64,
        len: u64,
        payload: bool,
    ) -> Result<ReadPlan, EngineError> {
        self.check()?;
        if !off.is_multiple_of(BLOCK as u64) || !len.is_multiple_of(BLOCK as u64) {
            return Err(EngineError::Unaligned);
        }
        if len > MAX_READ {
            return Err(EngineError::TooLong(len));
        }
        let objs: Vec<&Object> = layers
            .iter()
            .filter_map(|k| self.index.objects.get(k))
            .collect();
        if objs.is_empty() {
            return Err(EngineError::NotFound);
        }
        let mut plan = self.plan_read(off, len, payload, |lb| {
            objs.iter()
                .map(|o| o.lookup(lb))
                .find(|l| *l != Loc::Hole)
                .unwrap_or(Loc::Hole)
        });
        plan.pool = layers[0].pool;
        Ok(plan)
    }

    /// For each block of `[off, off + len)`, the index in `layers` of the
    /// object [`Self::read_layered`] reads it from; none for a hole. From
    /// the index alone.
    pub fn layer_sources(&self, layers: &[ObjKey], off: u64, len: u64) -> Vec<Option<usize>> {
        let objs: Vec<Option<&Object>> = layers.iter().map(|k| self.index.objects.get(k)).collect();
        let lb0 = off / BLOCK as u64;
        (lb0..lb0 + len / BLOCK as u64)
            .map(|lb| {
                objs.iter()
                    .position(|o| o.is_some_and(|o| o.all_mapped(lb, 1)))
            })
            .collect()
    }
}

pub fn estimate(list: &OpList) -> usize {
    let mut n = 64 + list.key.name.len();
    for op in &list.ops {
        n += 16
            + match op {
                Op::Write { data, .. } => {
                    let blocks = data.len() / BLOCK;
                    if data.len() < DEFER_MAX {
                        data.len() + 4 * blocks + 32
                    } else {
                        // Worst case: every block its own run.
                        blocks * (4 + 32)
                    }
                }
                Op::SetAttr(k, v) | Op::KvPut(k, v) | Op::KvDelRange(k, v) => k.len() + v.len(),
                Op::RmAttr(k) | Op::KvDel(k) => k.len(),
                // Its record: the content id, the checksums, a size.
                Op::Refer { reference, .. } => 80 + 4 * reference.crcs.len(),
                _ => 16,
            };
    }
    n
}

/// The CRC32C of a block of zeros, which [`Shard::digest`] counts as a hole.
fn zero_block_crc() -> u32 {
    static CRC: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *CRC.get_or_init(|| crc32c(&[0u8; BLOCK]))
}

/// FNV-1a, 64 bits: a fixed hash for [`Shard::digest`].
#[derive(Debug, Clone)]
struct Fnv(u64);

/// A digest under way ([`Shard::digest_begin`]).
#[derive(Debug, Clone)]
pub struct Digesting {
    key: ObjKey,
    /// The object's revision when it began: any change to the object
    /// gives it a new one.
    revision: u64,
    h: Fnv,
    /// Into the key–value table yet (else still in the attributes).
    kv: bool,
    /// The last key hashed in the current table.
    after: Option<Vec<u8>>,
}

/// A digest done, or a part of one done ([`Shard::digest_part`]).
#[derive(Debug, Clone)]
pub enum DigestPart {
    Done(u64),
    More(Digesting),
}

impl Fnv {
    fn new() -> Self {
        Fnv(0xcbf2_9ce4_8422_2325)
    }
    fn write(&mut self, b: &[u8]) -> &mut Self {
        for x in b {
            self.0 = (self.0 ^ u64::from(*x)).wrapping_mul(0x0000_0100_0000_01b3);
        }
        self
    }
    fn u64(&mut self, v: u64) -> &mut Self {
        self.write(&v.to_le_bytes())
    }
    /// Length-prefixed, so `("ab", "c")` and `("a", "bc")` differ.
    fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.u64(b.len() as u64).write(b)
    }
}

#[cfg(test)]
mod tests {

    fn tree_shard_with(objects: u64) -> (Arc<dyn BlockDev>, Vec<ObjKey>) {
        let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(100_000 * BLOCK as u64));
        crate::format(
            &d,
            &crate::DeviceConfig {
                device_id: 7,
                cluster_id: 9,
                shards: 1,
                log_blocks: None,
                features: crate::Features::with_tree(),
            },
        )
        .unwrap();
        let keys: Vec<ObjKey> = (0..objects)
            .map(|i| ObjKey::new(1, 3, Namespace::Vol, format!("o{i}").into_bytes(), 0))
            .collect();
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        for (i, k) in keys.iter().enumerate() {
            sh.commit(vec![OpList {
                key: k.clone(),
                ops: vec![
                    Op::Write {
                        off: (i as u64 % 7) * BLOCK as u64,
                        data: vec![i as u8; BLOCK * (1 + i % 3)].into(),
                        crcs: None,
                    },
                    Op::KvPut(b"k".to_vec(), vec![i as u8; 40]),
                ],
            }])
            .unwrap();
        }
        sh.checkpoint().unwrap();
        (d, keys)
    }

    /// Runs `f` without index reads until it needs none, reading what it
    /// missed in between, as the daemon will through its ring (D462).
    fn restarted<T>(sh: &mut Shard, f: impl Fn(&mut Shard) -> T) -> (T, usize) {
        let mut rounds = 0;
        loop {
            match sh.without_index_reads(&f) {
                Ok(v) => return (v, rounds),
                Err(misses) => {
                    rounds += 1;
                    assert!(rounds < 20, "a call that keeps missing: {misses:?}");
                    let bufs = sh.read_index_pages(&misses).unwrap();
                    let pages: Vec<(IndexMiss, &[u8])> = misses
                        .iter()
                        .copied()
                        .zip(bufs.iter().map(|b| &b[..]))
                        .collect();
                    sh.take_index_pages(&pages).unwrap();
                }
            }
        }
    }

    /// D462 (#571 R1): read-only calls run without index reads, restarted
    /// after the pages they missed are read elsewhere, answer as with
    /// reads in their own thread, and read nothing in it.
    #[test]
    fn calls_restarted_on_a_miss_answer_as_reads_would() {
        let (d, keys) = tree_shard_with(1500);
        let want: Vec<_> = {
            let sh = crate::open(&d).unwrap().1.pop().unwrap();
            keys.iter().map(|k| (sh.held(k), sh.digest(k))).collect()
        };
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        sh.set_index_cache(0);
        let before = sh.index_reads();
        let mut restarts = 0;
        for (k, w) in keys.iter().zip(&want) {
            let (got, r) = restarted(&mut sh, |s| (s.held(k), s.digest(k)));
            restarts += r;
            assert_eq!(&got, w, "{k:?}");
        }
        assert_eq!(
            sh.index_reads().0,
            before.0,
            "no index page read in the call's thread"
        );
        assert!(restarts > 0, "the cold cache missed");
        assert!(sh.failure_note().is_none());
        // Nothing was poisoned along the way: a commit still goes in.
        sh.commit(vec![OpList {
            key: keys[0].clone(),
            ops: vec![Op::KvPut(b"after".to_vec(), b"1".to_vec())],
        }])
        .unwrap();
    }

    /// #587: on a tree device with no free block and its page reserve
    /// below its low mark (growth refused there, I513), lists that only
    /// free space still go through, down to a floor kept for them; past
    /// the floor they are refused too, and the shard never fails.
    #[test]
    fn a_device_without_room_still_frees_space() {
        let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(16_384 * BLOCK as u64));
        crate::format(
            &d,
            &crate::DeviceConfig {
                device_id: 7,
                cluster_id: 9,
                shards: 1,
                log_blocks: None,
                features: crate::Features::with_tree(),
            },
        )
        .unwrap();
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        sh.set_full_ratio(0);
        let key = |i: u64| ObjKey::new(1, 3, Namespace::Vol, format!("f{i}").into_bytes(), 0);
        let one = |sh: &mut Shard, i: u64, ops: Vec<Op>| {
            sh.commit(vec![OpList { key: key(i), ops }])
                .unwrap()
                .pop()
                .unwrap()
        };
        let write = |sh: &mut Shard, i: u64| {
            one(
                sh,
                i,
                vec![
                    Op::Write {
                        off: 0,
                        data: vec![i as u8; 4 * BLOCK].into(),
                        crcs: None,
                    },
                    Op::KvPut(b"k".to_vec(), vec![1; 100]),
                ],
            )
        };
        for i in 0..400 {
            write(&mut sh, i).unwrap();
        }
        // No free block, and the reserve drawn below half its target.
        let stolen = sh.alloc.alloc(sh.alloc.free_blocks()).unwrap();
        let low = sh.tree_reserve() / 2;
        let taken: Vec<u64> = {
            let mut r = sh.tree_pages.borrow_mut();
            let keep = (low as usize - 1).min(r.len());
            let n = r.len() - keep;
            r.drain(..n).collect()
        };
        assert_eq!(
            write(&mut sh, 1000),
            Err(OpError::NoSpace),
            "growth refused"
        );
        let kv_put = one(&mut sh, 0, vec![Op::KvPut(b"k2".to_vec(), vec![1; 100])]);
        assert_eq!(kv_put, Err(OpError::NoSpace), "growth in the trees refused");
        // Freeing lists of each kind go through; their blocks go back to
        // the allocator, kept here so the reserve can't be topped up.
        let freeing = [
            vec![Op::Delete],
            vec![Op::Truncate(0)],
            vec![Op::Zero {
                off: 0,
                len: 4 * BLOCK as u64,
            }],
            vec![Op::KvDel(b"k".to_vec())],
            vec![Op::RmAttr(b"absent".to_vec()), Op::Delete],
        ];
        let mut more = Vec::new();
        let mut i = 0u64;
        while i < 400 {
            let r = one(&mut sh, i, freeing[i as usize % freeing.len()].clone());
            let free = sh.alloc.free_blocks();
            if free > 0 {
                more.extend(sh.alloc.alloc(free).unwrap());
            }
            match r {
                Ok(_) => {}
                Err(OpError::NoSpace) => {
                    assert!(
                        (sh.tree_pages.borrow().len() as u64) < FREEING_FLOOR + 16,
                        "refused only near the floor: {} left",
                        sh.tree_pages.borrow().len()
                    );
                    break;
                }
                Err(e) => panic!("list {i}: {e:?}"),
            }
            i += 1;
        }
        assert!(i >= 50, "only {i} freeing lists went through");
        assert!(
            !sh.poisoned && sh.failure_note().is_none(),
            "the shard never failed"
        );
        // Room again: growth goes through.
        for (s, n) in stolen.into_iter().chain(more) {
            sh.alloc.free(s, n);
        }
        sh.tree_pages.borrow_mut().extend(taken);
        // A checkpoint stalled for want of room (as for any device) runs
        // again with the next rounds; then growth is let through.
        let mut rounds = 0;
        while sh.ckpt_stalled {
            one(&mut sh, 399, vec![Op::KvDel(b"absent".to_vec())]).unwrap();
            rounds += 1;
            assert!(rounds < 10_000, "no checkpoint completed");
        }
        write(&mut sh, 2000).expect("room again");
    }

    /// #571 R3: a client read planned without index reads, restarted on a
    /// miss, plans as with reads, and a plan dropped after a miss is never
    /// left in flight.
    #[test]
    fn reads_planned_on_a_miss_restart_and_leave_nothing_in_flight() {
        let (d, keys) = tree_shard_with(1500);
        let layers = |i: usize| [keys[i].clone(), keys[(i + 500) % keys.len()].clone()];
        let want: Vec<_> = {
            let sh = crate::open(&d).unwrap().1.pop().unwrap();
            (0..keys.len())
                .map(|i| {
                    if i % 2 == 0 {
                        sh.read(&keys[i], 0, 8 * BLOCK as u64)
                    } else {
                        sh.read_layered(&layers(i), 0, 8 * BLOCK as u64)
                    }
                    .unwrap()
                    .to_vec()
                })
                .collect()
        };
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        sh.set_index_cache(0);
        let before = sh.index_reads();
        let mut restarts = 0;
        for (i, (k, w)) in keys.iter().zip(&want).enumerate() {
            let (plan, r) = if i % 2 == 0 {
                restarted(&mut sh, |s| s.read_begin(k, 0, 8 * BLOCK as u64))
            } else {
                let l = layers(i);
                restarted(&mut sh, |s| s.read_layered_begin(&l, 0, 8 * BLOCK as u64))
            };
            restarts += r;
            let plan = plan.unwrap();
            assert!(sh.reads_in_flight() <= 1, "{k:?}: a dropped plan in flight");
            sh.read_end(&plan);
            let got = sh.read_through(plan).unwrap();
            assert_eq!(&got[..], &w[..], "{k:?}");
            assert_eq!(sh.reads_in_flight(), 0, "{k:?}");
        }
        assert_eq!(
            sh.index_reads().0,
            before.0,
            "no index page read in the call's thread"
        );
        assert!(restarts > 0, "the cold cache missed");
    }

    /// A page read elsewhere is checked as a read in the call would be: a
    /// damaged page, or one not sealed as its parent records, is refused.
    #[test]
    fn pages_read_elsewhere_are_checked() {
        let (d, keys) = tree_shard_with(300);
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        sh.set_index_cache(0);
        let misses = sh.without_index_reads(|s| s.held(&keys[150])).unwrap_err();
        let bufs = sh.read_index_pages(&misses).unwrap();
        let mut bad = bufs[0].to_vec();
        bad[100] ^= 0xff;
        assert!(
            sh.take_index_pages(&[(misses[0], &bad[..])]).is_err(),
            "damaged"
        );
        if misses[0].want.is_some() {
            let wrong = IndexMiss {
                want: misses[0].want.map(|w| w ^ 1),
                ..misses[0]
            };
            assert!(
                sh.take_index_pages(&[(wrong, &bufs[0][..])]).is_err(),
                "not the page its parent names"
            );
        }
        assert_eq!(
            sh.take_index_pages(&[(misses[0], &bufs[0][..])]).unwrap(),
            1
        );
    }

    /// Only calls that change nothing run without index reads.
    #[test]
    #[should_panic(expected = "without_index_reads")]
    fn a_commit_without_index_reads_is_refused() {
        let (d, keys) = tree_shard_with(10);
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        let _ = sh.without_index_reads(|s| {
            s.commit(vec![OpList {
                key: keys[0].clone(),
                ops: vec![Op::Touch],
            }])
        });
    }

    /// The index pages a shard reads in its caller's thread are counted,
    /// with their time (#571's counters, R0): none while the cache holds
    /// them, some once it doesn't.
    #[test]
    fn index_reads_are_counted_with_their_time() {
        let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(100_000 * BLOCK as u64));
        crate::format(
            &d,
            &crate::DeviceConfig {
                device_id: 7,
                cluster_id: 9,
                shards: 1,
                log_blocks: None,
                features: crate::Features::with_tree(),
            },
        )
        .unwrap();
        let key = |i: u32| ObjKey::new(1, 3, Namespace::Vol, format!("o{i}").into_bytes(), 0);
        {
            let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
            for i in 0..2000 {
                sh.commit(vec![OpList {
                    key: key(i),
                    ops: vec![Op::Write {
                        off: 0,
                        data: vec![1; BLOCK].into(),
                        crcs: None,
                    }],
                }])
                .unwrap();
            }
            sh.checkpoint().unwrap();
            let before = sh.index_reads();
            for i in 0..2000 {
                sh.held(&key(i)).unwrap();
            }
            assert_eq!(sh.index_reads().0, before.0, "all cached");
        }
        // Opened again with the smallest cache: the walk reads pages.
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        sh.set_index_cache(0);
        let before = sh.index_reads();
        for i in 0..2000 {
            sh.held(&key(i)).unwrap();
        }
        let after = sh.index_reads();
        assert!(after.0 > before.0, "{before:?} -> {after:?}");
        assert!(
            after.1 > before.1,
            "their time is counted: {before:?} -> {after:?}"
        );
    }

    /// Deep scrub's map of what names each index page is kept current by
    /// each checkpoint's changes (I536): it equals a walk of the trees
    /// after random writes, deletes and key-value changes, and scrub's
    /// steps between checkpoints never walk the trees again.
    #[test]
    fn scrubs_map_of_index_links_follows_checkpoints() {
        for child_crcs in [true, false] {
            let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(60_000 * BLOCK as u64));
            let mut features = crate::Features::with_tree();
            if !child_crcs {
                features.incompat &= !crate::device::INCOMPAT_CHILD_CRCS;
            }
            crate::format(
                &d,
                &crate::DeviceConfig {
                    device_id: 7,
                    cluster_id: 9,
                    shards: 1,
                    log_blocks: None,
                    features,
                },
            )
            .unwrap();
            let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
            let key = |i: u64| ObjKey::new(1, 3, Namespace::Vol, format!("o{i}").into_bytes(), 0);
            let mut x = 7u64;
            let mut rnd = |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % n
            };
            for i in 0..600 {
                sh.commit(vec![OpList {
                    key: key(i),
                    ops: vec![Op::Write {
                        off: rnd(64) * BLOCK as u64,
                        data: vec![1; BLOCK].into(),
                        crcs: None,
                    }],
                }])
                .unwrap();
            }
            sh.checkpoint().unwrap();
            let listed = sh.index_scrub_start().unwrap();
            assert_eq!(sh.index_links_built, 1);
            let mut step = 0;
            for round in 0..30 {
                for _ in 0..40 {
                    let o = rnd(800);
                    let ops = match rnd(4) {
                        0 => vec![Op::Delete],
                        1 => vec![Op::KvPut(
                            format!("k{}", rnd(50)).into_bytes(),
                            vec![2; if rnd(3) == 0 { 9000 } else { 300 }],
                        )],
                        _ => vec![Op::Write {
                            off: rnd(64) * BLOCK as u64,
                            data: vec![3; BLOCK * (1 + rnd(8) as usize)].into(),
                            crcs: None,
                        }],
                    };
                    let _ = sh.commit(vec![OpList { key: key(o), ops }]).unwrap();
                }
                sh.checkpoint().unwrap();
                assert_eq!(sh.index_now.0, sh.link_gen, "round {round}: still current");
                let walked: HashMap<u64, (Option<u32>, bool)> = sh.current_links().unwrap();
                assert_eq!(
                    sh.index_now.1, walked,
                    "round {round}, child checksums {child_crcs}: kept as a walk finds it"
                );
                for _ in 0..10 {
                    if step < listed {
                        sh.scrub_index_page(step).unwrap();
                        step += 1;
                    }
                }
            }
            assert_eq!(
                sh.index_links_built, 1,
                "scrub never walked the trees again"
            );
        }
    }

    /// A round records each list it plans and the trees' pages it drew,
    /// for the line a device logs if the pages run out (I529).
    #[test]
    fn a_round_records_its_draws_on_the_trees_pages() {
        let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(100_000 * BLOCK as u64));
        crate::format(
            &d,
            &crate::DeviceConfig {
                device_id: 7,
                cluster_id: 9,
                shards: 1,
                log_blocks: None,
                features: crate::Features::with_tree(),
            },
        )
        .unwrap();
        let mut sh = crate::open(&d).unwrap().1.pop().unwrap();
        let k = ObjKey::new(1, 3, Namespace::Vol, b"o".to_vec(), 0);
        sh.commit(vec![OpList {
            key: k,
            ops: vec![
                Op::Write {
                    off: 0,
                    data: vec![1; 2 * BLOCK].into(),
                    crcs: None,
                },
                Op::KvPut(b"a".to_vec(), b"bc".to_vec()),
            ],
        }])
        .unwrap();
        let note = sh.round_note_text();
        // The estimate: the entry's 3 bytes, with its 30 of prefix, kind,
        // slot and lengths in the metadata tree (I608), and 16 for the
        // two blocks' checksums.
        assert!(
            note.contains("list [kvput x1 3 B, write x1 8192 B, est 49 B]: reserve "),
            "{note}"
        );
        let (_, at_start, after) = sh.round_note.lists[0];
        assert!(after <= at_start, "a list only draws pages: {note}");
        assert!(sh.failure_note().is_none());
    }
    use super::*;
    use crate::dev::MemDev;
    use crate::types::Namespace;

    /// D454: a cache sized from the data in use, a 512th of it in whole
    /// MiB, never below the 256 MiB default nor above the cap; a cap below
    /// the default leaves the default.
    #[test]
    fn the_index_cache_is_sized_from_the_data() {
        const MIB: u64 = 1 << 20;
        const GIB: u64 = 1 << 30;
        assert_eq!(index_cache_for(0, 8 * GIB), INDEX_CACHE);
        assert_eq!(index_cache_for(100 * GIB, 8 * GIB), INDEX_CACHE);
        // The pilot's converted device: ~460 GiB in use, a ~460 MB index.
        assert_eq!(index_cache_for(460 * GIB, 8 * GIB), 920 * MIB);
        assert_eq!(index_cache_for(460 * GIB + 512, 8 * GIB), 921 * MIB);
        assert_eq!(index_cache_for(16 * 1024 * GIB, 8 * GIB), 8 * GIB);
        assert_eq!(index_cache_for(460 * GIB, 128 * MIB), INDEX_CACHE);
    }

    fn key(i: u64) -> ObjKey {
        ObjKey::new(1, 1, Namespace::Vol, format!("o{i:03}").into_bytes(), 0)
    }

    /// D266: a record that passes its checksums but names another record
    /// before it (one from another history) refuses the shard, where the
    /// first format would replay it.
    #[test]
    fn a_record_that_doesnt_follow_the_one_before_refuses() {
        let mut sh = small_shard(512);
        let mut lsns = Vec::new();
        for i in 0..3 {
            lsns.push(sh.tail_lsn);
            put(&mut sh, &key(i), 0, vec![i as u8; BLOCK]);
        }
        let (dev, region, salt) = (sh.dev.clone(), sh.region, sh.salt);
        let at = sh.log_pos(lsns[1]);
        drop(sh);
        let mut blk = AlignedBuf::zeroed(BLOCK);
        dev.read(at, &mut blk).unwrap();
        let prev = u32::from_le_bytes(blk[36..40].try_into().unwrap());
        blk[36..40].copy_from_slice(&(prev ^ 1).to_le_bytes());
        let hcrc = crc32c_append(salt, &blk[..HEADER_LEN2 - 4]);
        blk[HEADER_LEN2 - 4..HEADER_LEN2].copy_from_slice(&hcrc.to_le_bytes());
        dev.write(at, &blk).unwrap();
        dev.flush().unwrap();
        match Shard::open(dev, region, 7, 0) {
            Err(EngineError::Corrupt(m)) => assert!(m.contains("doesn't follow"), "{m}"),
            Err(e) => panic!("{e}"),
            Ok(_) => panic!("opened"),
        }
    }

    /// D267: the salt a record header was written under is found from its
    /// checksum alone.
    #[test]
    fn a_checksum_seed_is_solved() {
        for (i, salt) in [0u32, 1, 0xdead_beef, u32::MAX].into_iter().enumerate() {
            let data: Vec<u8> = (0..36).map(|b| (b * 7 + i) as u8).collect();
            let crc = crc32c_append(salt, &data);
            assert_eq!(crc_seed(&data, crc), Some(salt));
        }
    }

    /// D155: a PG's blocks, summed a slice at a time, without its
    /// neighbours'.
    #[test]
    fn a_pg_is_summed_in_slices() {
        let region = Region {
            start: 0,
            blocks: 2048,
            log_blocks: 64,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(2048 * BLOCK as u64));
        Shard::format(dev.clone(), region, 7, 0).unwrap();
        let mut sh = Shard::open(dev, region, 7, 0).unwrap();
        let write = |sh: &mut Shard, pg: u32, i: u64, blocks: usize| {
            let key = ObjKey::new(1, pg, Namespace::Vol, format!("o{i}").into_bytes(), 0);
            sh.commit(vec![OpList {
                key,
                ops: vec![Op::Write {
                    off: 0,
                    data: vec![1; blocks * BLOCK].into(),
                    crcs: None,
                }],
            }])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        };
        for i in 0..5 {
            write(&mut sh, 2, i, i as usize + 1);
        }
        write(&mut sh, 1, 9, 7);
        write(&mut sh, 3, 9, 7);
        let sum = |max| {
            let (mut total, mut after, mut slices) = (0, None, 0);
            loop {
                let (b, next) = sh.pg_blocks(1, 2, after.as_ref(), max);
                total += b;
                slices += 1;
                match next {
                    Some(k) => after = Some(k),
                    None => return (total, slices),
                }
            }
        };
        assert_eq!(sum(100), (15, 1));
        assert_eq!(sum(2), (15, 3));
        assert_eq!(sh.pg_blocks(1, 4, None, 2), (0, None));
    }

    /// D357: the blocks a chunk's other versions and branches hold, and
    /// none of another chunk's, another PG's or the object's own.
    #[test]
    fn blocks_held_elsewhere_are_the_chunks_other_objects() {
        let mut sh = small_shard(512);
        let k = |pg: u32, name: &[u8], version: u64| {
            ObjKey::new(1, pg, Namespace::Vol, name.to_vec(), version)
        };
        let stem = b"chunk-a".to_vec();
        let branch = [stem.clone(), vec![0, 0, 0, 1]].concat();
        let head = k(1, &stem, 9);
        put(&mut sh, &head, 0, vec![1; 8 * BLOCK]);
        // An older version holds blocks 2 and 3, a branch block 6.
        put(
            &mut sh,
            &k(1, &stem, 4),
            2 * BLOCK as u64,
            vec![2; 2 * BLOCK],
        );
        put(&mut sh, &k(1, &branch, 4), 6 * BLOCK as u64, vec![3; BLOCK]);
        // Another chunk, and this chunk's name in another PG: not counted.
        put(&mut sh, &k(1, b"chunk-b", 4), 0, vec![4; 8 * BLOCK]);
        put(&mut sh, &k(2, &stem, 4), 0, vec![5; 8 * BLOCK]);
        assert_eq!(
            sh.held_elsewhere(&head, stem.len(), 0, 8),
            vec![(2, 2), (6, 1)]
        );
        assert_eq!(sh.held_elsewhere(&head, stem.len(), 3, 2), vec![(3, 1)]);
        assert_eq!(sh.held_elsewhere(&head, stem.len(), 7, 4), vec![]);
        // From the branch's side, the head and the older version count.
        assert_eq!(
            sh.held_elsewhere(&k(1, &branch, 4), stem.len(), 0, 8),
            vec![(0, 8)]
        );
    }

    /// D177: the PGs a shard holds, each once, across pools and
    /// namespaces, and none once its objects are deleted.
    #[test]
    fn held_pgs_are_listed_once_each() {
        let region = Region {
            start: 0,
            blocks: 2048,
            log_blocks: 64,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(2048 * BLOCK as u64));
        Shard::format(dev.clone(), region, 7, 0).unwrap();
        let mut sh = Shard::open(dev, region, 7, 0).unwrap();
        assert!(sh.held_pgs().is_empty());
        let keys = [
            ObjKey::new(0, 5, Namespace::Meta, b"h".to_vec(), 0),
            ObjKey::new(1, 2, Namespace::Vol, b"a".to_vec(), 0),
            ObjKey::new(1, 2, Namespace::Vol, b"b".to_vec(), 3),
            ObjKey::new(1, 2, Namespace::Kv, b"c".to_vec(), 0),
            ObjKey::new(1, u32::MAX, Namespace::Vol, b"d".to_vec(), 0),
            ObjKey::new(2, 0, Namespace::Vol, b"e".to_vec(), 0),
        ];
        let lists = keys
            .iter()
            .map(|k| OpList {
                key: k.clone(),
                ops: vec![Op::SetAttr(b"x".to_vec(), b"1".to_vec())],
            })
            .collect();
        assert!(sh.commit(lists).unwrap().iter().all(|r| r.is_ok()));
        assert_eq!(sh.held_pgs(), [(0, 5), (1, 2), (1, u32::MAX), (2, 0)]);
        assert_eq!(sh.list_pg(1, 2), keys[1..4]);
        assert_eq!(sh.list_pg(1, u32::MAX), keys[4..5]);
        assert_eq!(sh.list_pg(0, 5), keys[0..1]);
        assert!(sh.list_pg(1, 3).is_empty());
        // #770: a namespace of a PG a slice at a time, from after a key.
        assert_eq!(
            sh.list_pg_slice(1, 2, Some(Namespace::Vol), None, 1),
            keys[1..2]
        );
        assert_eq!(
            sh.list_pg_slice(1, 2, Some(Namespace::Vol), Some(&keys[1]), 5),
            keys[2..3]
        );
        assert!(
            sh.list_pg_slice(1, 2, Some(Namespace::Vol), Some(&keys[2]), 5)
                .is_empty()
        );
        assert_eq!(
            sh.list_pg_slice(1, 2, Some(Namespace::Kv), None, 5),
            keys[3..4]
        );
        assert_eq!(
            sh.list_pg_slice(1, u32::MAX, Some(Namespace::Vol), None, 5),
            keys[4..5]
        );
        // Every namespace, from after a key.
        assert_eq!(sh.list_pg_slice(1, 2, None, Some(&keys[1]), 5), keys[2..4]);
        let deletes = sh
            .list_pg(1, 2)
            .into_iter()
            .map(|key| OpList {
                key,
                ops: vec![Op::Delete],
            })
            .collect();
        sh.commit(deletes).unwrap();
        assert_eq!(sh.held_pgs(), [(0, 5), (1, u32::MAX), (2, 0)]);
    }

    /// A checkpoint with no room is abandoned, not fatal (implementation-
    /// notes.md I162): the shard refuses what takes space, still deletes,
    /// and checkpoints again once room is back; it reopens consistent.
    /// D27: past `full`, what would grow the used space is refused;
    /// overwrites of held blocks, deletes and discards go on.
    #[test]
    fn past_full_only_growth_is_refused() {
        let region = Region {
            start: 0,
            blocks: 2048,
            log_blocks: 64,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(2048 * BLOCK as u64));
        Shard::format(dev.clone(), region, 7, 0).unwrap();
        let mut sh = Shard::open(dev.clone(), region, 7, 0).unwrap();
        let write = |sh: &mut Shard, i: u64, off: u64, blocks: usize| {
            sh.commit(vec![OpList {
                key: key(i),
                ops: vec![Op::Write {
                    off: off * BLOCK as u64,
                    data: vec![i as u8; blocks * BLOCK].into(),
                    crcs: None,
                }],
            }])
            .unwrap()
            .pop()
            .unwrap()
        };
        // Fill to a little past a fifth, then hold the shard to a fifth.
        let total = sh.region.data_blocks();
        let mut i = 0;
        while sh.used_blocks() * 5 <= total {
            write(&mut sh, i, 0, 16).unwrap();
            i += 1;
        }
        sh.set_full_ratio(200);
        assert!(sh.past(200) && !sh.past(500));
        assert_eq!(
            write(&mut sh, 1000, 0, 1),
            Err(OpError::NoSpace),
            "a new object"
        );
        assert_eq!(
            write(&mut sh, 0, 16, 1),
            Err(OpError::NoSpace),
            "a block not held"
        );
        let kv = |sh: &mut Shard, i: u64| {
            sh.commit(vec![OpList {
                key: key(i),
                ops: vec![Op::KvPut(b"k".to_vec(), b"v".to_vec())],
            }])
            .unwrap()
            .pop()
            .unwrap()
            .map(|_| ())
        };
        assert_eq!(
            kv(&mut sh, 1001),
            Err(OpError::NoSpace),
            "a new object's key"
        );
        kv(&mut sh, 0).expect("a key of an object that exists");
        write(&mut sh, 0, 0, 16).expect("an overwrite of held blocks");
        write(&mut sh, 1, 4, 1).expect("an overwrite of one held block");
        let used = sh.used_blocks();
        sh.commit(vec![OpList {
            key: key(1),
            ops: vec![Op::Delete],
        }])
        .unwrap()
        .pop()
        .unwrap()
        .expect("a delete");
        assert!(sh.used_blocks() < used);
        // Below the limit again, growth goes through; lifted, too.
        while sh.past(200) {
            i -= 1;
            sh.commit(vec![OpList {
                key: key(i),
                ops: vec![Op::Delete],
            }])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        }
        write(&mut sh, 1000, 0, 1).expect("room again");
        sh.set_full_ratio(0);
        write(&mut sh, 1001, 0, 64).expect("no limit");
    }

    #[test]
    fn a_checkpoint_without_room_is_abandoned() {
        let region = Region {
            start: 0,
            blocks: 2048,
            log_blocks: 64,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(2048 * BLOCK as u64));
        Shard::format(dev.clone(), region, 7, 0).unwrap();
        let mut sh = Shard::open(dev.clone(), region, 7, 0).unwrap();
        sh.set_checkpoint_page(256);
        let put = |sh: &mut Shard, i: u64| {
            sh.commit(vec![OpList {
                key: key(i),
                ops: vec![Op::KvPut(b"k".to_vec(), vec![i as u8; 100])],
            }])
            .unwrap()
            .pop()
            .unwrap()
        };
        for i in 0..60 {
            put(&mut sh, i).unwrap();
        }
        sh.checkpoint().unwrap();
        let bounds = sh.index.bounds.clone();
        for i in 0..60 {
            put(&mut sh, i).unwrap();
        }
        // Every free block taken: the checkpoint the log asks for finds
        // none, and the commit that started it still goes through.
        let stolen = sh.alloc.alloc(sh.alloc.free_blocks()).unwrap();
        let mut i = 0u64;
        while !sh.ckpt_stalled {
            let r = sh
                .commit(vec![OpList {
                    key: key(i % 60),
                    ops: vec![Op::KvDel(b"absent".to_vec())],
                }])
                .expect("a checkpoint without room doesn't fail the commit");
            assert!(r[0].is_ok());
            i += 1;
            assert!(i < 10_000, "no checkpoint was started");
        }
        // And one asked for directly fails alone.
        assert!(matches!(sh.checkpoint(), Err(EngineError::NoSpace)));
        assert!(!sh.poisoned && sh.ckpt_stalled && sh.fuzzy.is_none());
        assert_eq!(sh.index.bounds, bounds, "no bound of the failed one stays");
        assert_eq!(put(&mut sh, 99), Err(OpError::NoSpace), "growth refused");
        let gone = sh
            .commit(vec![OpList {
                key: key(5),
                ops: vec![Op::Delete],
            }])
            .unwrap();
        assert!(gone[0].is_ok(), "deletes still go");
        for (s, n) in stolen {
            sh.alloc.free(s, n);
        }
        // Room again: the next rounds checkpoint, and growth is let through.
        for i in 0..200 {
            let _ = put(&mut sh, i % 50 + 100);
        }
        assert!(!sh.ckpt_stalled, "a checkpoint completed");
        put(&mut sh, 99).unwrap();
        let idx = sh.index.clone();
        drop(sh);
        let sh = Shard::open(dev, region, 7, 0).unwrap();
        assert_eq!(sh.index, idx);
        assert!(!sh.index.objects.contains_key(&key(5)));
    }

    /// A device whose checkpoint is one blob (before D105) opens, and its
    /// first checkpoint replaces the blob with pages and frees it.
    #[test]
    fn a_checkpoint_from_before_pages_is_read_and_replaced() {
        // Only devices of the first format have them.
        let region = Region {
            start: 0,
            blocks: 4096,
            log_blocks: 256,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(4096 * BLOCK as u64));
        Shard::format_as(dev.clone(), region, 7, 0, false).unwrap();
        let mut sh = Shard::open_as(dev.clone(), region, 7, 0, false).unwrap();
        sh.set_checkpoint_page(512);
        for i in 0..40 {
            sh.commit(vec![OpList {
                key: key(i),
                ops: vec![
                    Op::Write {
                        off: 0,
                        data: vec![i as u8; BLOCK].into(),
                        crcs: None,
                    },
                    Op::KvPut(b"k".to_vec(), vec![i as u8; 64]),
                ],
            }])
            .unwrap();
        }
        sh.checkpoint().unwrap();
        let idx = sh.index.clone();
        // The same state as the old format: one blob and its directory.
        let mut e = Enc::new();
        e.u64(CKPT_MAGIC)
            .u64(sh.next_revision)
            .u64(sh.next_group)
            .u64(sh.head_lsn);
        for (k, o) in &sh.index.objects {
            e.u8(1);
            crate::index::encode_object(k, o, &mut e);
        }
        e.u8(0);
        let blob = e.into_vec();
        let runs = sh.alloc.alloc(blob.len().div_ceil(BLOCK) as u64).unwrap();
        assert_eq!(runs.len(), 1);
        dev.write(runs[0].0 * BLOCK as u64, &AlignedBuf::from_slice(&blob))
            .unwrap();
        let mut e = Enc::new();
        e.u64(DIR_MAGIC)
            .u64(blob.len() as u64)
            .u32(crc32c(&blob))
            .seq(&runs, |e, (s, n)| {
                e.u64(*s).u64(*n);
            });
        let dir = e.into_vec();
        let dir_runs = sh.alloc.alloc(1).unwrap();
        dev.write(dir_runs[0].0 * BLOCK as u64, &AlignedBuf::from_slice(&dir))
            .unwrap();
        let sup = Super {
            seq: sh.super_seq + 1,
            device_id: 7,
            shard: 0,
            salt: sh.salt,
            head_lsn: sh.head_lsn,
            ckpt: Some(Ckpt {
                runs: dir_runs,
                len: dir.len() as u64,
                crc: crc32c(&dir),
                copy: Vec::new(),
            }),
            v2: false,
            chain: 0,
            tree: None,
            clean: false,
        };
        dev.write((region.start + sup.seq % 2) * BLOCK as u64, &sup.encode())
            .unwrap();
        dev.flush().unwrap();
        drop(sh);
        let sh = Shard::open_as(dev.clone(), region, 7, 0, false).unwrap();
        assert_eq!(sh.index, idx, "the blob reads as it was written");
        assert!(sh.legacy_blob.is_empty(), "the blob is freed");
        assert!(sh.stats().checkpoint_pages >= 1);
        drop(sh);
        let sh = Shard::open_as(dev, region, 7, 0, false).unwrap();
        assert_eq!(sh.index, idx, "and the pages that replace it too");
        let used: u64 = sh.index.used_extents().map(|e| e.1).sum::<u64>()
            + sh.pages
                .values()
                .flat_map(|p| &p.runs)
                .map(|r| r.1)
                .sum::<u64>()
            + sh.ckpt
                .as_ref()
                .map_or(0, |c| c.runs.iter().chain(&c.copy).map(|r| r.1).sum());
        assert_eq!(
            sh.stats().free_blocks,
            region.data_blocks() - used,
            "no space is lost"
        );
        for i in 0..40 {
            let r = sh.read(&key(i), 0, BLOCK as u64).unwrap();
            assert!(r.iter().all(|b| *b == i as u8));
        }
    }

    fn small_shard(blocks: u64) -> Shard {
        let region = Region {
            start: 0,
            blocks,
            log_blocks: 64,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(blocks * BLOCK as u64));
        Shard::format(dev.clone(), region, 7, 0).unwrap();
        Shard::open(dev, region, 7, 0).unwrap()
    }

    /// The directory's copy follows the superblock's checksum (D269): up
    /// to it, the bytes are a superblock without one, which builds from
    /// before copies read; a damaged copy is read as none.
    #[test]
    fn a_superblock_names_its_directory_copy_after_its_checksum() {
        let mut sup = Super {
            seq: 5,
            device_id: 7,
            shard: 0,
            salt: 9,
            head_lsn: 40,
            ckpt: Some(Ckpt {
                runs: vec![(300, 1)],
                len: 120,
                crc: 77,
                copy: Vec::new(),
            }),
            v2: true,
            chain: 3,
            tree: None,
            clean: false,
        };
        let without = sup.encode();
        sup.ckpt.as_mut().unwrap().copy = vec![(310, 1)];
        let with = sup.encode();
        assert_eq!(Super::decode(&with), Some(sup.clone()));
        let end = without.iter().rposition(|&b| b != 0).unwrap() + 1;
        assert_eq!(with[..end], without[..end], "older builds read the same");
        let mut damaged = with.to_vec();
        damaged[end + 9] ^= 1;
        let read = Super::decode(&damaged).unwrap();
        assert!(read.ckpt.unwrap().copy.is_empty());
    }

    /// A copy whose blocks something else holds, as when a build from
    /// before copies wrote there, is dropped rather than refuse the shard.
    #[test]
    fn a_directory_copy_written_over_is_dropped() {
        let mut sh = small_shard(2048);
        for i in 0..8 {
            put(&mut sh, &key(i), 0, vec![i as u8; BLOCK]);
        }
        sh.checkpoint().unwrap();
        let (region, dev) = (sh.region, sh.dev.clone());
        // The superblock the checkpoint wrote, named again with the copy
        // moved onto an object's blocks.
        let mut buf = AlignedBuf::zeroed(BLOCK);
        let at = super_slots(&region, sh.v2, sh.super_seq)[0];
        dev.read(at, &mut buf).unwrap();
        let mut sup = Super::decode(&buf).unwrap();
        assert!(!sup.ckpt.as_ref().unwrap().copy.is_empty());
        sup.seq += 1;
        let taken = sh.index.used_extents().next().unwrap();
        sup.ckpt.as_mut().unwrap().copy = vec![taken];
        drop(sh);
        let buf = sup.encode();
        for at in super_slots(&region, sup.v2, sup.seq) {
            dev.write(at, &buf).unwrap();
        }
        dev.flush().unwrap();
        // It opens, and its fresh checkpoint's copy is elsewhere.
        let sh = Shard::open(dev, region, 7, 0).unwrap();
        let copy = sh.checkpoint_layout().directory_copy;
        assert!(!copy.is_empty() && !copy.contains(&taken));
        for i in 0..8 {
            let r = sh.read(&key(i), 0, BLOCK as u64).unwrap();
            assert!(r.iter().all(|b| *b == i as u8));
        }
    }

    /// Scrub gives a checkpoint from before copies one, and counts no
    /// damage for it; a damaged first copy is read past and rewritten.
    #[test]
    fn scrub_writes_a_missing_or_damaged_directory_again() {
        let mut sh = small_shard(2048);
        for i in 0..8 {
            put(&mut sh, &key(i), 0, vec![i as u8; BLOCK]);
        }
        sh.checkpoint().unwrap();
        // As a build from before copies left it.
        let copy = std::mem::take(&mut sh.ckpt.as_mut().unwrap().copy);
        for (s, n) in copy {
            sh.alloc.free(s, n);
        }
        let checkpoints = sh.stats().checkpoints;
        assert!(!sh.scrub_checkpoint_directory().unwrap());
        assert_eq!(sh.stats().checkpoints, checkpoints + 1);
        assert_eq!(sh.stats().checkpoint_damage, 0);
        let l = sh.checkpoint_layout();
        assert!(!l.directory_copy.is_empty());
        assert!(!sh.scrub_checkpoint_directory().unwrap(), "sound now");
        assert_eq!(sh.stats().checkpoints, checkpoints + 1, "and left alone");
        // The first copy damaged while the shard runs: scrub rewrites both.
        let (region, dev) = (sh.region, sh.dev.clone());
        let zero = AlignedBuf::zeroed(BLOCK);
        dev.write(l.directory[0].0 * BLOCK as u64, &zero).unwrap();
        assert!(sh.scrub_checkpoint_directory().unwrap());
        assert_eq!(sh.stats().checkpoint_damage, 1);
        assert_eq!(sh.stats().checkpoints, checkpoints + 2);
        // Damaged again, and the shard stops: it opens from the copy, and
        // its fresh checkpoint writes both again.
        let l = sh.checkpoint_layout();
        drop(sh);
        dev.write(l.directory[0].0 * BLOCK as u64, &zero).unwrap();
        let sh = Shard::open(dev.clone(), region, 7, 0).unwrap();
        assert!(sh.directory_copy_read());
        for i in 0..8 {
            let r = sh.read(&key(i), 0, BLOCK as u64).unwrap();
            assert!(r.iter().all(|b| *b == i as u8));
        }
        drop(sh);
        let sh = Shard::open(dev, region, 7, 0).unwrap();
        assert!(!sh.directory_copy_read(), "both copies are sound again");
    }

    #[test]
    fn freed_runs_merge() {
        let mut m = BTreeMap::new();
        add_run(&mut m, 10, 5);
        add_run(&mut m, 20, 5);
        add_run(&mut m, 15, 5);
        assert_eq!(m.into_iter().collect::<Vec<_>>(), vec![(10, 15)]);
        let mut m = BTreeMap::new();
        add_run(&mut m, 30, 2);
        add_run(&mut m, 10, 2);
        add_run(&mut m, 5, 40);
        add_run(&mut m, 50, 0);
        assert_eq!(m.into_iter().collect::<Vec<_>>(), vec![(5, 40)]);
    }

    /// Freed blocks are discarded only once a checkpoint that began after
    /// they were freed is named (D275), only where still free, and held
    /// out of the allocator while the discard runs.
    #[test]
    fn freed_blocks_are_discarded_after_the_next_checkpoint() {
        let mut sh = small_shard(2048);
        sh.set_discard(true);
        // Right after opening, the free space is queued once, and taken
        // an eighth of what is free at a time.
        let free = sh.stats().free_blocks;
        let first = sh.take_discards(u64::MAX);
        let n: u64 = first.iter().map(|r| r.1).sum();
        assert_eq!(n, free / 8);
        assert_eq!(sh.stats().free_blocks, free - n, "held while in flight");
        sh.discards_done(&first, true);
        assert_eq!(sh.stats().discarded_blocks, n);
        loop {
            let more = sh.take_discards(u64::MAX);
            if more.is_empty() {
                break;
            }
            sh.discards_done(&more, true);
        }
        assert_eq!(sh.stats().discard_queued_blocks, 0);
        put(&mut sh, &key(2), 0, vec![2; 4 * BLOCK]);
        let kept: Vec<(u64, u64)> = sh.index.used_extents().collect();
        put(&mut sh, &key(1), 0, vec![1; 64 * BLOCK]);
        let old: Vec<(u64, u64)> = sh
            .index
            .used_extents()
            .filter(|e| !kept.contains(e))
            .collect();
        // Deleted: its blocks are freed, but not ready.
        sh.commit(vec![OpList {
            key: key(1),
            ops: vec![Op::Delete],
        }])
        .unwrap();
        assert!(sh.take_discards(u64::MAX).is_empty());
        assert!(sh.stats().discard_queued_blocks >= 64);
        sh.checkpoint().unwrap();
        // Freed before the checkpoint began: ready now, unless reused.
        let mut ready = Vec::new();
        while let Some(more) = Some(sh.take_discards(u64::MAX)).filter(|r| !r.is_empty()) {
            ready.extend(more);
        }
        let ready_blocks: Vec<u64> = ready.iter().flat_map(|&(s, n)| s..s + n).collect();
        // In use: objects' blocks, and the checkpoint's own.
        let l = sh.checkpoint_layout();
        let live: Vec<u64> = sh
            .index
            .used_extents()
            .chain(l.directory.iter().copied())
            .chain(l.directory_copy.iter().copied())
            .chain(l.pages.iter().flatten().copied())
            .flat_map(|(s, n)| s..s + n)
            .collect();
        assert!(ready_blocks.iter().all(|b| !live.contains(b)), "never live");
        for (s, n) in old {
            for b in s..s + n {
                assert!(
                    ready_blocks.contains(&b) || live.contains(&b),
                    "block {b}: freed and free, so discarded"
                );
            }
        }
        assert!(!ready.is_empty());
        sh.discards_done(&ready, false);
        let r = sh.read(&key(2), 0, 4 * BLOCK as u64).unwrap();
        assert!(r.iter().all(|b| *b == 2));
    }

    /// Started with records in the log, only what is freed from then on
    /// is queued: free space may be freed by records not yet checkpointed.
    #[test]
    fn free_space_is_queued_only_right_after_opening() {
        let mut sh = small_shard(2048);
        put(&mut sh, &key(1), 0, vec![1; BLOCK]);
        sh.set_discard(true);
        assert_eq!(sh.stats().discard_queued_blocks, 0);
        sh.set_discard(false);
        assert!(sh.take_discards(u64::MAX).is_empty());
    }

    /// Discards are taken at most `max_blocks` at a time, and the rest
    /// stays queued.
    #[test]
    fn discards_are_taken_in_bounded_batches() {
        let mut sh = small_shard(2048);
        sh.set_discard(true);
        let first = sh.take_discards(100);
        assert_eq!(first.iter().map(|r| r.1).sum::<u64>(), 100);
        let rest = sh.take_discards(u64::MAX);
        assert!(!rest.is_empty());
        assert!(
            rest.iter()
                .all(|&(s, _)| first.iter().all(|&(f, n)| s >= f + n || s < f))
        );
        sh.discards_done(&first, true);
        sh.discards_done(&rest, true);
        while let Some(more) = Some(sh.take_discards(u64::MAX)).filter(|r| !r.is_empty()) {
            sh.discards_done(&more, true);
        }
        assert_eq!(sh.stats().discard_queued_blocks, 0);
    }

    /// Takes and does every discard ready.
    fn drain(sh: &mut Shard) {
        while let Some(more) = Some(sh.take_discards(u64::MAX)).filter(|r| !r.is_empty()) {
            sh.discards_done(&more, true);
        }
    }

    /// Drains discards and seals them until the superblock is clean.
    fn seal_clean(sh: &mut Shard) {
        for _ in 0..4 {
            drain(sh);
            if sh.seal_discards(true).unwrap() == DiscardSeal::Clean {
                return;
            }
        }
        panic!("the superblock never became clean");
    }

    /// The record after the checksum and the copy (D545): absent in a
    /// superblock from before, read past by builds from before, and a
    /// damaged one reads as not clean.
    #[test]
    fn a_superblock_says_whether_its_free_space_was_discarded() {
        for copy in [Vec::new(), vec![(310, 1)]] {
            let mut sup = Super {
                seq: 5,
                device_id: 7,
                shard: 0,
                salt: 9,
                head_lsn: 40,
                ckpt: Some(Ckpt {
                    runs: vec![(300, 1)],
                    len: 120,
                    crc: 77,
                    copy,
                }),
                v2: true,
                chain: 3,
                tree: None,
                clean: false,
            };
            let old = sup.encode();
            assert!(
                !Super::decode(&old).unwrap().clean,
                "from before: not clean"
            );
            sup.clean = true;
            let new = sup.encode();
            assert_eq!(Super::decode(&new), Some(sup.clone()));
            let end = old.iter().rposition(|&b| b != 0).unwrap() + 1;
            assert_eq!(new[..end], old[..end], "builds from before read the same");
            for i in 0..13 {
                let mut damaged = new.to_vec();
                damaged[end + i] ^= 1;
                let read = Super::decode(&damaged).unwrap();
                assert!(!read.clean, "a damaged record (byte {i}) isn't clean");
                assert_eq!(read.ckpt, sup.ckpt, "the rest reads as before");
            }
        }
    }

    /// A start after a clean superblock queues only what the log freed
    /// since (D545); after any other, every free block, as before.
    #[test]
    fn a_clean_restart_discards_only_what_the_log_freed() {
        let region = Region {
            start: 0,
            blocks: 2048,
            log_blocks: 64,
        };
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(2048 * BLOCK as u64));
        Shard::format(dev.clone(), region, 7, 0).unwrap();
        let mut sh = Shard::open(dev.clone(), region, 7, 0).unwrap();
        assert!(!sh.opened_clean());
        sh.set_discard(true);
        put(&mut sh, &key(2), 0, vec![2; 8 * BLOCK]);
        let kept: Vec<(u64, u64)> = sh.index.used_extents().collect();
        put(&mut sh, &key(1), 0, vec![1; 64 * BLOCK]);
        sh.checkpoint().unwrap();
        // Not while discards wait.
        assert_eq!(sh.seal_discards(true).unwrap(), DiscardSeal::NotNow);
        seal_clean(&mut sh);
        assert_eq!(sh.seal_discards(true).unwrap(), DiscardSeal::Clean, "stays");
        // Freed after the clean superblock's checkpoint: in the log only.
        let freed: Vec<u64> = sh
            .index
            .used_extents()
            .filter(|e| !kept.contains(e))
            .flat_map(|(s, n)| s..s + n)
            .collect();
        assert_eq!(freed.len(), 64);
        sh.commit(vec![OpList {
            key: key(1),
            ops: vec![Op::Delete],
        }])
        .unwrap();
        drop(sh);
        // A crash: the clean superblock is the newest.
        let mut sh = Shard::open(dev.clone(), region, 7, 0).unwrap();
        assert!(sh.opened_clean());
        sh.set_discard(true);
        let mut queued = Vec::new();
        while let Some(more) = Some(sh.take_discards(u64::MAX)).filter(|r| !r.is_empty()) {
            queued.extend(more.iter().flat_map(|&(s, n)| s..s + n));
            sh.discards_done(&more, true);
        }
        for b in &freed {
            assert!(queued.contains(b), "block {b}: freed by the log, queued");
        }
        let free = sh.stats().free_blocks;
        assert!(
            (queued.len() as u64) < free / 2,
            "{} of {free} free blocks queued: not the whole free space",
            queued.len()
        );
        // The open's checkpoint isn't clean: the next start queues all.
        drop(sh);
        let mut sh = Shard::open(dev, region, 7, 0).unwrap();
        assert!(!sh.opened_clean());
        sh.set_discard(true);
        let mut n = 0;
        while let Some(more) = Some(sh.take_discards(u64::MAX)).filter(|r| !r.is_empty()) {
            n += more.iter().map(|r| r.1).sum::<u64>();
            sh.discards_done(&more, true);
        }
        assert!(
            n >= sh.stats().free_blocks - 16,
            "{n}: the whole free space"
        );
    }

    fn put(sh: &mut Shard, k: &ObjKey, off: u64, data: Vec<u8>) {
        sh.commit(vec![OpList {
            key: k.clone(),
            ops: vec![Op::Write {
                off,
                data: data.into(),
                crcs: None,
            }],
        }])
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    }

    /// Makes a planned read's device reads now, as a ring would.
    fn complete(sh: &Shard, plan: &mut ReadPlan) -> AlignedBuf {
        let mut buf = plan.take_buf();
        for &(dev_off, at, len) in plan.ios() {
            sh.dev.read(dev_off, &mut buf[at..at + len]).unwrap();
        }
        buf
    }

    /// A block whose deferred write is still in memory, waiting or being
    /// written in place, has no device read to check: its CRC in a read's
    /// answer is computed from the bytes the read copied, and is the one
    /// the index holds for it, which a read finds once it is written.
    #[test]
    fn a_reads_crcs_cover_blocks_still_in_memory() {
        let mut sh = small_shard(512);
        sh.set_defer_max(DEFER_MAX);
        let a = key(1);
        let len = 6 * BLOCK as u64;
        // Blocks 0 to 3 and 5 are on the device; 4 is a hole.
        put(&mut sh, &a, 0, vec![1; 4 * BLOCK]);
        put(&mut sh, &a, 5 * BLOCK as u64, vec![5; BLOCK]);
        sh.apply_deferred().unwrap();
        // A small overwrite of block 1 is deferred: it waits in memory.
        put(&mut sh, &a, BLOCK as u64, vec![7; BLOCK]);
        assert_eq!(sh.pending_blocks(), 1);
        let mut want = vec![1u8; 4 * BLOCK];
        want[BLOCK..2 * BLOCK].fill(7);
        want.extend(vec![0u8; BLOCK]);
        want.extend(vec![5u8; BLOCK]);
        let stored = |sh: &Shard| -> Vec<u32> {
            let o = sh.index.objects.get(&a).unwrap();
            (0..6)
                .map(|lb| match o.lookup(lb) {
                    Loc::Mapped { crc, .. } => crc,
                    _ => crc32c(&[0u8; BLOCK]),
                })
                .collect()
        };
        let read = |sh: &mut Shard| {
            let mut plan = sh.read_begin(&a, 0, len).unwrap();
            let from_device: usize = plan.ios().iter().map(|io| io.2).sum();
            let buf = complete(sh, &mut plan);
            sh.read_end(&plan);
            let (got, crcs) = plan.finish_crcs(buf).unwrap();
            assert_eq!(got[..], want[..]);
            let computed: Vec<u32> = got.chunks(BLOCK).map(crc32c).collect();
            assert_eq!(crcs, computed);
            assert_eq!(crcs, stored(sh));
            from_device / BLOCK
        };
        // Waiting: block 1 comes from memory, four blocks from the device.
        assert_eq!(read(&mut sh), 4);
        // Being written in place: reads still find it in memory.
        sh.stage_deferred();
        assert_eq!(sh.pending_blocks(), 0);
        assert_eq!(sh.applying.len(), 1);
        assert_eq!(read(&mut sh), 4);
        // Written: it is read from the device and checked as the others.
        sh.write_staged().unwrap();
        assert!(sh.applying.is_empty());
        assert_eq!(read(&mut sh), 5);
    }

    /// A layered read's CRCs are those of its data too: each block's is
    /// the one its own layer stores for it, and a block no layer holds
    /// has that of zeros. A block that fails its layer's check fails the
    /// read.
    #[test]
    fn a_layered_reads_crcs_are_those_of_its_data() {
        let mut sh = small_shard(512);
        sh.set_defer_max(0);
        let (top, under) = (key(1), key(2));
        // The lower layer holds blocks 0 to 3; the upper one block 1 and
        // block 5; no layer holds block 4.
        put(&mut sh, &under, 0, vec![1; 4 * BLOCK]);
        put(&mut sh, &top, BLOCK as u64, vec![7; BLOCK]);
        put(&mut sh, &top, 5 * BLOCK as u64, vec![5; BLOCK]);
        let layers = [top.clone(), under.clone()];
        let mut want = vec![1u8; 4 * BLOCK];
        want[BLOCK..2 * BLOCK].fill(7);
        want.extend(vec![0u8; BLOCK]);
        want.extend(vec![5u8; BLOCK]);
        let mut plan = sh.read_layered_begin(&layers, 0, 6 * BLOCK as u64).unwrap();
        let buf = complete(&sh, &mut plan);
        sh.read_end(&plan);
        let (got, crcs) = plan.finish_crcs(buf).unwrap();
        assert_eq!(got[..], want[..]);
        let computed: Vec<u32> = got.chunks(BLOCK).map(crc32c).collect();
        assert_eq!(crcs, computed);

        // Block 1 is the upper layer's: damage to it is found by the
        // upper layer's CRC, though the lower layer holds a block there.
        let mut plan = sh.read_layered_begin(&layers, 0, 6 * BLOCK as u64).unwrap();
        let mut buf = complete(&sh, &mut plan);
        sh.read_end(&plan);
        buf[BLOCK + 9] ^= 1;
        assert!(matches!(
            plan.finish_crcs(buf),
            Err(EngineError::Checksum { lblock: 1 })
        ));
    }

    /// A read's CRCs are those its blocks were checked against, and a
    /// hole's computed: together, those of its data, block by block. A
    /// block that fails its check fails the read all the same.
    #[test]
    fn a_reads_crcs_are_those_of_its_data() {
        let mut sh = small_shard(512);
        sh.set_defer_max(0);
        let a = key(1);
        // Blocks 0, 1, 4 and 5 are written; 2 and 3 are a hole.
        let bytes = |m: usize| (0..2 * BLOCK).map(|i| (i % m) as u8).collect::<Vec<u8>>();
        put(&mut sh, &a, 0, bytes(251));
        put(&mut sh, &a, 4 * BLOCK as u64, bytes(241));
        let mut plan = sh.read_begin(&a, 0, 6 * BLOCK as u64).unwrap();
        let buf = complete(&sh, &mut plan);
        sh.read_end(&plan);
        let (got, crcs) = plan.finish_crcs(buf).unwrap();
        assert_eq!(got[..2 * BLOCK], bytes(251)[..]);
        assert!(got[2 * BLOCK..4 * BLOCK].iter().all(|b| *b == 0));
        assert_eq!(got[4 * BLOCK..], bytes(241)[..]);
        let computed: Vec<u32> = got.chunks(BLOCK).map(crc32c).collect();
        assert_eq!(crcs, computed);

        let mut plan = sh.read_begin(&a, 0, 6 * BLOCK as u64).unwrap();
        let mut buf = complete(&sh, &mut plan);
        sh.read_end(&plan);
        buf[5 * BLOCK + 7] ^= 1;
        assert!(matches!(
            plan.finish_crcs(buf),
            Err(EngineError::Checksum { lblock: 5 })
        ));
    }

    /// D190: an extent freed while a read that may use it is in flight
    /// isn't reused until the read ends, so the read gets what it planned.
    #[test]
    fn freed_extents_wait_for_reads_in_flight() {
        let mut sh = small_shard(512);
        sh.set_defer_max(0);
        let a = key(1);
        put(&mut sh, &a, 0, vec![1; 8 * BLOCK]);
        let mut plan = sh.read_begin(&a, 0, 8 * BLOCK as u64).unwrap();
        assert_eq!(sh.reads_in_flight(), 1);
        // Overwritten elsewhere: its old blocks are freed, and held.
        put(&mut sh, &a, 0, vec![2; 8 * BLOCK]);
        assert_eq!(sh.held_blocks(), 8);
        // Everything else free is taken and written over.
        let rest = sh.stats().free_blocks - 32;
        for i in 0..rest / 8 {
            put(&mut sh, &key(100 + i), 0, vec![3; 8 * BLOCK]);
        }
        let buf = complete(&sh, &mut plan);
        let before = sh.stats().free_blocks;
        sh.read_end(&plan);
        let got = plan.finish(buf).unwrap();
        assert!(got.iter().all(|b| *b == 1), "the read got what it planned");
        assert_eq!(sh.held_blocks(), 0);
        assert_eq!(sh.reads_in_flight(), 0);
        assert_eq!(
            sh.stats().free_blocks,
            before + 8,
            "the held blocks are free"
        );
        assert!(
            sh.read(&a, 0, BLOCK as u64)
                .unwrap()
                .iter()
                .all(|b| *b == 2)
        );
    }

    /// D190: a read ended out of order frees only what no older read may
    /// still use.
    #[test]
    fn held_extents_follow_the_oldest_read() {
        let mut sh = small_shard(512);
        sh.set_defer_max(0);
        let (a, b) = (key(1), key(2));
        put(&mut sh, &a, 0, vec![1; 4 * BLOCK]);
        put(&mut sh, &b, 0, vec![1; 4 * BLOCK]);
        let old = sh.read_begin(&a, 0, 4 * BLOCK as u64).unwrap();
        put(&mut sh, &a, 0, vec![2; 4 * BLOCK]);
        let new = sh.read_begin(&b, 0, 4 * BLOCK as u64).unwrap();
        put(&mut sh, &b, 0, vec![2; 4 * BLOCK]);
        assert_eq!(sh.held_blocks(), 8);
        sh.read_end(&new);
        assert_eq!(sh.held_blocks(), 8, "the older read may use both");
        sh.read_end(&old);
        assert_eq!(sh.held_blocks(), 0);
    }

    /// D190: a write isn't deferred onto blocks while a read is in flight:
    /// the read may have planned their old data from the device.
    #[test]
    fn nothing_is_deferred_under_a_read() {
        let mut sh = small_shard(512);
        sh.set_defer_max(DEFER_MAX);
        let a = key(1);
        put(&mut sh, &a, 0, vec![1; 4 * BLOCK]);
        let plan = sh.read_begin(&a, 0, 4 * BLOCK as u64).unwrap();
        put(&mut sh, &a, 0, vec![2; BLOCK]);
        assert_eq!(sh.pending_blocks(), 0, "redirected");
        sh.read_end(&plan);
        put(&mut sh, &a, BLOCK as u64, vec![3; BLOCK]);
        assert_eq!(sh.pending_blocks(), 1, "deferred again");
    }

    /// D190, against a model: reads begun at random, completed late and
    /// ended in any order while objects are overwritten, deleted and
    /// written, each get the content they began with; once all end, no
    /// space is lost.
    #[test]
    fn reads_in_flight_against_a_model() {
        use rand::rngs::SmallRng;
        use rand::{RngExt, SeedableRng};
        for seed in 0..20u64 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut sh = small_shard(1024);
            sh.set_defer_max(if seed % 2 == 0 { 0 } else { DEFER_MAX });
            let used = |sh: &Shard| {
                sh.ckpt.as_ref().map_or(0, |c| {
                    c.runs.iter().chain(&c.copy).map(|r| r.1).sum::<u64>()
                }) + sh
                    .pages
                    .values()
                    .flat_map(|p| &p.runs)
                    .map(|r| r.1)
                    .sum::<u64>()
            };
            let free0 = sh.stats().free_blocks + used(&sh);
            let mut model: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
            let mut reads: Vec<(ReadPlan, Vec<u8>)> = Vec::new();
            let mut fill = 0u8;
            for _ in 0..300 {
                let k = rng.random_range(0..6u64);
                match rng.random_range(0..10) {
                    0..=3 => {
                        fill = fill.wrapping_add(1);
                        let blocks = rng.random_range(1..=4usize);
                        let off = rng.random_range(0..4u64) * BLOCK as u64;
                        put(&mut sh, &key(k), off, vec![fill; blocks * BLOCK]);
                        let m = model.entry(k).or_default();
                        let end = off as usize + blocks * BLOCK;
                        if m.len() < end {
                            m.resize(end, 0);
                        }
                        m[off as usize..end].fill(fill);
                    }
                    4 => {
                        sh.commit(vec![OpList {
                            key: key(k),
                            ops: vec![Op::Delete],
                        }])
                        .unwrap();
                        model.remove(&k);
                    }
                    5..=7 => {
                        if let Some(m) = model.get(&k) {
                            let len = m.len().div_ceil(BLOCK) * BLOCK;
                            let plan = sh.read_begin(&key(k), 0, len as u64).unwrap();
                            let mut want = m.clone();
                            want.resize(len, 0);
                            reads.push((plan, want));
                        }
                    }
                    _ => {
                        if !reads.is_empty() {
                            let (mut plan, want) =
                                reads.swap_remove(rng.random_range(0..reads.len()));
                            let buf = complete(&sh, &mut plan);
                            sh.read_end(&plan);
                            assert_eq!(plan.finish(buf).unwrap()[..], want[..], "seed {seed}");
                        }
                    }
                }
            }
            for (mut plan, want) in reads.drain(..) {
                let buf = complete(&sh, &mut plan);
                sh.read_end(&plan);
                assert_eq!(plan.finish(buf).unwrap()[..], want[..], "seed {seed}");
            }
            assert_eq!(sh.held_blocks(), 0);
            for k in model.keys().copied().collect::<Vec<_>>() {
                sh.commit(vec![OpList {
                    key: key(k),
                    ops: vec![Op::Delete],
                }])
                .unwrap();
            }
            sh.checkpoint().unwrap();
            sh.apply_deferred().unwrap();
            assert_eq!(
                sh.stats().free_blocks + used(&sh),
                free0,
                "seed {seed}: no space lost"
            );
        }
    }
}
