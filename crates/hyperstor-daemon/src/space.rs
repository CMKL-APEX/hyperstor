//! The walk that counts a PG's bytes (D155) and, in the same pass, what
//! each branch of each lineage holds in it, head and snapshot-only blocks
//! apart (20-tenants.md §24.4, D335, D338): volumes' chunks, and files'
//! (29-hsfs.md §32.12, D556), whose heads read as zeros what their
//! fences' cuts hide of the versions kept for snapshots (D565).
//!
//! The walk runs on the reactor, a slice of about [`SLICE`] objects at a
//! time, as D155's did. A slice ends only between chunks: a chunk's
//! versions, of every branch, sort next to each other in the index
//! (lineage and chunk index first in the name), so each chunk is laid over
//! whole in one slice.

use hyperstor_engine::index::{Index, Object};
use hyperstor_engine::{Namespace, ObjKey};
use hyperstor_placement::FileChunk;
use hyperstor_proto::space::{
    BranchBlocks, CUTS_ATTR, Head, Heads, Hide, Overlay, Version, decode_cuts, hides, overlay,
};
use std::collections::HashMap;

/// Objects per slice, as D155's walk.
pub const SLICE: usize = 4096;

/// A PG's walk under way.
pub struct Walk {
    /// Every object's blocks, every namespace (D155's number).
    pub blocks: u64,
    branches: HashMap<(u128, u32), (u64, u64)>,
    versions: Vec<Version>,
    scratch: Overlay,
    out: HashMap<u32, (u64, u64)>,
    simple: Vec<Head>,
    hidden: Vec<Vec<Hide>>,
    /// A slice also ends once it has run this long (I518): on a tree
    /// device each object's blocks are counted from tree pages, read
    /// synchronously on a cache miss, so a slice of [`SLICE`] objects
    /// held the reactor for seconds. `None`: by count alone.
    pub budget: Option<std::time::Duration>,
}

impl Default for Walk {
    fn default() -> Self {
        Walk {
            blocks: 0,
            branches: HashMap::new(),
            versions: Vec::new(),
            scratch: Overlay::default(),
            out: HashMap::new(),
            simple: vec![Head::simple()],
            hidden: Vec::new(),
            budget: None,
        }
    }
}

/// A volume chunk's name: its chunk (lineage and index) and branch.
fn chunk_of(name: &[u8]) -> Option<([u8; 24], u32)> {
    let chunk: [u8; 24] = name.get(..24)?.try_into().ok()?;
    let branch = match name.len() {
        24 => 0,
        28 => u32::from_be_bytes(name[24..28].try_into().ok()?),
        _ => return None,
    };
    Some((chunk, branch))
}

/// A chunk, of a volume or a file, as the walk groups its versions: its
/// name without the branch (a volume's 24 bytes, a file's 35), padded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChunkId {
    fs: bool,
    name: [u8; hyperstor_placement::FS_CHUNK_NAME],
}

/// What an object is to the walk: a version of a chunk (and its branch),
/// a file's fence (in its slot's first chunk's group, which it sorts
/// among, so a slice never ends between them), or anything else.
enum Kind {
    Version(ChunkId, u32),
    Fence(ChunkId),
    Other,
}

fn kind(k: &ObjKey) -> Kind {
    let n = hyperstor_placement::FS_CHUNK_NAME;
    let mut name = [0; hyperstor_placement::FS_CHUNK_NAME];
    match k.ns {
        Namespace::Vol => match chunk_of(&k.name) {
            Some((c, branch)) => {
                name[..24].copy_from_slice(&c);
                Kind::Version(ChunkId { fs: false, name }, branch)
            }
            None => Kind::Other,
        },
        Namespace::Fs => {
            if let Some((_, branch)) = FileChunk::parse(&k.name) {
                name.copy_from_slice(&k.name[..n]);
                Kind::Version(ChunkId { fs: true, name }, branch)
            } else if FileChunk::parse_fence(&k.name).is_some() {
                name.copy_from_slice(&k.name[..n]);
                Kind::Fence(ChunkId { fs: true, name })
            } else {
                Kind::Other
            }
        }
        _ => Kind::Other,
    }
}

/// One chunk's versions as gathered: branch, epoch, object.
type Group<'a> = Vec<(u32, u64, &'a Object)>;

impl Walk {
    /// Walks the next slice of PG `pool.pg` after `after` (from its start
    /// if none), at least `max` objects unless the PG ends first. Returns
    /// where the next slice starts, or None when the PG is done.
    pub fn step(
        &mut self,
        index: &Index,
        pool: u32,
        pg: u32,
        after: Option<&ObjKey>,
        max: usize,
        heads: &Heads,
    ) -> Option<ObjKey> {
        use std::ops::Bound;
        let lo = match after {
            Some(k) => Bound::Excluded(k.clone()),
            None => Bound::Included(ObjKey::new(pool, pg, Namespace::Vol, Vec::new(), 0)),
        };
        let started = self.budget.map(|b| (std::time::Instant::now(), b));
        let mut last: Option<&ObjKey> = None;
        let mut chunk: Option<ChunkId> = None;
        let mut group: Group<'_> = Vec::new();
        for (n, (k, o)) in index.objects.range((lo, Bound::Unbounded)).enumerate() {
            if (k.pool, k.pg) != (pool, pg) {
                break;
            }
            let what = kind(k);
            let id = match what {
                Kind::Version(c, _) | Kind::Fence(c) => Some(c),
                Kind::Other => None,
            };
            // Past the count, or the time (after at least one object, so
            // each slice moves on); never inside a chunk's versions.
            let over = n >= max || n > 0 && started.is_some_and(|(t, b)| t.elapsed() >= b);
            if over && (id.is_none() || id != chunk) {
                self.flush(index, pool, pg, chunk, &mut group, heads);
                return last.cloned();
            }
            last = Some(k);
            if id.is_some() && id != chunk {
                self.flush(index, pool, pg, chunk, &mut group, heads);
                chunk = id;
            }
            match what {
                Kind::Version(_, branch) => group.push((branch, k.version, o)),
                Kind::Fence(_) | Kind::Other => self.blocks += o.block_count(),
            }
        }
        self.flush(index, pool, pg, chunk, &mut group, heads);
        None
    }

    /// What each of `hs` reads as zeros in file chunk `id` of PG
    /// `pool.pg`: the cuts its own branch's fence recorded (D565), less
    /// those made under epochs a rollback skipped, which it undid. Into
    /// `self.hidden`; false if none hides anything.
    fn hidden_for(&mut self, index: &Index, pool: u32, pg: u32, id: &ChunkId, hs: &[Head]) -> bool {
        self.hidden.resize_with(hs.len(), Vec::new);
        let Some((c, _)) = FileChunk::parse(&id.name) else {
            self.hidden.iter_mut().for_each(Vec::clear);
            return false;
        };
        let mut any = false;
        for (h, out) in hs.iter().zip(self.hidden.iter_mut()) {
            out.clear();
            let Some(&(own, _, _)) = h.layers.first() else {
                continue;
            };
            let fence = ObjKey::new(pool, pg, Namespace::Fs, c.fence_name(own), 0);
            let Some(bytes) = index
                .objects
                .get(&fence)
                .and_then(|o| o.attrs.get(CUTS_ATTR))
            else {
                continue;
            };
            let mut cuts = decode_cuts(bytes);
            cuts.retain(|x| {
                h.layers
                    .iter()
                    .any(|&(b, lo, hi)| b == own && (lo..=hi).contains(&x.epoch))
            });
            let size = 1u64 << c.shift;
            hides(
                &cuts,
                c.chunk.saturating_mul(size),
                size,
                hyperstor_engine::BLOCK as u64,
                out,
            );
            any |= !out.is_empty();
        }
        any
    }

    /// Lays the gathered chunk's versions over each other. A lone version
    /// needs no laying unless a cut hides some of it: its blocks are
    /// counted, and a head reads them all or none.
    fn flush(
        &mut self,
        index: &Index,
        pool: u32,
        pg: u32,
        chunk: Option<ChunkId>,
        group: &mut Group<'_>,
        heads: &Heads,
    ) {
        let Some(chunk) = chunk else {
            return;
        };
        if group.is_empty() {
            return;
        }
        let lineage = u128::from_be_bytes(chunk.name[..16].try_into().expect("16 bytes"));
        // Taken while laid, as `hidden_for` needs the walk.
        let simple = std::mem::take(&mut self.simple);
        let hs = heads.get(&lineage).unwrap_or(&simple);
        self.lay(index, pool, pg, &chunk, lineage, group, hs);
        self.simple = simple;
        group.clear();
    }

    #[allow(clippy::too_many_arguments)]
    fn lay(
        &mut self,
        index: &Index,
        pool: u32,
        pg: u32,
        chunk: &ChunkId,
        lineage: u128,
        group: &Group<'_>,
        hs: &[Head],
    ) {
        let cut = chunk.fs && self.hidden_for(index, pool, pg, chunk, hs);
        if let [(branch, epoch, o)] = group[..]
            && !cut
        {
            let n = o.block_count();
            self.blocks += n;
            let head = if hyperstor_proto::space::lone_read(hs, branch, epoch) {
                n
            } else {
                0
            };
            let e = self.branches.entry((lineage, branch)).or_default();
            e.0 += n;
            e.1 += head;
            return;
        }
        if self.versions.len() < group.len() {
            self.versions.resize(group.len(), Version::default());
        }
        for (v, &(branch, epoch, o)) in self.versions.iter_mut().zip(group.iter()) {
            v.branch = branch;
            v.epoch = epoch;
            o.blocks.bits(&mut v.bits);
            self.blocks += hyperstor_proto::space::count(&v.bits);
        }
        let none: &[Vec<Hide>] = &[];
        overlay(
            &self.versions[..group.len()],
            hs,
            if cut { &self.hidden } else { none },
            &mut self.out,
            &mut self.scratch,
        );
        for (branch, (blocks, head)) in self.out.drain() {
            let e = self.branches.entry((lineage, branch)).or_default();
            e.0 += blocks;
            e.1 += head;
        }
    }

    /// Adds what another walk of the same PG counted, over objects this
    /// one didn't walk: slices end between chunks, so their counts add.
    pub fn merge(&mut self, part: &Walk) {
        self.blocks += part.blocks;
        for (&k, &(blocks, head)) in &part.branches {
            let e = self.branches.entry(k).or_default();
            e.0 += blocks;
            e.1 += head;
        }
    }

    /// The PG's branches, in order.
    pub fn branches(&self) -> Vec<BranchBlocks> {
        let mut v: Vec<BranchBlocks> = self
            .branches
            .iter()
            .map(|(&(lineage, branch), &(blocks, head))| BranchBlocks {
                lineage,
                branch,
                blocks,
                head,
            })
            .collect();
        v.sort_unstable_by_key(|b| (b.lineage, b.branch));
        v
    }
}

/// How long one slice of a node's walk may run (I518).
pub const SLICE_TIME: std::time::Duration = std::time::Duration::from_millis(5);

/// A whole PG at once (tests and the benchmark).
pub fn walk(index: &Index, pool: u32, pg: u32, slice: usize, heads: &Heads) -> Walk {
    let mut w = Walk::default();
    let mut after = None;
    while let Some(k) = w.step(index, pool, pg, after.as_ref(), slice, heads) {
        after = Some(k);
    }
    w
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperstor_engine::shard::Region;
    use hyperstor_engine::{BLOCK, BlockDev, DensePolicy, MemDev, Op, OpList, Shard};
    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};
    use std::sync::Arc;

    const SPAN: u64 = 130;

    /// File chunks of 1 MiB, one segment, stripe 1: each chunk's fence
    /// is chunk 0's.
    const FILE_CHUNK: u64 = 1 << 20;

    fn file(lineage: u128, chunk: u64) -> FileChunk {
        FileChunk {
            lineage,
            inode: 7,
            chunk,
            stripe: 1,
            shift: 20,
        }
    }

    fn name(lineage: u128, chunk: u64, branch: u32) -> Vec<u8> {
        let mut n = lineage.to_be_bytes().to_vec();
        n.extend_from_slice(&chunk.to_be_bytes());
        if branch != 0 {
            n.extend_from_slice(&branch.to_be_bytes());
        }
        n
    }

    /// What each branch holds and its owners' heads read, block by block,
    /// as 08-engine.md §7.2 reads them.
    fn recount(sh: &Shard, pool: u32, pg: u32, heads: &Heads) -> Vec<BranchBlocks> {
        let mut out: HashMap<(u128, u32), (u64, u64)> = HashMap::new();
        let objs: Vec<_> = sh
            .index()
            .objects
            .iter()
            .filter(|(k, _)| (k.pool, k.pg) == (pool, pg))
            .collect();
        type Vs<'a> = Vec<(u32, u64, &'a hyperstor_engine::index::Object)>;
        let mut chunks: HashMap<(bool, Vec<u8>), Vs<'_>> = HashMap::new();
        for (k, o) in &objs {
            match k.ns {
                Namespace::Vol => {
                    let (c, b) = chunk_of(&k.name).unwrap();
                    chunks
                        .entry((false, c.to_vec()))
                        .or_default()
                        .push((b, k.version, o));
                }
                Namespace::Fs => {
                    if let Some((_, b)) = FileChunk::parse(&k.name) {
                        chunks
                            .entry((true, k.name[..35].to_vec()))
                            .or_default()
                            .push((b, k.version, o));
                    }
                }
                _ => {}
            }
        }
        for ((fs, c), vs) in chunks {
            let lineage = u128::from_be_bytes(c[..16].try_into().unwrap());
            let simple = vec![Head::simple()];
            let hs = heads.get(&lineage).unwrap_or(&simple);
            let mut seen = vec![std::collections::HashSet::new(); vs.len()];
            for h in hs {
                // A file's head: what its own branch's fence cut, under
                // epochs it reads, hides whole blocks of older versions.
                let mut cuts = Vec::new();
                let mut start = 0;
                if fs {
                    let (fc, _) = FileChunk::parse(&c).unwrap();
                    start = fc.chunk << fc.shift;
                    let own = h.layers[0].0;
                    let fence = ObjKey::new(pool, pg, Namespace::Fs, fc.fence_name(own), 0);
                    if let Some(b) = sh.attrs(&fence).and_then(|a| a.get(CUTS_ATTR)) {
                        cuts = decode_cuts(b);
                        cuts.retain(|x| {
                            h.layers
                                .iter()
                                .any(|&(b, lo, hi)| b == own && (lo..=hi).contains(&x.epoch))
                        });
                    }
                }
                for blk in 0..SPAN {
                    let (b0, b1) = (start + blk * BLOCK as u64, start + (blk + 1) * BLOCK as u64);
                    'layers: for &(br, lo, hi) in &h.layers {
                        let best = vs
                            .iter()
                            .enumerate()
                            .filter(|(_, (b, e, o))| {
                                *b == br
                                    && (lo..=hi).contains(e)
                                    && o.lookup(blk) != hyperstor_engine::index::Loc::Hole
                                    && !cuts
                                        .iter()
                                        .any(|x| *e < x.epoch && x.from <= b0 && b1 <= x.end)
                            })
                            .max_by_key(|(_, (_, e, _))| *e);
                        if let Some((i, _)) = best {
                            if h.owned.contains(&br) {
                                seen[i].insert(blk);
                            }
                            break 'layers;
                        }
                    }
                }
            }
            for (i, (b, _, o)) in vs.iter().enumerate() {
                let e = out.entry((lineage, *b)).or_default();
                e.0 += o.block_count();
                e.1 += seen[i].len() as u64;
            }
        }
        let mut v: Vec<BranchBlocks> = out
            .into_iter()
            .map(|((lineage, branch), (blocks, head))| BranchBlocks {
                lineage,
                branch,
                blocks,
                head,
            })
            .collect();
        v.sort_unstable_by_key(|b| (b.lineage, b.branch));
        v
    }

    /// Chunk versions written, overwritten, zeroed (a discard), merged
    /// into newer ones (a snapshot's delete), deleted (a branch dropped),
    /// across branches (clones, rollbacks) and lineages, beside other
    /// namespaces and PGs; walked in slices of every size, against a
    /// recount block by block, and D155's sum; and in slices cut by time.
    #[test]
    fn the_walk_matches_a_recount_block_by_block() {
        for seed in 0..40u64 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let region = Region {
                start: 0,
                blocks: 65536,
                log_blocks: 256,
            };
            let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(65536 * BLOCK as u64));
            Shard::format(dev.clone(), region, 7, 0).unwrap();
            let mut sh = Shard::open(dev, region, 7, 0).unwrap();
            if seed % 2 == 1 {
                // Dense maps early (D43).
                sh.set_dense_policy(DensePolicy {
                    disabled: false,
                    run_overhead: 4096,
                });
            }
            let key = |rng: &mut SmallRng| {
                let pg = if rng.random_bool(0.9) { 2 } else { 3 };
                let lineage = rng.random_range(1..4u128) << 64;
                let (ns, n) = match rng.random_range(0..10) {
                    0..=5 => (
                        Namespace::Vol,
                        name(lineage, rng.random_range(0..3), rng.random_range(0..3)),
                    ),
                    6..=8 => (
                        Namespace::Fs,
                        file(lineage, rng.random_range(0..3)).name(rng.random_range(0..3)),
                    ),
                    _ => (
                        Namespace::Meta,
                        name(lineage, rng.random_range(0..3), rng.random_range(0..3)),
                    ),
                };
                ObjKey::new(1, pg, ns, n, rng.random_range(0..6))
            };
            for _ in 0..rng.random_range(10..120) {
                let k = key(&mut rng);
                let start = rng.random_range(0..SPAN);
                let len = rng.random_range(1..=SPAN - start);
                let op = match rng.random_range(0..10) {
                    0..=5 => Op::Write {
                        off: start * BLOCK as u64,
                        data: vec![seed as u8; (len * BLOCK as u64) as usize].into(),
                        crcs: None,
                    },
                    6 | 7 => Op::Zero {
                        off: start * BLOCK as u64,
                        len: len * BLOCK as u64,
                    },
                    8 => {
                        // Merged into a newer version of the same chunk.
                        let mut newer = k.clone();
                        newer.version += 1 + rng.random_range(0..3);
                        let src = k.clone();
                        if sh.stat(&src).is_none() {
                            continue;
                        }
                        sh.commit(vec![OpList {
                            key: newer,
                            ops: vec![Op::Absorb(src)],
                        }])
                        .unwrap()
                        .pop()
                        .unwrap()
                        .unwrap();
                        continue;
                    }
                    _ => Op::Delete,
                };
                sh.commit(vec![OpList {
                    key: k,
                    ops: vec![op],
                }])
                .unwrap()
                .pop()
                .unwrap()
                .unwrap();
            }
            // Cuts on some files' fences (D565), of every branch.
            for _ in 0..rng.random_range(0..12) {
                let lineage = rng.random_range(1..4u128) << 64;
                let f = file(lineage, rng.random_range(0..3));
                let mut cuts = Vec::new();
                for _ in 0..rng.random_range(1..4) {
                    let from = rng.random_range(0..3 * FILE_CHUNK);
                    let end = if rng.random_bool(0.3) {
                        u64::MAX
                    } else {
                        rng.random_range(from..=3 * FILE_CHUNK)
                    };
                    hyperstor_proto::space::add_cut(
                        &mut cuts,
                        hyperstor_proto::space::Cut {
                            epoch: rng.random_range(0..7),
                            from,
                            end,
                        },
                    );
                }
                let fence = ObjKey::new(
                    1,
                    if rng.random_bool(0.9) { 2 } else { 3 },
                    Namespace::Fs,
                    f.fence_name(rng.random_range(0..3)),
                    0,
                );
                sh.commit(vec![OpList {
                    key: fence,
                    ops: vec![
                        Op::Touch,
                        Op::SetAttr(
                            CUTS_ATTR.to_vec(),
                            hyperstor_proto::space::encode_cuts(&cuts),
                        ),
                    ],
                }])
                .unwrap()
                .pop()
                .unwrap()
                .unwrap();
            }
            // Heads: some lineages simple, others with clones and rollbacks.
            let mut heads = Heads::new();
            for l in 1..4u128 {
                if rng.random_bool(0.5) {
                    continue;
                }
                let hs = (0..rng.random_range(1..4))
                    .map(|_| {
                        let mut layers = Vec::new();
                        for _ in 0..rng.random_range(1..4) {
                            let lo = rng.random_range(0..4);
                            layers.push((rng.random_range(0..3), lo, lo + rng.random_range(0..4)));
                        }
                        Head {
                            layers,
                            owned: (0..3).filter(|_| rng.random_bool(0.4)).collect(),
                        }
                    })
                    .collect();
                heads.insert(l << 64, hs);
            }
            let want = recount(&sh, 1, 2, &heads);
            let total = {
                let (mut t, mut after) = (0, None);
                loop {
                    let (b, next) = sh.pg_blocks(1, 2, after.as_ref(), 7);
                    t += b;
                    match next {
                        Some(k) => after = Some(k),
                        None => break t,
                    }
                }
            };
            for slice in [1, 2, 3, 5, 1000] {
                let w = walk(sh.index(), 1, 2, slice, &heads);
                assert_eq!(w.branches(), want, "seed {seed} slice {slice}");
                assert_eq!(w.blocks, total, "seed {seed} slice {slice}");
            }
            // Slices cut by time (I518): with no time at all, each moves
            // on by an object or a chunk's versions, and the sums hold.
            let mut w = Walk {
                budget: Some(std::time::Duration::ZERO),
                ..Default::default()
            };
            let mut after = None;
            while let Some(k) = w.step(sh.index(), 1, 2, after.as_ref(), 1000, &heads) {
                after = Some(k);
            }
            assert_eq!(w.branches(), want, "seed {seed} by time");
            assert_eq!(w.blocks, total, "seed {seed} by time");
        }
    }
}
