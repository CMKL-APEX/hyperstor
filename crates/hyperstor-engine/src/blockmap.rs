//! A chunk version's map from logical to physical blocks (spec/08-engine.md
//! §7.2, 04-decisions.md D43).
//!
//! Two representations, chosen by memory cost:
//! - **runs**: contiguous logical ranges mapped to contiguous physical
//!   ranges, each with one checksum per block. Cheap while an object has
//!   few runs (written sequentially, or rewritten whole).
//! - **dense**: one 8-byte slot per logical block, the physical block (32
//!   bits) and its checksum. Cheap once random overwrites have fragmented
//!   the object, which redirect-on-write (D38) makes common: a fragmented
//!   run costs about 140 bytes per block, a dense slot 8.
//!
//! The map switches to dense when the runs would cost more than the dense
//! array, and back to runs when a rewrite makes the runs cost less than 60%
//! of it (a contiguous chunk costs about 51%, since runs keep a checksum
//! per block too). The gap is hysteresis, so an object near the boundary
//! doesn't flip on every write. Equality compares content, not representation.

use crate::tree::TreeRef;
use crate::tree::map::Loc as TreeLoc;
use crate::tree::mapleaf::What as TreeWhat;
pub use crate::tree::mapleaf::{Crcs, Reference, UNIT_BLOCKS};
use std::collections::BTreeMap;

/// A contiguous run of logical blocks mapped to contiguous physical blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub pblock: u64,
    /// One CRC32C per 4 KiB block of the run.
    pub crcs: Vec<u32>,
}

impl Run {
    pub fn len(&self) -> u64 {
        self.crcs.len() as u64
    }

    pub fn is_empty(&self) -> bool {
        self.crcs.is_empty()
    }
}

/// Where a logical block's data is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Loc {
    Hole,
    Mapped {
        pblock: u64,
        crc: u32,
    },
    /// In a content object (dedup, format 7): the block's place in its
    /// unit and its checksum. Only a tree holds these.
    Ref(Box<Reference>),
}

/// Physical block number marking a hole in a dense map.
const HOLE: u32 = u32::MAX;
/// Approximate memory per run in the runs representation: the map entry,
/// the run, and the checksum vector's allocation. Measured at about 128
/// bytes (02-benchmarks.md, index aging: process growth per run).
pub const RUN_OVERHEAD: u64 = 128;
/// Largest object a dense map is used for, in blocks (4 GiB).
const MAX_DENSE_SPAN: u64 = 1 << 20;

/// When to switch representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DensePolicy {
    /// Never use dense maps.
    pub disabled: bool,
    /// Estimated memory per run; lowering it delays switching, raising it
    /// (as tests do) switches earlier.
    pub run_overhead: u64,
}

impl Default for DensePolicy {
    fn default() -> Self {
        Self {
            disabled: false,
            run_overhead: RUN_OVERHEAD,
        }
    }
}

#[derive(Debug, Clone)]
pub enum BlockMap {
    /// Runs keyed by their first logical block. Runs never overlap.
    Runs(BTreeMap<u64, Run>),
    /// Slot `i` maps logical block `i`: its physical block less the base
    /// (the second field) in the high 32 bits (`HOLE` for none), CRC32C in
    /// the low 32. The base is 0 on a device that stores absolute block
    /// numbers, the shard's data start on one that stores them relative to
    /// it (D270), so a shard's dense maps reach 16 TiB past its start
    /// rather than past the device's.
    Dense(Vec<u64>, u64),
    /// In the shard's block-map tree, under the object's number (HS22,
    /// D435, 08-engine.md §7.6): on devices formatted for it.
    Tree(TreeRef),
}

impl Default for BlockMap {
    fn default() -> Self {
        BlockMap::Runs(BTreeMap::new())
    }
}

#[inline]
fn pack(pblock: u64, base: u64, crc: u32) -> u64 {
    ((pblock - base) << 32) | crc as u64
}

#[inline]
fn unpack(slot: u64, base: u64) -> Option<(u64, u32)> {
    let pb = (slot >> 32) as u32;
    (pb != HOLE).then_some((pb as u64 + base, slot as u32))
}

/// Whether physical blocks `[pblock, pblock + n)` fit a dense map with
/// `base`.
fn fits(pblock: u64, n: u64, base: u64) -> bool {
    pblock >= base && pblock - base + n < HOLE as u64
}

const EMPTY: u64 = (HOLE as u64) << 32;

impl BlockMap {
    pub fn is_dense(&self) -> bool {
        matches!(self, BlockMap::Dense(..))
    }

    pub fn lookup(&self, lb: u64) -> Loc {
        match self {
            BlockMap::Runs(m) => {
                if let Some((&start, run)) = m.range(..=lb).next_back()
                    && lb < start + run.len()
                {
                    let i = (lb - start) as usize;
                    return Loc::Mapped {
                        pblock: run.pblock + i as u64,
                        crc: run.crcs[i],
                    };
                }
                Loc::Hole
            }
            BlockMap::Dense(v, base) => match v.get(lb as usize).and_then(|s| unpack(*s, *base)) {
                Some((pblock, crc)) => Loc::Mapped { pblock, crc },
                None => Loc::Hole,
            },
            BlockMap::Tree(t) => t
                .cell()
                .run(|m| {
                    Ok(match m.lookup(t.number, lb)? {
                        TreeLoc::Mapped { physical, crc } => Some(Loc::Mapped {
                            pblock: physical,
                            crc,
                        }),
                        TreeLoc::Ref(r) => Some(Loc::Ref(r)),
                        _ => None,
                    })
                })
                .unwrap_or(Loc::Hole),
        }
    }

    /// [`BlockMap::lookup`] of each block of `[lb, lb + n)`, in order; a
    /// tree's in one walk (HS22).
    pub fn lookup_range(&self, lb: u64, n: u64) -> Vec<Loc> {
        match self {
            BlockMap::Tree(t) => t
                .cell()
                .run(|m| m.locate(t.number, lb, lb + n).map(Some))
                .map(|v| {
                    v.into_iter()
                        .map(|l| match l {
                            TreeLoc::Mapped { physical, crc } => Loc::Mapped {
                                pblock: physical,
                                crc,
                            },
                            TreeLoc::Ref(r) => Loc::Ref(r),
                            _ => Loc::Hole,
                        })
                        .collect()
                })
                .unwrap_or_else(|| vec![Loc::Hole; n as usize]),
            _ => (lb..lb + n).map(|b| self.lookup(b)).collect(),
        }
    }

    /// True if every block of `[lb, lb + n)` is mapped.
    pub fn all_mapped(&self, lb: u64, n: u64) -> bool {
        match self {
            BlockMap::Runs(m) => {
                let mut cur = lb;
                let end = lb + n;
                while cur < end {
                    match m.range(..=cur).next_back() {
                        Some((&s, r)) if cur < s + r.len() => cur = s + r.len(),
                        _ => return false,
                    }
                }
                true
            }
            BlockMap::Dense(v, _) => {
                (lb..lb + n).all(|b| v.get(b as usize).is_some_and(|s| unpack(*s, 0).is_some()))
            }
            // Nothing maps past a tree's last block.
            BlockMap::Tree(_) if lb.saturating_add(n) > END => false,
            BlockMap::Tree(t) => t.cell().run(|m| m.all_mapped(t.number, lb, lb + n)),
        }
    }

    /// Blocks held: mapped, or in a content object (format 7), which
    /// count as the object's own (logical usage, D497).
    pub fn block_count(&self) -> u64 {
        match self {
            BlockMap::Runs(m) => m.values().map(Run::len).sum(),
            BlockMap::Dense(v, _) => v.iter().filter(|s| unpack(**s, 0).is_some()).count() as u64,
            BlockMap::Tree(t) => tree_held(t).iter().map(|r| r.1).sum(),
        }
    }

    /// The logical blocks held (mapped, or in a content object), as a bit set: bit `b % 64` of word
    /// `b / 64` for block `b`, into `out` (cleared first, as long as the
    /// last block mapped needs). What the space walk lays over each other
    /// (20-tenants.md §24.4, D338).
    pub fn bits(&self, out: &mut Vec<u64>) {
        out.clear();
        match self {
            BlockMap::Runs(m) => {
                let Some((&lb, r)) = m.iter().next_back() else {
                    return;
                };
                out.resize((lb + r.len()).div_ceil(64) as usize, 0);
                for (&lb, r) in m {
                    let (mut b, end) = (lb, lb + r.len());
                    while b < end {
                        let (w, bit) = ((b / 64) as usize, b % 64);
                        let n = (64 - bit).min(end - b);
                        let mask = if n == 64 {
                            u64::MAX
                        } else {
                            ((1u64 << n) - 1) << bit
                        };
                        out[w] |= mask;
                        b += n;
                    }
                }
            }
            BlockMap::Dense(v, _) => {
                out.reserve(v.len().div_ceil(64));
                for slots in v.chunks(64) {
                    let mut w = 0u64;
                    for (i, s) in slots.iter().enumerate() {
                        w |= u64::from((*s >> 32) as u32 != HOLE) << i;
                    }
                    out.push(w);
                }
            }
            BlockMap::Tree(t) => {
                for (lb, n) in tree_held(t) {
                    let end = lb + n;
                    if out.len() < end.div_ceil(64) as usize {
                        out.resize(end.div_ceil(64) as usize, 0);
                    }
                    for b in lb..end {
                        out[(b / 64) as usize] |= 1 << (b % 64);
                    }
                }
            }
        }
    }

    /// Every mapping as runs (logical start, physical start, CRCs), in
    /// logical order, maximal (adjacent logical and physical blocks merged).
    pub fn runs(&self) -> Vec<(u64, u64, Vec<u32>)> {
        let mut out: Vec<(u64, u64, Vec<u32>)> = Vec::new();
        let mut push = |lb: u64, pb: u64, crc: u32| match out.last_mut() {
            Some((l, p, c)) if *l + c.len() as u64 == lb && *p + c.len() as u64 == pb => {
                c.push(crc)
            }
            _ => out.push((lb, pb, vec![crc])),
        };
        match self {
            BlockMap::Runs(m) => {
                for (lb, r) in m {
                    for (i, c) in r.crcs.iter().enumerate() {
                        push(lb + i as u64, r.pblock + i as u64, *c);
                    }
                }
            }
            BlockMap::Dense(v, base) => {
                for (i, s) in v.iter().enumerate() {
                    if let Some((pb, c)) = unpack(*s, *base) {
                        push(i as u64, pb, c);
                    }
                }
            }
            BlockMap::Tree(t) => {
                let items = t.cell().run(|m| m.items_in(t.number, 0, END));
                // A range's checksums in one call: per block, each was a
                // descent of the table (I491), which held the pilot's
                // reactor for seconds answering digests.
                let mut table = Vec::new();
                for it in items {
                    let TreeWhat::Mapped { physical, crcs } = &it.what else {
                        continue;
                    };
                    let crcs: &[u32] = match crcs {
                        Some(c) => c,
                        None => {
                            table.clear();
                            let (p, n) = (*physical, it.count);
                            let mut got = std::mem::take(&mut table);
                            t.cell().run(|m| m.table_crcs(p, n, &mut got));
                            table = got;
                            // An error leaves fewer: zeros, as `run` gives.
                            table.resize(n as usize, 0);
                            &table
                        }
                    };
                    for k in 0..it.count {
                        push(it.block + k, physical + k, crcs[k as usize]);
                    }
                }
            }
        }
        out
    }

    /// Every block held, by a mapping or a reference, as (first logical
    /// block, CRCs) in logical order: what a digest covers, the same for
    /// a block whichever way it is held. A tree's in one walk.
    pub fn held_crcs(&self) -> Vec<(u64, Vec<u32>)> {
        let BlockMap::Tree(t) = self else {
            return self.runs().into_iter().map(|(lb, _, c)| (lb, c)).collect();
        };
        let items = t.cell().run(|m| m.items_in(t.number, 0, END));
        let mut out = Vec::with_capacity(items.len());
        for it in items {
            match &it.what {
                TreeWhat::Mapped { crcs: Some(c), .. } => out.push((it.block, c.to_vec())),
                TreeWhat::Mapped { physical, .. } => {
                    let (p, n) = (*physical, it.count);
                    let mut got = Vec::new();
                    t.cell().run(|m| m.table_crcs(p, n, &mut got));
                    // An error leaves fewer: zeros, as `runs` gives.
                    got.resize(n as usize, 0);
                    out.push((it.block, got));
                }
                TreeWhat::Ref(r) => out.push((it.block, r.crcs.to_vec())),
                TreeWhat::Zeros => {}
            }
        }
        out
    }

    /// The object's references (dedup, format 7), as (first logical
    /// block, reference), in logical order, maximal. Only a tree holds
    /// any; [`BlockMap::runs`] has the blocks it maps.
    pub fn references(&self) -> Vec<(u64, Reference)> {
        let BlockMap::Tree(t) = self else {
            return Vec::new();
        };
        t.cell()
            .run(|m| m.items_in(t.number, 0, END))
            .into_iter()
            .filter_map(|it| match it.what {
                TreeWhat::Ref(r) => Some((it.block, *r)),
                _ => None,
            })
            .collect()
    }

    /// Makes `[lb, lb + r.crcs.len())` read from a content object. Returns
    /// the physical extents it held. Only a tree takes one: other maps
    /// refuse it, as a device without format 7 has none.
    pub fn refer(&mut self, lb: u64, r: Reference) -> Result<Vec<(u64, u64)>, String> {
        let BlockMap::Tree(t) = self else {
            return Err("a reference in a block map outside a tree".into());
        };
        let n = r.crcs.len() as u64;
        if lb.saturating_add(n) > END {
            return Err(format!("a reference at block {lb}, past a tree's blocks"));
        }
        Ok(t.cell().run(|m| m.refer(t.number, lb, r)))
    }

    /// Calls `f(logical, physical, blocks)` for each mapping in logical
    /// order: each run, or each mapped slot of a dense map, not merged. No
    /// checksums are copied ([`BlockMap::runs`] copies them).
    pub fn each_mapping(&self, mut f: impl FnMut(u64, u64, u64)) {
        match self {
            BlockMap::Runs(m) => {
                for (lb, r) in m {
                    f(*lb, r.pblock, r.len());
                }
            }
            BlockMap::Dense(v, base) => {
                for (i, s) in v.iter().enumerate() {
                    if let Some((pb, _)) = unpack(*s, *base) {
                        f(i as u64, pb, 1);
                    }
                }
            }
            BlockMap::Tree(t) => {
                for (lb, pb, n) in tree_runs(t, 0, END) {
                    f(lb, pb, n);
                }
            }
        }
    }

    /// Drops the mappings of `[lb, lb + n)` whose blocks another object now
    /// maps (an absorb's `Forget`): unlike [`BlockMap::unmap`], a tree
    /// keeps them in its bitmap.
    pub fn forget(&mut self, lb: u64, n: u64) {
        match self {
            BlockMap::Tree(t) => {
                let hi = lb.saturating_add(n).min(END);
                if lb < hi {
                    t.cell().run(|m| m.forget(t.number, lb, hi - lb));
                }
            }
            _ => {
                self.unmap(lb, n);
            }
        }
    }

    /// Drops every mapping and returns the physical extents they held: for
    /// an object deleted or replaced (in a tree, its entries go too).
    pub fn clear(&mut self) -> Vec<(u64, u64)> {
        match self {
            BlockMap::Tree(_) => self.unmap(0, END),
            _ => self.extents(),
        }
    }

    /// Number of runs (maximal contiguous mappings).
    pub fn run_count(&self) -> u64 {
        match self {
            BlockMap::Runs(m) => m.len() as u64,
            BlockMap::Dense(v, _) => dense_runs(v).0,
            BlockMap::Tree(t) => tree_runs(t, 0, END).len() as u64,
        }
    }

    /// Physical extents in use, merged where contiguous.
    pub fn extents(&self) -> Vec<(u64, u64)> {
        match self {
            BlockMap::Runs(m) => m.values().map(|r| (r.pblock, r.len())).collect(),
            BlockMap::Dense(..) => self
                .runs()
                .into_iter()
                .map(|(_, p, c)| (p, c.len() as u64))
                .collect(),
            BlockMap::Tree(t) => tree_runs(t, 0, END)
                .into_iter()
                .map(|(_, p, n)| (p, n))
                .collect(),
        }
    }

    /// Estimated memory, in bytes.
    pub fn mem_bytes(&self) -> u64 {
        match self {
            BlockMap::Runs(m) => {
                m.len() as u64 * RUN_OVERHEAD + 4 * m.values().map(Run::len).sum::<u64>()
            }
            BlockMap::Dense(v, _) => 8 * v.capacity() as u64,
            // In the tree's pages, not the object's memory.
            BlockMap::Tree(_) => 0,
        }
    }

    /// Removes the mappings of `[lb, lb + n)` and returns the physical
    /// extents they held.
    pub fn unmap(&mut self, lb: u64, n: u64) -> Vec<(u64, u64)> {
        if n == 0 {
            return Vec::new();
        }
        match self {
            BlockMap::Runs(m) => {
                let end = lb.saturating_add(n);
                split_at(m, lb);
                if end != u64::MAX {
                    split_at(m, end);
                }
                let keys: Vec<u64> = m.range(lb..end).map(|(&k, _)| k).collect();
                keys.into_iter()
                    .map(|k| {
                        let r = m.remove(&k).unwrap();
                        (r.pblock, r.len())
                    })
                    .collect()
            }
            BlockMap::Dense(v, base) => {
                let mut freed: Vec<(u64, u64)> = Vec::new();
                let end = (lb.saturating_add(n)).min(v.len() as u64);
                for b in lb.min(end)..end {
                    let slot = &mut v[b as usize];
                    if let Some((pb, _)) = unpack(*slot, *base) {
                        match freed.last_mut() {
                            Some((s, c)) if *s + *c == pb => *c += 1,
                            _ => freed.push((pb, 1)),
                        }
                        *slot = EMPTY;
                    }
                }
                // Trailing holes cost memory for nothing.
                while v.last().is_some_and(|s| unpack(*s, 0).is_none()) {
                    v.pop();
                }
                freed
            }
            BlockMap::Tree(t) => {
                let hi = lb.saturating_add(n).min(END);
                if lb >= hi {
                    return Vec::new();
                }
                t.cell().run(|m| m.unmap(t.number, lb, hi - lb))
            }
        }
    }

    /// Maps `[lb, lb + crcs.len())` to physical blocks from `pblock`. The
    /// range must be unmapped.
    pub fn map(&mut self, lb: u64, pblock: u64, crcs: &[u32]) {
        if crcs.is_empty() {
            return;
        }
        let end = lb + crcs.len() as u64;
        if let BlockMap::Dense(_, base) = self
            && (!fits(pblock, crcs.len() as u64, *base) || end > MAX_DENSE_SPAN)
        {
            self.make_runs();
        }
        match self {
            BlockMap::Runs(m) => {
                m.insert(
                    lb,
                    Run {
                        pblock,
                        crcs: crcs.to_vec(),
                    },
                );
            }
            BlockMap::Dense(v, base) => {
                if v.len() < end as usize {
                    v.resize(end as usize, EMPTY);
                }
                for (i, c) in crcs.iter().enumerate() {
                    v[lb as usize + i] = pack(pblock + i as u64, *base, *c);
                }
            }
            BlockMap::Tree(t) => {
                // The range is unmapped, so nothing comes back freed.
                t.cell()
                    .run(|m| m.map(t.number, lb, pblock, crcs).map(|_| ()));
            }
        }
    }

    /// Maps `[lb, lb + crcs.len())` to `pblock..`, whatever it mapped
    /// before, and returns the extents it held: [`BlockMap::unmap`] then
    /// [`BlockMap::map`], in one edit of a tree's leaves (HS22), where
    /// one block over a block can be changed in place.
    pub fn replace(&mut self, lb: u64, pblock: u64, crcs: &[u32]) -> Vec<(u64, u64)> {
        match self {
            BlockMap::Tree(t) => {
                if crcs.is_empty() {
                    return Vec::new();
                }
                t.cell().run(|m| m.map(t.number, lb, pblock, crcs))
            }
            _ => {
                let freed = self.unmap(lb, crcs.len() as u64);
                self.map(lb, pblock, crcs);
                freed
            }
        }
    }

    /// Updates the checksums of mapped blocks `[lb, lb + crcs.len())` and
    /// returns their physical block numbers, in order.
    pub fn set_crcs(&mut self, lb: u64, crcs: &[u32]) -> Vec<u64> {
        let mut out = Vec::with_capacity(crcs.len());
        match self {
            BlockMap::Runs(m) => {
                for (i, &c) in crcs.iter().enumerate() {
                    let b = lb + i as u64;
                    let (&s, run) = m.range_mut(..=b).next_back().expect("mapped block");
                    let j = (b - s) as usize;
                    run.crcs[j] = c;
                    out.push(run.pblock + j as u64);
                }
            }
            BlockMap::Dense(v, base) => {
                for (i, &c) in crcs.iter().enumerate() {
                    let slot = &mut v[lb as usize + i];
                    let (pb, _) = unpack(*slot, *base).expect("mapped block");
                    *slot = pack(pb, *base, c);
                    out.push(pb);
                }
            }
            BlockMap::Tree(t) => {
                // The same blocks, the new checksums, changed where they
                // are kept (HS22: no leaf rebuilt).
                for (i, &c) in crcs.iter().enumerate() {
                    let b = lb + i as u64;
                    let pblock = t
                        .cell()
                        .run(|m| m.set_crc(t.number, b, c))
                        .expect("mapped block");
                    out.push(pblock);
                }
            }
        }
        out
    }

    /// Switches representation if the other one now costs clearly less.
    /// `changed` is how many blocks the last operation touched: a dense map
    /// is only reconsidered after a change large enough (an eighth of its
    /// span) to have made it contiguous, so small writes cost no scan. A
    /// map made dense packs its blocks relative to `base`.
    pub fn rebalance(&mut self, policy: &DensePolicy, base: u64, changed: u64) {
        match self {
            BlockMap::Runs(m) => {
                if policy.disabled || m.len() < 2 {
                    return;
                }
                let (&last_lb, last) = m.iter().next_back().unwrap();
                let span = last_lb + last.len();
                let blocks: u64 = m.values().map(Run::len).sum();
                let runs_cost = (m.len() as u64)
                    .saturating_mul(policy.run_overhead)
                    .saturating_add(4 * blocks);
                let fit =
                    span <= MAX_DENSE_SPAN && m.values().all(|r| fits(r.pblock, r.len(), base));
                if fit && runs_cost > 8 * span {
                    self.make_dense(base);
                }
            }
            BlockMap::Dense(v, _) => {
                if policy.disabled {
                    self.make_runs();
                    return;
                }
                let span = v.len() as u64;
                if span > 0 && changed.saturating_mul(8) < span {
                    return;
                }
                let (runs, blocks) = dense_runs(v);
                let runs_cost = runs
                    .saturating_mul(policy.run_overhead)
                    .saturating_add(4 * blocks);
                // Back to runs below 60% of the dense cost (a contiguous
                // chunk is about 51%: runs keep 4 bytes of checksum per
                // block too); dense again above 100%.
                if span == 0 || 5 * runs_cost < 3 * 8 * span {
                    self.make_runs();
                }
            }
            BlockMap::Tree(_) => {}
        }
    }

    fn make_dense(&mut self, base: u64) {
        let BlockMap::Runs(m) = self else { return };
        let span = m.iter().next_back().map_or(0, |(lb, r)| lb + r.len()) as usize;
        let mut v = vec![EMPTY; span];
        for (lb, r) in m.iter() {
            for (i, c) in r.crcs.iter().enumerate() {
                v[*lb as usize + i] = pack(r.pblock + i as u64, base, *c);
            }
        }
        *self = BlockMap::Dense(v, base);
    }

    /// Repacks a dense map relative to `base` (D270), or makes it runs if
    /// its blocks don't fit.
    pub fn rebase(&mut self, base: u64) {
        if let BlockMap::Dense(_, b) = self
            && *b != base
        {
            let fit = self
                .runs()
                .iter()
                .all(|(_, pb, c)| fits(*pb, c.len() as u64, base));
            self.make_runs();
            if fit {
                self.make_dense(base);
            }
        }
    }

    fn make_runs(&mut self) {
        if let BlockMap::Dense(..) = self {
            let m = self
                .runs()
                .into_iter()
                .map(|(lb, pblock, crcs)| (lb, Run { pblock, crcs }))
                .collect();
            *self = BlockMap::Runs(m);
        }
    }
}

/// Runs and mapped blocks of a dense map, counted without allocating.
fn dense_runs(v: &[u64]) -> (u64, u64) {
    let mut runs = 0u64;
    let mut blocks = 0u64;
    let mut prev: Option<u64> = None;
    for s in v {
        match unpack(*s, 0) {
            Some((pb, _)) => {
                blocks += 1;
                if prev != Some(pb.wrapping_sub(1)) {
                    runs += 1;
                }
                prev = Some(pb);
            }
            None => prev = None,
        }
    }
    (runs, blocks)
}

/// Splits the run containing `lb`, if any, so that a run starts at `lb`.
fn split_at(m: &mut BTreeMap<u64, Run>, lb: u64) {
    let Some((&s, r)) = m.range(..lb).next_back() else {
        return;
    };
    if lb >= s + r.len() {
        return;
    }
    let i = (lb - s) as usize;
    let mut r = m.remove(&s).unwrap();
    let tail = Run {
        pblock: r.pblock + i as u64,
        crcs: r.crcs.split_off(i),
    };
    m.insert(s, r);
    m.insert(lb, tail);
}

impl PartialEq for BlockMap {
    fn eq(&self, other: &Self) -> bool {
        self.runs() == other.runs() && self.references() == other.references()
    }
}

impl Eq for BlockMap {}

/// One past the last logical block a tree leaf holds.
const END: u64 = crate::tree::mapleaf::MAX_BLOCK + 1;

/// An object's mapped runs in its tree within `[lo, hi)`: (logical,
/// physical, blocks).
fn tree_runs(t: &TreeRef, lo: u64, hi: u64) -> Vec<(u64, u64, u64)> {
    t.cell()
        .run(|m| m.items_in(t.number, lo, hi))
        .into_iter()
        .filter_map(|it| match it.what {
            TreeWhat::Mapped { physical, .. } => Some((it.block, physical, it.count)),
            TreeWhat::Zeros | TreeWhat::Ref(_) => None,
        })
        .collect()
}

/// An object's blocks held in its tree, mapped or referenced: (logical,
/// blocks).
fn tree_held(t: &TreeRef) -> Vec<(u64, u64)> {
    t.cell()
        .run(|m| m.items_in(t.number, 0, END))
        .into_iter()
        .filter_map(|it| match it.what {
            TreeWhat::Mapped { .. } | TreeWhat::Ref(_) => Some((it.block, it.count)),
            TreeWhat::Zeros => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};

    /// The two representations, driven by the same random operations, must
    /// agree on every lookup, on what they free, and after switching.
    #[test]
    fn representations_agree_under_random_operations() {
        let forced = DensePolicy {
            disabled: false,
            run_overhead: 1 << 20, // switch to dense at once
        };
        let never = DensePolicy {
            disabled: true,
            run_overhead: RUN_OVERHEAD,
        };
        for seed in 0..200 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut a = BlockMap::default(); // runs only
            let mut b = BlockMap::default(); // dense when it can
            let mut next_pb = 1000u64;
            for _ in 0..200 {
                let lb = rng.random_range(0..256u64);
                let n = rng.random_range(1..32u64);
                match rng.random_range(0..10) {
                    0..=5 => {
                        let crcs: Vec<u32> = (0..n).map(|_| rng.random()).collect();
                        let fa = a.unmap(lb, n);
                        let fb = b.unmap(lb, n);
                        assert_eq!(total(&fa), total(&fb), "seed {seed}");
                        a.map(lb, next_pb, &crcs);
                        b.map(lb, next_pb, &crcs);
                        next_pb += n + rng.random_range(0..3);
                    }
                    6..=7 => {
                        let fa = a.unmap(lb, n);
                        let fb = b.unmap(lb, n);
                        assert_eq!(sorted(fa), sorted(fb), "seed {seed}");
                    }
                    8 if a.all_mapped(lb, n) => {
                        let crcs: Vec<u32> = (0..n).map(|_| rng.random()).collect();
                        assert_eq!(a.set_crcs(lb, &crcs), b.set_crcs(lb, &crcs));
                    }
                    _ => {
                        assert_eq!(a.all_mapped(lb, n), b.all_mapped(lb, n));
                    }
                }
                a.rebalance(&never, 0, u64::MAX);
                let default = DensePolicy::default();
                let changed = if rng.random_bool(0.2) { u64::MAX } else { n };
                b.rebalance(
                    if rng.random_bool(0.9) {
                        &forced
                    } else {
                        &default
                    },
                    0,
                    changed,
                );
                assert!(!a.is_dense());
                assert_eq!(a, b, "seed {seed}");
                assert_eq!(a.block_count(), b.block_count());
                for q in 0..300 {
                    assert_eq!(a.lookup(q), b.lookup(q), "seed {seed} block {q}");
                }
                assert_eq!(sorted(a.extents()), sorted(b.extents()));
            }
        }
    }

    fn total(v: &[(u64, u64)]) -> u64 {
        v.iter().map(|x| x.1).sum()
    }

    /// Extents as a set of blocks, so differently split lists compare equal.
    fn sorted(v: Vec<(u64, u64)>) -> Vec<u64> {
        let mut out: Vec<u64> = v.into_iter().flat_map(|(s, n)| s..s + n).collect();
        out.sort();
        out
    }

    #[test]
    fn switches_by_cost_with_hysteresis() {
        let p = DensePolicy::default();
        let mut m = BlockMap::default();
        // A 1024-block chunk written whole: one run, stays runs.
        m.map(0, 10_000, &vec![7; 1024]);
        m.rebalance(&p, 0, 1024);
        assert!(!m.is_dense());
        // Every other block remapped: hundreds of runs, switches to dense.
        for b in (0..1024).step_by(2) {
            m.unmap(b, 1);
            m.map(b, 50_000 + b, &[1]);
            m.rebalance(&p, 0, 1);
        }
        assert!(m.is_dense(), "{} runs", m.run_count());
        assert!(m.mem_bytes() <= 8 * 1024);
        // Rewritten whole: contiguous again, back to runs.
        let freed = m.unmap(0, 1024);
        assert_eq!(total(&freed), 1024);
        m.map(0, 90_000, &vec![3; 1024]);
        m.rebalance(&p, 0, 1024);
        assert!(!m.is_dense());
        assert_eq!(m.run_count(), 1);
    }

    #[test]
    fn huge_block_numbers_stay_in_runs() {
        let p = DensePolicy {
            disabled: false,
            run_overhead: 1 << 20,
        };
        let mut m = BlockMap::default();
        m.map(0, u32::MAX as u64 + 5, &[1, 2]);
        m.map(4, 1, &[3]);
        m.rebalance(&p, 0, 1);
        assert!(!m.is_dense(), "32-bit slots can't hold the block number");
        let mut d = BlockMap::default();
        d.map(0, 1, &[1]);
        d.map(4, 9, &[1]);
        d.rebalance(&p, 0, 1);
        assert!(d.is_dense());
        d.map(8, u32::MAX as u64 + 1, &[2]);
        assert!(!d.is_dense(), "converted back to hold it");
        assert_eq!(
            d.lookup(8),
            Loc::Mapped {
                pblock: u32::MAX as u64 + 1,
                crc: 2
            }
        );
    }

    /// D270: relative to a shard's data start, block numbers past 16 TiB
    /// of device stay dense; blocks before the base don't fit.
    #[test]
    fn dense_maps_count_from_their_base() {
        let p = DensePolicy {
            disabled: false,
            run_overhead: 1 << 20,
        };
        let base = 5 * u32::MAX as u64;
        let mut m = BlockMap::default();
        m.map(0, base + 7, &[1, 2]);
        m.map(4, base + 100, &[3]);
        m.rebalance(&p, base, 1);
        assert!(m.is_dense());
        let at = Loc::Mapped {
            pblock: base + 100,
            crc: 3,
        };
        assert_eq!(m.lookup(4), at);
        assert_eq!(m.unmap(1, 1), vec![(base + 8, 1)]);
        m.map(1, base + 8, &[9]);
        assert!(m.is_dense());
        m.map(6, base - 1, &[4]);
        assert!(!m.is_dense(), "before its base");
        assert_eq!(m.lookup(4), at);

        // An absolute map converted (D270): the same mappings, relative.
        let mut a = BlockMap::default();
        a.map(0, 10, &[1]);
        a.map(2, 20, &[2]);
        a.rebalance(&p, 0, 1);
        assert!(a.is_dense());
        let runs = a.runs();
        a.rebase(8);
        assert!(matches!(a, BlockMap::Dense(_, 8)));
        assert_eq!(a.runs(), runs);
        a.rebase(15);
        assert!(!a.is_dense(), "block 10 is before the base");
        assert_eq!(a.runs(), runs);
    }

    #[test]
    fn each_mapping_covers_what_runs_does() {
        let mut a = BlockMap::default();
        for (lb, pb, n) in [(0, 100, 4), (4, 104, 2), (8, 50, 3), (20, 7, 1)] {
            a.map(lb, pb, &vec![lb as u32; n]);
        }
        let mut d = a.clone();
        d.make_dense(0);
        for m in [&a, &d] {
            let mut merged: Vec<(u64, u64, u64)> = Vec::new();
            m.each_mapping(|lb, pb, n| match merged.last_mut() {
                Some((l, p, c)) if *l + *c == lb && *p + *c == pb => *c += n,
                _ => merged.push((lb, pb, n)),
            });
            let want: Vec<(u64, u64, u64)> = m
                .runs()
                .into_iter()
                .map(|(l, p, c)| (l, p, c.len() as u64))
                .collect();
            assert_eq!(merged, want);
        }
    }
}
