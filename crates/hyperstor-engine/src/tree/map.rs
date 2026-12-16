//! The block-map tree (08-engine.md §7.6, D408–D410, D434; HS22 X1): a
//! copy-on-write B+tree of every object's runs in a shard, keyed by
//! (object number, logical block), with the checksums of range entries
//! in a table by physical block.
//!
//! Each item lies inside its leaf's key interval: an item that would
//! reach past the next leaf's first key is cut there. A change copies the
//! pages on its path (once per checkpoint interval, [`Cow`]); a checkpoint
//! writes them and returns the new [`Root`], which the caller records
//! durably before [`MapTree::durable`] frees the pages it replaced.

use super::cow::{Cow, PageAlloc};
use super::inner::{self, Key};
use super::mapleaf::{self, Found, Item, MAX_BLOCK, Reference, What};
use super::page::{self, Kind, PAGE};
use super::radix::Radix;
use crate::{BlockDev, EngineError};
use std::sync::Arc;

/// Writes [`MapTree::remap_in_place`] took, for tests.
#[cfg(test)]
static IN_PLACE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What a checkpoint leaves to be recorded: enough to open the tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Root {
    /// The top page, 0 for an empty tree.
    pub tree: u64,
    /// Inner levels above the leaves.
    pub height: u8,
    /// The checksum table.
    pub crcs: Radix,
    /// The bitmap of blocks the tree maps (D412): one bit a physical
    /// block, set while an item maps it.
    pub used: Radix,
    /// The generation the next pages are written with.
    pub generation: u32,
    /// Whether leaves carry every mapped block's checksum (format 5,
    /// D449): the checksum table is then empty and never read. Not
    /// encoded with the root; the shard's superblock says it.
    pub inline: bool,
    /// Whether each inner entry records the checksum its child was sealed
    /// with (format 6, D452), so a page read in place of the one its
    /// parent names is refused. Not encoded with the root; the shard's
    /// superblock says it.
    pub child_crcs: bool,
    /// The checksum the top page was sealed with, where known: checked
    /// when it is read from the device (D452).
    pub crc: Option<u32>,
}

/// Where a logical block is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Loc {
    Hole,
    Zeros,
    Mapped {
        physical: u64,
        crc: u32,
    },
    /// One block of a reference (format 7): its place in the unit and its
    /// checksum.
    Ref(Box<Reference>),
}

#[derive(Debug, Clone, Copy)]
struct Step {
    pno: u64,
    idx: usize,
}

pub struct MapTree {
    cow: Cow,
    root: u64,
    height: u8,
    crcs: Radix,
    used: Radix,
    inline: bool,
    child_crcs: bool,
    root_crc: Option<u32>,
}

impl MapTree {
    /// An empty tree whose checksum table covers `blocks` physical blocks.
    pub fn create(
        dev: Arc<dyn BlockDev>,
        seed: u32,
        alloc: Box<dyn PageAlloc>,
        frames: usize,
        blocks: u64,
    ) -> Self {
        Self::open(
            dev,
            seed,
            alloc,
            frames,
            Root {
                crcs: Radix::new(blocks),
                used: Radix::bitmap(blocks, false),
                ..Default::default()
            },
        )
    }

    /// The tree a checkpoint left.
    pub fn open(
        dev: Arc<dyn BlockDev>,
        seed: u32,
        alloc: Box<dyn PageAlloc>,
        frames: usize,
        root: Root,
    ) -> Self {
        MapTree {
            cow: Cow::new(dev, seed, alloc, frames, root.generation),
            root: root.tree,
            height: root.height,
            crcs: root.crcs,
            used: root.used,
            inline: root.inline,
            child_crcs: root.child_crcs,
            root_crc: root.crc,
        }
    }

    /// Whether leaves carry the checksums (format 5, D449).
    pub fn inline(&self) -> bool {
        self.inline
    }

    /// Whether links carry their pages' checksums (format 6, D452).
    pub fn child_crcs(&self) -> bool {
        self.child_crcs
    }

    pub fn pool_stats(&self) -> super::pool::PoolStats {
        self.cow.pool.stats()
    }

    /// The leaf for `key`, the inner steps above it, and the first key of
    /// the next leaf (the end of this leaf's interval), if any.
    fn descend(&mut self, key: Key) -> Result<(Vec<Step>, u64, Option<Key>), EngineError> {
        let mut path = Vec::with_capacity(self.height as usize);
        let mut pno = self.root;
        let mut want = self.root_crc;
        let mut hi = None;
        for level in (1..=self.height).rev() {
            let f = self
                .cow
                .read_sealed(pno, want.filter(|_| self.child_crcs))?;
            let pg = self.cow.pool.page(f);
            let h = page::parse(pg, pno)?;
            if h.kind != Kind::Inner || h.level != level || h.count == 0 {
                return Err(EngineError::Corrupt(format!(
                    "index page {pno}: a {:?} at level {} with {} entries where an inner node of level {level} belongs",
                    h.kind, h.level, h.count
                )));
            }
            let (idx, child) = inner::find(pg, h.count as usize, key, self.child_crcs);
            if idx + 1 < h.count as usize {
                hi = Some(inner::entry(pg, idx + 1, self.child_crcs).0);
            }
            if self.child_crcs {
                want = Some(inner::crc(pg, idx));
            }
            path.push(Step { pno, idx });
            pno = child;
        }
        if self.child_crcs {
            // The leaf, checked against its parent's record; the caller
            // reads it next, from the cache.
            self.cow.read_sealed(pno, want)?;
        }
        Ok((path, pno, hi))
    }

    fn read_leaf(&mut self, pno: u64) -> Result<Vec<Item>, EngineError> {
        let f = self.cow.read(pno)?;
        let pg = self.cow.pool.page(f);
        let h = page::parse(pg, pno)?;
        if h.kind != Kind::MapLeaf {
            return Err(EngineError::Corrupt(format!(
                "index page {pno}: a {:?} where a leaf belongs",
                h.kind
            )));
        }
        mapleaf::read(pg, h.count, pno, mapleaf::item_cap(self.inline))
    }

    /// Where block `block` of object `object` is: read from its leaf's
    /// page, nothing decoded.
    pub fn lookup(&mut self, object: u64, block: u64) -> Result<Loc, EngineError> {
        if self.root == 0 {
            return Ok(Loc::Hole);
        }
        let (_, leaf, _) = self.descend(Key { object, block })?;
        let f = self.cow.read(leaf)?;
        let pg = self.cow.pool.page(f);
        let h = page::parse(pg, leaf)?;
        if h.kind != Kind::MapLeaf {
            return Err(EngineError::Corrupt(format!(
                "index page {leaf}: a {:?} where a leaf belongs",
                h.kind
            )));
        }
        Ok(match mapleaf::find(pg, h.count, object, block, leaf)? {
            Found::Hole => Loc::Hole,
            Found::Zeros => Loc::Zeros,
            Found::Ref(r) => Loc::Ref(r),
            Found::Packed { physical, crc, .. } => Loc::Mapped { physical, crc },
            Found::Range {
                physical,
                crc: Some(crc),
                ..
            } => Loc::Mapped { physical, crc },
            Found::Range { physical, .. } => Loc::Mapped {
                physical,
                crc: self.crcs.get(&mut self.cow, physical)?,
            },
        })
    }

    /// Gives mapped block `block` of `object` a new checksum, in the same
    /// place (a write applied in place, D22): in the table, and for a
    /// block of a packed entry in its leaf too, nothing decoded where
    /// [`MapTree::map`] would rebuild the leaf. Returns the physical
    /// block, or `None` where the block isn't mapped.
    pub fn set_crc(
        &mut self,
        object: u64,
        block: u64,
        crc: u32,
    ) -> Result<Option<u64>, EngineError> {
        if self.root == 0 {
            return Ok(None);
        }
        let (path, leaf, _) = self.descend(Key { object, block })?;
        let f = self.cow.read(leaf)?;
        let pg = self.cow.pool.page(f);
        let h = page::parse(pg, leaf)?;
        if h.kind != Kind::MapLeaf {
            return Err(EngineError::Corrupt(format!(
                "index page {leaf}: a {:?} where a leaf belongs",
                h.kind
            )));
        }
        match mapleaf::find(pg, h.count, object, block, leaf)? {
            Found::Range {
                physical,
                crc_at: Some(at),
                ..
            } => {
                self.patch_leaf(&path, leaf, &[(at, &crc.to_le_bytes())])?;
                Ok(Some(physical))
            }
            Found::Range { physical, .. } => {
                self.crcs.set(&mut self.cow, physical, &[crc])?;
                Ok(Some(physical))
            }
            Found::Packed {
                physical, crc_at, ..
            } => {
                // The table keeps every mapped block's checksum: a leaf
                // written again may code this block in a range.
                if !self.inline {
                    self.crcs.set(&mut self.cow, physical, &[crc])?;
                }
                self.patch_leaf(&path, leaf, &[(crc_at, &crc.to_le_bytes())])?;
                Ok(Some(physical))
            }
            Found::Zeros | Found::Hole | Found::Ref(_) => Ok(None),
        }
    }

    /// Points the entry `path.last()` names at `child`, a copy of the
    /// page it named, in place; up the path as the pages above are
    /// copied in turn. Where [`MapTree::replace`] would code every inner
    /// node up to the root again.
    fn repoint(&mut self, path: &[Step], child: u64) -> Result<(), EngineError> {
        let Some((step, up)) = path.split_last() else {
            self.root = child;
            return Ok(());
        };
        let generation = self.cow.generation;
        let (pno, f) = self.cow.writable(step.pno)?;
        let pg = self.cow.pool.page_mut(f);
        inner::set_child(pg, step.idx, child, self.child_crcs);
        pg[12..16].copy_from_slice(&generation.to_le_bytes());
        if pno != step.pno {
            self.repoint(up, pno)?;
        }
        Ok(())
    }

    /// Writes `patches` (offset, bytes) into leaf `leaf` under `path`,
    /// in place: the same entries, the same size, so nothing is decoded
    /// or coded again. Copies the leaf first if the last checkpoint
    /// names it, and points its parent at the copy.
    fn patch_leaf(
        &mut self,
        path: &[Step],
        leaf: u64,
        patches: &[(usize, &[u8])],
    ) -> Result<(), EngineError> {
        let generation = self.cow.generation;
        let (pno, nf) = self.cow.writable(leaf)?;
        let pg = self.cow.pool.page_mut(nf);
        for (at, bytes) in patches {
            pg[*at..*at + bytes.len()].copy_from_slice(bytes);
        }
        pg[12..16].copy_from_slice(&generation.to_le_bytes());
        if pno != leaf {
            // Copied this interval: its parent names the copy.
            self.repoint(path, pno)?;
        }
        Ok(())
    }

    /// [`MapTree::map`] of one block that is a whole entry's worth of its
    /// leaf to change in place: a block of a packed entry whose new place
    /// is within its base's 32-bit reach, or a range of one block. What a
    /// random 4 KiB write to a fragmented object is. `None` where it
    /// isn't, for the general path.
    fn remap_in_place(
        &mut self,
        object: u64,
        block: u64,
        physical: u64,
        crc: u32,
    ) -> Result<Option<u64>, EngineError> {
        if self.root == 0 {
            return Ok(None);
        }
        let (path, leaf, _) = self.descend(Key { object, block })?;
        let f = self.cow.read(leaf)?;
        let pg = self.cow.pool.page(f);
        let h = page::parse(pg, leaf)?;
        if h.kind != Kind::MapLeaf {
            return Ok(None);
        }
        let old = match mapleaf::find(pg, h.count, object, block, leaf)? {
            Found::Packed {
                physical: old,
                crc_at,
                base,
                ..
            } if physical >= base && physical - base <= u32::MAX as u64 => {
                let off = ((physical - base) as u32).to_le_bytes();
                let c = crc.to_le_bytes();
                self.patch_leaf(&path, leaf, &[(crc_at - 4, &off), (crc_at, &c)])?;
                old
            }
            Found::Range {
                physical: old,
                count: 1,
                phys_at,
                crc_at,
                ..
            } => {
                let p = physical.to_le_bytes();
                let c = crc.to_le_bytes();
                match crc_at {
                    Some(at) => self.patch_leaf(&path, leaf, &[(phys_at, &p), (at, &c)])?,
                    None => self.patch_leaf(&path, leaf, &[(phys_at, &p)])?,
                }
                old
            }
            _ => return Ok(None),
        };
        #[cfg(test)]
        IN_PLACE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(old))
    }

    /// Whether every block of `[lo, hi)` of `object` is mapped (zeros are
    /// not), read from its leaves' pages without decoding them.
    pub fn all_mapped(&mut self, object: u64, lo: u64, hi: u64) -> Result<bool, EngineError> {
        if lo >= hi {
            return Ok(true);
        }
        if self.root == 0 {
            return Ok(false);
        }
        let mut cur = lo;
        loop {
            let (_, leaf, next) = self.descend(Key { object, block: cur })?;
            let f = self.cow.read(leaf)?;
            let pg = self.cow.pool.page(f);
            let h = page::parse(pg, leaf)?;
            if h.kind != Kind::MapLeaf {
                return Err(EngineError::Corrupt(format!(
                    "index page {leaf}: a {:?} where a leaf belongs",
                    h.kind
                )));
            }
            let to = mapleaf::covered(pg, h.count, object, cur, hi, leaf)?;
            if to >= hi {
                return Ok(true);
            }
            // An item cut at the leaf's end goes on in the next leaf.
            match next {
                Some(k) if k.object == object && k.block == to && to > cur => cur = to,
                _ => return Ok(false),
            }
        }
    }

    /// Where each block of `[lo, hi)` of `object` is, in order: one walk
    /// of the leaves and one descent of the checksum table per page of
    /// it, where [`MapTree::lookup`] per block walks again each time.
    pub fn locate(&mut self, object: u64, lo: u64, hi: u64) -> Result<Vec<Loc>, EngineError> {
        let mut out = vec![Loc::Hole; hi.saturating_sub(lo) as usize];
        let mut crcs = Vec::new();
        for it in self.items_in(object, lo, hi)? {
            let at = (it.block - lo) as usize;
            let slots = &mut out[at..at + it.count as usize];
            match &it.what {
                What::Zeros => slots.fill(Loc::Zeros),
                What::Ref(r) => {
                    for (k, s) in slots.iter_mut().enumerate() {
                        *s = Loc::Ref(Box::new(r.slice(k as u64, 1)));
                    }
                }
                What::Mapped { physical, crcs: c } => {
                    let c: &[u32] = match c {
                        Some(c) => c,
                        None => {
                            crcs.clear();
                            self.crcs
                                .get_run(&mut self.cow, *physical, it.count, &mut crcs)?;
                            &crcs
                        }
                    };
                    for (k, s) in slots.iter_mut().enumerate() {
                        *s = Loc::Mapped {
                            physical: physical + k as u64,
                            crc: c[k],
                        };
                    }
                }
            }
        }
        Ok(out)
    }

    /// Maps blocks `[block, block + crcs.len())` of `object` to physical
    /// blocks from `physical`, with their checksums. Returns the physical
    /// extents they no longer use.
    pub fn map(
        &mut self,
        object: u64,
        block: u64,
        physical: u64,
        crcs: &[u32],
    ) -> Result<Vec<(u64, u64)>, EngineError> {
        if crcs.is_empty() {
            return Ok(Vec::new());
        }
        if !self.inline {
            self.crcs.set(&mut self.cow, physical, crcs)?;
        }
        if crcs.len() == 1
            && let Some(old) = self.remap_in_place(object, block, physical, crcs[0])?
        {
            // The bitmap: the old block freed, the new one used, as
            // edit and the general path below leave them.
            self.used.set_bits(&mut self.cow, old, 1, false)?;
            self.used.set_bits(&mut self.cow, physical, 1, true)?;
            return Ok(vec![(old, 1)]);
        }
        let freed = self.edit(
            object,
            block,
            crcs.len() as u64,
            Some(What::Mapped {
                physical,
                crcs: Some(mapleaf::Crcs::from_slice(crcs)),
            }),
        )?;
        self.used
            .set_bits(&mut self.cow, physical, crcs.len() as u64, true)?;
        Ok(freed)
    }

    /// Makes `[block, block + count)` of `object` read as zeros, with no
    /// physical blocks (D357). Returns the extents freed.
    pub fn zero(
        &mut self,
        object: u64,
        block: u64,
        count: u64,
    ) -> Result<Vec<(u64, u64)>, EngineError> {
        self.edit(object, block, count, Some(What::Zeros))
    }

    /// Makes `[block, block + r.crcs.len())` of `object` read from a
    /// content object (dedup, format 7), owning no physical blocks.
    /// Returns the extents freed.
    pub fn refer(
        &mut self,
        object: u64,
        block: u64,
        r: Reference,
    ) -> Result<Vec<(u64, u64)>, EngineError> {
        if !r.is_valid() {
            return Err(EngineError::Corrupt(format!(
                "a reference of {} blocks from block {} of its unit",
                r.crcs.len(),
                r.offset
            )));
        }
        let n = r.crcs.len() as u64;
        self.edit(object, block, n, Some(What::Ref(Box::new(r))))
    }

    /// Drops `[block, block + count)` of `object`. Returns the extents
    /// freed.
    pub fn unmap(
        &mut self,
        object: u64,
        block: u64,
        count: u64,
    ) -> Result<Vec<(u64, u64)>, EngineError> {
        self.edit(object, block, count, None)
    }

    /// Drops `[block, block + count)` of `object` without freeing its
    /// blocks: they now belong to another object, which maps them (an
    /// absorb's `Forget`). The bitmap keeps them.
    pub fn forget(&mut self, object: u64, block: u64, count: u64) -> Result<(), EngineError> {
        self.edit_keeping(object, block, count, None, true)
            .map(|_| ())
    }

    /// Every item of `object`, in order.
    pub fn items(&mut self, object: u64) -> Result<Vec<Item>, EngineError> {
        let mut out = Vec::new();
        if self.root == 0 {
            return Ok(out);
        }
        let mut key = Key { object, block: 0 };
        loop {
            let (_, leaf, hi) = self.descend(key)?;
            out.extend(
                self.read_leaf(leaf)?
                    .into_iter()
                    .filter(|x| x.object == object && x.block >= key.block),
            );
            match hi {
                Some(h) if h.object == object => key = h,
                _ => break,
            }
        }
        Ok(out)
    }

    /// The items of `object` that overlap `[lo, hi)`, cut to it.
    pub fn items_in(&mut self, object: u64, lo: u64, hi: u64) -> Result<Vec<Item>, EngineError> {
        let mut out = Vec::new();
        if self.root == 0 || lo >= hi {
            return Ok(out);
        }
        let mut key = Key { object, block: lo };
        loop {
            let (_, leaf, next) = self.descend(key)?;
            for it in self.read_leaf(leaf)? {
                if it.object == object && it.end() > lo && it.block < hi {
                    out.push(it.slice(it.block.max(lo), it.end().min(hi)));
                }
            }
            match next {
                Some(k) if k.object == object && k.block < hi => key = k,
                _ => break,
            }
        }
        Ok(out)
    }

    /// The blocks the tree maps, from its bitmap (D412): what opening a
    /// shard reads instead of every leaf.
    pub fn used_runs(&mut self) -> Result<Vec<(u64, u64)>, EngineError> {
        self.used.bit_runs(&mut self.cow)
    }

    /// The checksum the table holds for physical block `p` (D434).
    pub fn table_crc(&mut self, p: u64) -> Result<u32, EngineError> {
        self.crcs.get(&mut self.cow, p)
    }

    /// The checksums the table holds for physical blocks `[p, p + n)`,
    /// appended to `out`: one descent per table page, not per block.
    pub fn table_crcs(&mut self, p: u64, n: u64, out: &mut Vec<u32>) -> Result<(), EngineError> {
        self.crcs.get_run(&mut self.cow, p, n, out)
    }

    /// Every item in the tree, in key order: for the walk at open (until
    /// D412's bitmap pages replace it) and orphan sweeps.
    pub fn all_items(&mut self) -> Result<Vec<Item>, EngineError> {
        let mut out = Vec::new();
        if self.root == 0 {
            return Ok(out);
        }
        let mut key = Key::default();
        loop {
            let (_, leaf, next) = self.descend(key)?;
            out.extend(self.read_leaf(leaf)?);
            match next {
                Some(k) => key = k,
                None => break,
            }
        }
        Ok(out)
    }

    /// Replaces `[lo, lo + count)` of `object` with `what` (or nothing),
    /// leaf by leaf.
    fn edit(
        &mut self,
        object: u64,
        lo: u64,
        count: u64,
        what: Option<What>,
    ) -> Result<Vec<(u64, u64)>, EngineError> {
        self.edit_keeping(object, lo, count, what, false)
    }

    /// [`MapTree::edit`], leaving the bitmap's bits for what it drops when
    /// `keep`.
    fn edit_keeping(
        &mut self,
        object: u64,
        lo: u64,
        count: u64,
        what: Option<What>,
        keep: bool,
    ) -> Result<Vec<(u64, u64)>, EngineError> {
        let hi = lo + count;
        if hi > MAX_BLOCK + 1 {
            return Err(EngineError::Corrupt(format!(
                "block {hi} is past the 32-bit blocks a leaf holds"
            )));
        }
        let whole = what.map(|w| Item {
            object,
            block: lo,
            count,
            what: w,
        });
        let mut freed = Vec::new();
        if self.root == 0 {
            if let Some(it) = whole {
                self.store_root_leaf(chunked(it, self.inline))?;
            }
            return Ok(freed);
        }
        let mut start = lo;
        while start < hi {
            if self.root == 0 {
                // Emptied by this edit's earlier leaves.
                if let Some(w) = &whole {
                    self.store_root_leaf(chunked(w.slice(start, hi), self.inline))?;
                }
                break;
            }
            let (path, leaf, next) = self.descend(Key {
                object,
                block: start,
            })?;
            // This leaf's part of the range ends at the next leaf's first key.
            let end = match next {
                Some(k) if k.object == object && k.block < hi => k.block.max(start + 1),
                Some(k) if k.object < object => unreachable!("descended past {k:?}"),
                _ => hi,
            };
            let mut items = self.read_leaf(leaf)?;
            let mut kept = Vec::with_capacity(items.len() + 2);
            // The new run goes where it sorts, so the leaf stays in
            // order with nothing sorted, and only its neighbours can
            // merge with it.
            let mut new = whole
                .as_ref()
                .map(|w| chunked(w.slice(start, end), self.inline));
            let mut at = None;
            let mut place = |kept: &mut Vec<Item>, new: &mut Option<Vec<Item>>| {
                if let Some(n) = new.take() {
                    at = Some((kept.len(), n.len()));
                    kept.extend(n);
                }
            };
            for it in items.drain(..) {
                if (it.object, it.block) >= (object, end) {
                    place(&mut kept, &mut new);
                }
                if it.object != object || it.end() <= start || it.block >= end {
                    kept.push(it);
                    continue;
                }
                if it.block < start {
                    kept.push(it.slice(it.block, start));
                }
                let (a, b) = (it.block.max(start), it.end().min(end));
                if let What::Mapped { physical, .. } = it.what {
                    freed.push((physical + a - it.block, b - a));
                }
                place(&mut kept, &mut new);
                if it.end() > end {
                    kept.push(it.slice(end, it.end()));
                }
            }
            place(&mut kept, &mut new);
            match at {
                Some((i, n)) => {
                    mapleaf::merge_around(&mut kept, i, n, mapleaf::item_cap(self.inline))
                }
                // Only removed: the runs either side may now meet.
                None => mapleaf::merge(&mut kept, mapleaf::item_cap(self.inline)),
            }
            debug_assert!(
                kept.windows(2)
                    .all(|w| (w[0].object, w[0].end()) <= (w[1].object, w[1].block)),
                "leaf items out of order"
            );
            self.store_leaf(&path, leaf, kept)?;
            start = end;
        }
        self.collapse()?;
        if !keep {
            for &(p, n) in &freed {
                self.used.set_bits(&mut self.cow, p, n, false)?;
            }
        }
        Ok(freed)
    }

    /// Writes `items` as the leaf at `leaf` under `path`: in place of it,
    /// as more leaves if they don't fit one, or removing it if empty.
    fn store_leaf(
        &mut self,
        path: &[Step],
        leaf: u64,
        items: Vec<Item>,
    ) -> Result<(), EngineError> {
        if items.is_empty() {
            self.cow.drop_page(leaf);
            return self.replace(path, Vec::new());
        }
        // Still one leaf, the common case: written where it was (or its
        // copy), the parent pointed at it if copied; no inner node coded
        // again. Its first key can't fall below its entry's.
        if let Some(buf) = self.leaf_page_if_fits(&items)? {
            let (pno, f) = self.cow.writable(leaf)?;
            self.cow.pool.page_mut(f).copy_from_slice(&buf);
            if pno != leaf {
                self.repoint(path, pno)?;
            }
            return Ok(());
        }
        let chunks = split(items, self.inline);
        let mut children = Vec::with_capacity(chunks.len());
        for (i, c) in chunks.iter().enumerate() {
            let pno = if i == 0 {
                self.cow.writable(leaf)?.0
            } else {
                self.cow.new_page()?.0
            };
            self.write_leaf(pno, c)?;
            children.push((
                Key {
                    object: c[0].object,
                    block: c[0].block,
                },
                pno,
                0,
            ));
        }
        self.replace(path, children)
    }

    fn store_root_leaf(&mut self, items: Vec<Item>) -> Result<(), EngineError> {
        let mut children = Vec::new();
        for c in split(items, self.inline) {
            let (pno, _) = self.cow.new_page()?;
            self.write_leaf(pno, &c)?;
            children.push((
                Key {
                    object: c[0].object,
                    block: c[0].block,
                },
                pno,
                0,
            ));
        }
        self.replace(&[], children)
    }

    /// `items` coded as a leaf page, if they fit one: planned once.
    fn leaf_page_if_fits(&mut self, items: &[Item]) -> Result<Option<Vec<u8>>, EngineError> {
        let mut buf = vec![0u8; PAGE];
        let generation = self.cow.generation;
        let inline = self.inline;
        let (crcs, cow) = (&self.crcs, &mut self.cow);
        let mut crc = |p: u64| table_crc(inline, crcs, cow, p);
        Ok(mapleaf::write_if_fits(&mut buf, generation, items, inline, &mut crc)?.then_some(buf))
    }

    fn write_leaf(&mut self, pno: u64, items: &[Item]) -> Result<(), EngineError> {
        let mut buf = vec![0u8; PAGE];
        let generation = self.cow.generation;
        {
            let inline = self.inline;
            let (crcs, cow) = (&self.crcs, &mut self.cow);
            let mut crc = |p: u64| table_crc(inline, crcs, cow, p);
            mapleaf::write(&mut buf, generation, items, inline, &mut crc)?;
        }
        let f = self.cow.read(pno)?;
        self.cow.pool.page_mut(f).copy_from_slice(&buf);
        Ok(())
    }

    /// Replaces the entry `path.last()` points at with `children` (none
    /// removes it), copying the path up to the root.
    /// Each child is (first key, page, checksum); a page written this
    /// interval has its checksum recorded when sealed ([`Self::seal_tree`]).
    fn replace(
        &mut self,
        path: &[Step],
        children: Vec<(Key, u64, u32)>,
    ) -> Result<(), EngineError> {
        let Some((step, up)) = path.split_last() else {
            match children.len() {
                0 => {
                    self.root = 0;
                    self.height = 0;
                }
                1 => {
                    self.root = children[0].1;
                    self.root_crc = Some(children[0].2);
                }
                _ => {
                    // A new root above the old one's pieces, as many levels
                    // as they need.
                    let mut level = self.height + 1;
                    let mut nodes = children;
                    while nodes.len() > 1 {
                        let mut up_nodes = Vec::new();
                        for chunk in nodes.chunks(inner::capacity(self.child_crcs)) {
                            let (pno, _) = self.cow.new_page()?;
                            self.write_inner(pno, level, chunk);
                            // Its checksum is recorded when it is sealed.
                            up_nodes.push((chunk[0].0, pno, 0));
                        }
                        nodes = up_nodes;
                        level += 1;
                    }
                    self.root = nodes[0].1;
                    self.height = level - 1;
                }
            }
            return Ok(());
        };
        let (pno, f) = self.cow.writable(step.pno)?;
        let pg = self.cow.pool.page(f);
        let h = page::parse(pg, pno)?;
        let crcs = self.child_crcs;
        let mut entries: Vec<(Key, u64, u32)> = (0..h.count as usize)
            .map(|i| {
                let (k, c) = inner::entry(pg, i, crcs);
                (k, c, if crcs { inner::crc(pg, i) } else { 0 })
            })
            .collect();
        let lower = entries[step.idx].0;
        let mut children = children;
        if let Some(first) = children.first_mut() {
            // The entry keeps its lower bound: keys below the first item
            // still lead here.
            first.0 = lower.min(first.0);
        }
        entries.splice(step.idx..=step.idx, children);
        if entries.is_empty() {
            self.cow.drop_page(pno);
            return self.replace(up, Vec::new());
        }
        // As many nodes as the entries need, each as full as the others:
        // one edit can bring more than two nodes' worth (a long run mapped
        // at once comes as many leaves).
        let cap = inner::capacity(crcs);
        let n = entries.len().div_ceil(cap);
        let per = entries.len().div_ceil(n);
        let parts: Vec<Vec<(Key, u64, u32)>> = entries.chunks(per).map(|c| c.to_vec()).collect();
        let mut out = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let p = if i == 0 { pno } else { self.cow.new_page()?.0 };
            self.write_inner(p, h.level, part);
            out.push((part[0].0, p, 0));
        }
        self.replace(up, out)
    }

    fn write_inner(&mut self, pno: u64, level: u8, entries: &[(Key, u64, u32)]) {
        let mut buf = vec![0u8; PAGE];
        inner::write(
            &mut buf,
            level,
            self.cow.generation,
            entries,
            self.child_crcs,
        );
        let f = self
            .cow
            .read(pno)
            .expect("a page written this interval is cached");
        self.cow.pool.page_mut(f).copy_from_slice(&buf);
    }

    /// Drops root levels with a single child.
    fn collapse(&mut self) -> Result<(), EngineError> {
        while self.height > 0 {
            let f = self.cow.read(self.root)?;
            let pg = self.cow.pool.page(f);
            let h = page::parse(pg, self.root)?;
            if h.count != 1 {
                break;
            }
            let child = inner::entry(pg, 0, self.child_crcs).1;
            if self.child_crcs {
                self.root_crc = Some(inner::crc(pg, 0));
            }
            self.cow.drop_page(self.root);
            self.root = child;
            self.height -= 1;
        }
        Ok(())
    }

    /// Writes every changed page and makes them durable, returning the
    /// root to record. Call [`MapTree::durable`] once it is recorded.
    pub fn checkpoint(&mut self) -> Result<Root, EngineError> {
        self.seal_tree();
        self.cow.checkpoint()?;
        Ok(self.root())
    }

    /// In a tree with child checksums (D452), seals the pages changed
    /// this interval from the leaves up, each parent recording its
    /// children's checksums before it is sealed itself, and the top
    /// page's kept for the root. Every changed page's parent changed too
    /// (copy-on-write), so the walk follows changed pages only; a page
    /// left as it was keeps the checksum its parent already records.
    fn seal_tree(&mut self) {
        // The bitmap's and the table's pages are in the same pool.
        self.used.seal(&mut self.cow);
        self.crcs.seal(&mut self.cow);
        if !self.child_crcs || self.root == 0 || !self.cow.is_fresh(self.root) {
            return;
        }
        self.root_crc = Some(self.seal_page(self.root, self.height));
    }

    fn seal_page(&mut self, pno: u64, level: u8) -> u32 {
        // Pages changed this interval are dirty, so cached until written.
        let cached = "a page written this interval is cached";
        if level > 0 {
            let f = self.cow.read(pno).expect(cached);
            let n = self.cow.pool.header(f).expect(cached).count as usize;
            for i in 0..n {
                let f = self.cow.read(pno).expect(cached);
                let child = inner::entry(self.cow.pool.page(f), i, true).1;
                if self.cow.is_fresh(child) {
                    let c = self.seal_page(child, level - 1);
                    let f = self.cow.read(pno).expect(cached);
                    inner::set_crc(self.cow.pool.page_mut(f), i, c);
                }
            }
        }
        let f = self.cow.read(pno).expect(cached);
        self.cow.pool.seal(f)
    }

    /// The root as it stands.
    pub fn root(&self) -> Root {
        Root {
            tree: self.root,
            height: self.height,
            crcs: self.crcs,
            used: self.used,
            generation: self.cow.generation,
            inline: self.inline,
            child_crcs: self.child_crcs,
            crc: self.root_crc,
        }
    }

    /// The last checkpoint's root is recorded: free what it replaced.
    /// Sets the page cache's size, in pages (D442).
    pub fn set_cache(&mut self, frames: usize) {
        self.cow.pool.set_capacity(frames);
    }

    /// Whether dirty pages call for a checkpoint (D442).
    pub fn pressure(&self) -> bool {
        self.cow.pressure()
    }

    /// The page cache's counters, and pages cached and dirty.
    pub fn cache(&self) -> (super::pool::PoolStats, usize, usize) {
        let (cached, dirty) = self.cow.pool.cached();
        (self.cow.pool.stats(), cached, dirty)
    }

    /// Ends a checkpoint interval without writing (D444): the root to
    /// record and the pages to write before it is.
    pub fn stage(&mut self) -> (Root, Vec<(u64, crate::WriteBuf)>) {
        self.seal_tree();
        let w = self.cow.stage();
        (self.root(), w)
    }

    /// The pages [`Self::stage`] gave out are written: evictable again.
    pub fn written(&mut self) {
        self.cow.written();
    }

    pub fn durable(&mut self) {
        self.cow.durable();
    }

    /// Pages replaced since the last durable checkpoint, which it still
    /// names: in use until [`MapTree::durable`] frees them.
    pub fn held_pages(&self) -> Vec<u64> {
        self.cow.held().collect()
    }

    /// Reads no index page from the device while `on` (D462).
    pub fn set_no_reads(&mut self, on: bool) {
        self.cow.pool.set_no_reads(on);
    }

    /// Whether any page was missed while reads were off (D462).
    pub fn has_misses(&self) -> bool {
        self.cow.pool.has_misses()
    }

    /// Pages missed while reads were off (D462).
    pub fn take_misses(&mut self) -> Vec<(u64, Option<u32>)> {
        self.cow.pool.take_misses()
    }

    /// Takes in a page read elsewhere ([`super::pool::Pool::insert_read`]).
    pub fn insert_read(
        &mut self,
        pno: u64,
        bytes: &[u8],
        want: Option<u32>,
    ) -> Result<bool, EngineError> {
        self.cow.pool.insert_read(pno, bytes, want)
    }

    /// Pages replaced or dropped since the last checkpoint (I536).
    pub fn retired_pages(&self) -> Vec<u64> {
        self.cow.retired_pages().to_vec()
    }

    /// Every page the tree and its checksum table use.
    pub fn pages(&mut self) -> Result<Vec<u64>, EngineError> {
        Ok(self.links()?.into_iter().map(|(p, _)| p).collect())
    }

    /// Every page the tree, its table and its bitmap use, each with the
    /// checksum its parent (or the root) records for it where links keep
    /// them (D452): what deep scrub checks each page on the device
    /// against. Inner pages are read, checked; leaves only named.
    pub fn links(&mut self) -> Result<Vec<(u64, Option<u32>)>, EngineError> {
        let mut out = Vec::new();
        let crcs = self.child_crcs;
        let mut stack = if self.root == 0 {
            Vec::new()
        } else {
            vec![(self.root, self.root_crc.filter(|_| crcs), self.height)]
        };
        while let Some((pno, want, level)) = stack.pop() {
            out.push((pno, want));
            if level == 0 {
                continue;
            }
            let p = self.cow.copy_sealed(pno, want)?;
            let h = page::parse(&p, pno)?;
            for i in 0..h.count as usize {
                let child = inner::entry(&p, i, crcs).1;
                stack.push((child, crcs.then(|| inner::crc(&p, i)), level - 1));
            }
        }
        self.crcs.links(&mut self.cow, &mut out)?;
        self.used.links(&mut self.cow, &mut out)?;
        Ok(out)
    }

    /// Page `pno` as it is on the device, checked against its own checksum
    /// and `want`, the one its parent records (D452): deep scrub's read,
    /// past the cache. A page changed since the last checkpoint isn't
    /// there yet, and passes.
    pub fn check_on_device(&mut self, pno: u64, want: Option<u32>) -> Result<(), EngineError> {
        self.cow.check_on_device(pno, want).map(|_| ())
    }

    /// Writes page `pno` back to its place from the cache, if the cache
    /// holds it as its parent names it (D453); whether it did.
    pub fn rewrite(&mut self, pno: u64, want: Option<u32>) -> Result<bool, EngineError> {
        self.cow.rewrite(pno, want)
    }
}

/// A mapped block's checksum from the table, for a leaf coding it where
/// its item doesn't carry it: never in a tree whose leaves carry them.
fn table_crc(inline: bool, crcs: &Radix, cow: &mut Cow, p: u64) -> Result<u32, EngineError> {
    if inline {
        return Err(EngineError::Corrupt(format!(
            "block {p}: a run without its checksums in a tree whose leaves carry them"
        )));
    }
    crcs.get(cow, p)
}

/// A run cut so each piece's count fits an entry ([`mapleaf::item_cap`]).
fn chunked(it: Item, inline: bool) -> Vec<Item> {
    let cap = mapleaf::item_cap(inline);
    let mut out = Vec::new();
    let mut at = it.block;
    while at < it.end() {
        let to = (at + cap).min(it.end());
        out.push(it.slice(at, to));
        at = to;
    }
    out
}

/// Items cut into leaves that each fit, about evenly by bytes.
fn split(items: Vec<Item>, inline: bool) -> Vec<Vec<Item>> {
    if mapleaf::fits(&items, inline) {
        return vec![items];
    }
    let total = mapleaf::size(&items, inline);
    let parts = total.div_ceil(super::page::PAYLOAD * 3 / 4).max(2);
    let target = total / parts;
    let mut out: Vec<Vec<Item>> = Vec::new();
    let mut cur: Vec<Item> = Vec::new();
    for it in items {
        cur.push(it);
        if mapleaf::size(&cur, inline) >= target {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    // A part may still be over a leaf (packed stretches cut unevenly):
    // halve it until each fits.
    let mut fitted = Vec::new();
    for p in out {
        let mut queue = vec![p];
        while let Some(p) = queue.pop() {
            if mapleaf::fits(&p, inline) || p.len() == 1 {
                fitted.push(p);
            } else {
                let half = p.len() / 2;
                let (a, b) = p.split_at(half);
                queue.push(b.to_vec());
                queue.push(a.to_vec());
            }
        }
    }
    fitted
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemDev;
    use std::cell::RefCell;
    use std::collections::{BTreeMap, BTreeSet};
    use std::rc::Rc;

    const PAGES: std::ops::Range<u64> = 16..6000;

    struct Alloc(Rc<RefCell<BTreeSet<u64>>>);

    impl PageAlloc for Alloc {
        fn alloc(&mut self) -> Result<u64, EngineError> {
            self.0
                .borrow_mut()
                .pop_first()
                .ok_or_else(|| EngineError::Io(std::io::Error::other("out of pages")))
        }
        fn free(&mut self, pno: u64) {
            assert!(self.0.borrow_mut().insert(pno), "page {pno} freed twice");
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum M {
        Mapped(u64, u32),
        Zero,
        /// Content (one of a few, all of domain 9), place in the unit, CRC.
        Ref(u8, u8, u32),
    }

    fn ref_loc(content: u8, offset: u8, crc: u32) -> Loc {
        Loc::Ref(Box::new(Reference {
            domain: 9,
            content: [content; 32],
            offset,
            crcs: mapleaf::Crcs::One(crc),
        }))
    }

    type Model = BTreeMap<(u64, u64), M>;

    fn rng(seed: u64) -> impl FnMut(u64) -> u64 {
        let mut x = seed;
        move |m| {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1442695040888963407);
            (x >> 33) % m
        }
    }

    /// The model's view of one object, from the tree.
    fn object_of(t: &mut MapTree, object: u64) -> Model {
        let mut out = Model::new();
        for it in t.items(object).unwrap() {
            for b in it.block..it.end() {
                let m = match t.lookup(object, b).unwrap() {
                    Loc::Mapped { physical, crc } => M::Mapped(physical, crc),
                    Loc::Zeros => M::Zero,
                    Loc::Ref(r) => M::Ref(r.content[0], r.offset, r.crcs[0]),
                    Loc::Hole => panic!("an item's block {b} reads as a hole"),
                };
                out.insert((object, b), m);
            }
        }
        out
    }

    fn check_all(t: &mut MapTree, model: &Model, objects: u64, what: &str) {
        for o in 0..objects {
            let want: Model = model
                .range((o, 0)..(o + 1, 0))
                .map(|(k, v)| (*k, *v))
                .collect();
            assert_eq!(object_of(t, o), want, "{what}: object {o}");
        }
    }

    fn reachable(dev: &Arc<dyn BlockDev>, root: Root) -> BTreeSet<u64> {
        let scratch = Rc::new(RefCell::new(BTreeSet::new()));
        let mut t = MapTree::open(dev.clone(), 7, Box::new(Alloc(scratch)), 4096, root);
        t.pages().unwrap().into_iter().collect()
    }

    /// Random maps, zeros and unmaps over a few objects, with checkpoints,
    /// crashes after them, and crashes during them (pages written but the
    /// root never recorded), against a model of every block.
    #[test]
    fn the_tree_matches_a_model_across_crashes() {
        // `HS_TREE_SEEDS` runs more, for a longer check.
        let seeds: u64 = std::env::var("HS_TREE_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);
        for seed in 1..=seeds {
            run(seed, 6000, false, false);
        }
    }

    /// The same with every checksum in the leaves (format 5, D449): no
    /// table page is ever written.
    #[test]
    fn a_tree_with_checksums_in_its_leaves_matches_a_model_across_crashes() {
        let seeds: u64 = std::env::var("HS_TREE_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);
        for seed in 1..=seeds {
            run(seed, 6000, true, false);
        }
    }

    /// The same with child checksums in the inner nodes (D452): every
    /// page read back after a crash is the one its parent sealed.
    #[test]
    fn a_tree_with_child_checksums_matches_a_model_across_crashes() {
        let seeds: u64 = std::env::var("HS_TREE_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);
        for seed in 1..=seeds {
            run(seed, 6000, true, true);
        }
    }

    /// A leaf whose last write was lost leaves an older leaf in its place,
    /// sealed for that place, so it passes its own checksum. Without child
    /// checksums the tree reads its stale mapping as current; with them
    /// the read is refused as damage (D452).
    #[test]
    fn a_stale_leaf_in_its_place_is_refused_with_child_checksums() {
        for child_crcs in [false, true] {
            let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
            let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
            let open = |root: Root| {
                MapTree::open(dev.clone(), 7, Box::new(Alloc(free.clone())), 4096, root)
            };
            let mut t = open(Root {
                crcs: Radix::new(1 << 24),
                used: Radix::bitmap(1 << 24, child_crcs),
                inline: true,
                child_crcs,
                ..Default::default()
            });
            // Enough scattered blocks for inner nodes above the leaves.
            let n = 20_000u64;
            for b in 0..n {
                t.map(5, b, 1_000_000 + (b * 7919) % 5_000_000, &[b as u32])
                    .unwrap();
            }
            assert!(t.root().height >= 1);
            t.checkpoint().unwrap();
            t.durable();
            // Every page as this checkpoint left it.
            let image = |dev: &Arc<dyn BlockDev>, pno: u64| {
                let mut b = vec![0u8; PAGE];
                dev.read(pno * PAGE as u64, &mut b).unwrap();
                b
            };
            let mut old = BTreeMap::new();
            for pno in t.pages().unwrap() {
                old.insert(pno, image(&dev, pno));
            }
            // Rewrite block 7's checksum until its leaf lands on a page
            // that held a leaf before: the copy-on-write reuses freed pages.
            let mut crc = 0xdead_0000u32;
            let leaf = loop {
                crc += 1;
                t.map(5, 7, 1_000_000 + 7 * 7919, &[crc]).unwrap();
                let root = t.checkpoint().unwrap();
                t.durable();
                let (_, leaf, _) = t
                    .descend(Key {
                        object: 5,
                        block: 7,
                    })
                    .unwrap();
                let was = old.get(&leaf).map(|p| page::parse(p, leaf).unwrap().kind);
                if was == Some(Kind::MapLeaf) {
                    break (leaf, root);
                }
                assert!(crc < 0xdead_0100, "no leaf page reused");
            };
            let (pno, root) = leaf;
            // The new leaf's write is lost: the old leaf is still there.
            dev.write(pno * PAGE as u64, &old[&pno]).unwrap();
            drop(t);
            let mut t = open(root);
            let r = t.lookup(5, 7);
            if child_crcs {
                assert!(
                    matches!(&r, Err(EngineError::Corrupt(m)) if m.contains("not the page its parent names")),
                    "{r:?}"
                );
            } else {
                // Read as current: a mapping from another leaf, or block
                // 7's checksum before the rewrites.
                assert_ne!(
                    r.unwrap(),
                    Loc::Mapped {
                        physical: 1_000_000 + 7 * 7919,
                        crc
                    },
                    "the stale leaf reads as if it were current"
                );
            }
        }
    }

    fn run(seed: u64, steps: usize, inline: bool, child_crcs: bool) {
        let mut r = rng(seed);
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
        let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
        let mut t = MapTree::open(
            dev.clone(),
            7,
            Box::new(Alloc(free.clone())),
            4096,
            Root {
                crcs: Radix::new(1 << 20),
                used: Radix::bitmap(1 << 20, child_crcs),
                inline,
                child_crcs,
                ..Default::default()
            },
        );
        let (objects, span) = (4u64, 700u64);
        let mut model = Model::new();
        let mut durable = (Root::default(), Model::new());
        durable.0 = t.root();
        let mut next_phys = 1000u64;
        let (mut crashes, mut torn, mut checkpoints) = (0, 0, 0);
        for step in 0..steps {
            let o = r(objects);
            let lb = r(span);
            let n = if r(10) == 0 { 1 + r(300) } else { 1 + r(24) };
            // What the model drops from [lb, lb + n).
            let dropped: BTreeSet<u64> = model
                .range((o, lb)..(o, lb + n))
                .filter_map(|(_, m)| match m {
                    M::Mapped(p, _) => Some(*p),
                    _ => None,
                })
                .collect();
            let freed = match r(12) {
                0..=5 => {
                    let crcs: Vec<u32> = (0..n).map(|_| r(1 << 32) as u32).collect();
                    let f = t.map(o, lb, next_phys, &crcs).unwrap();
                    for k in 0..n {
                        model.insert((o, lb + k), M::Mapped(next_phys + k, crcs[k as usize]));
                    }
                    next_phys += n;
                    f
                }
                10 | 11 => {
                    // A reference over part of a unit, where it fits.
                    let off = r(16);
                    let n = n.min(16 - off);
                    let dropped: BTreeSet<u64> = model
                        .range((o, lb)..(o, lb + n))
                        .filter_map(|(_, m)| match m {
                            M::Mapped(p, _) => Some(*p),
                            _ => None,
                        })
                        .collect();
                    let content = r(3) as u8;
                    let crcs: Vec<u32> = (0..n).map(|_| r(1 << 32) as u32).collect();
                    let f = t
                        .refer(
                            o,
                            lb,
                            Reference {
                                domain: 9,
                                content: [content; 32],
                                offset: off as u8,
                                crcs: mapleaf::Crcs::from_slice(&crcs),
                            },
                        )
                        .unwrap();
                    for k in 0..n {
                        model.insert(
                            (o, lb + k),
                            M::Ref(content, (off + k) as u8, crcs[k as usize]),
                        );
                    }
                    let got: BTreeSet<u64> = f.iter().flat_map(|&(p, c)| p..p + c).collect();
                    assert_eq!(got, dropped, "seed {seed} step {step}: a reference frees");
                    continue;
                }
                6 | 7 => {
                    let f = t.zero(o, lb, n).unwrap();
                    for k in 0..n {
                        model.insert((o, lb + k), M::Zero);
                    }
                    f
                }
                _ => {
                    let f = t.unmap(o, lb, n).unwrap();
                    for k in 0..n {
                        model.remove(&(o, lb + k));
                    }
                    f
                }
            };
            let got: BTreeSet<u64> = freed.iter().flat_map(|&(p, c)| p..p + c).collect();
            assert_eq!(got, dropped, "seed {seed} step {step}: extents freed");
            for _ in 0..3 {
                let (o, b) = (r(objects), r(span + 50));
                let want = match model.get(&(o, b)) {
                    None => Loc::Hole,
                    Some(M::Zero) => Loc::Zeros,
                    Some(M::Ref(c, off, crc)) => ref_loc(*c, *off, *crc),
                    Some(M::Mapped(p, c)) => Loc::Mapped {
                        physical: *p,
                        crc: *c,
                    },
                };
                assert_eq!(
                    t.lookup(o, b).unwrap(),
                    want,
                    "seed {seed} step {step}: ({o}, {b})"
                );
            }
            // A new checksum in place (a deferred write applied), and a
            // range located in one walk, against the model.
            {
                let (o, b) = (r(objects), r(span + 50));
                let c = r(1 << 32) as u32;
                let got = t.set_crc(o, b, c).unwrap();
                match model.get_mut(&(o, b)) {
                    Some(M::Mapped(p, crc)) => {
                        assert_eq!(got, Some(*p), "seed {seed} step {step}: set_crc ({o}, {b})");
                        *crc = c;
                    }
                    _ => assert_eq!(got, None, "seed {seed} step {step}: set_crc ({o}, {b})"),
                }
                let (o, lo) = (r(objects), r(span + 50));
                let hi = lo + 1 + r(300);
                let want: Vec<Loc> = (lo..hi)
                    .map(|b| match model.get(&(o, b)) {
                        None => Loc::Hole,
                        Some(M::Zero) => Loc::Zeros,
                        Some(M::Ref(c, off, crc)) => ref_loc(*c, *off, *crc),
                        Some(M::Mapped(p, c)) => Loc::Mapped {
                            physical: *p,
                            crc: *c,
                        },
                    })
                    .collect();
                let held = |m: Option<&M>| matches!(m, Some(M::Mapped(..) | M::Ref(..)));
                let all = (lo..hi).all(|b| held(model.get(&(o, b))));
                assert_eq!(
                    t.all_mapped(o, lo, hi).unwrap(),
                    all,
                    "seed {seed} step {step}: all_mapped ({o}, {lo}..{hi})"
                );
                let short = lo + 1 + r(4);
                let all = (lo..short).all(|b| held(model.get(&(o, b))));
                assert_eq!(
                    t.all_mapped(o, lo, short).unwrap(),
                    all,
                    "seed {seed} step {step}"
                );
                let got = t.locate(o, lo, hi).unwrap();
                if let Some(i) = (0..want.len()).find(|&i| got.get(i) != Some(&want[i])) {
                    panic!(
                        "seed {seed} step {step}: locate ({o}, {lo}..{hi}) at block {}: {:?}, the model {:?} ({} against {} blocks)",
                        lo + i as u64,
                        got.get(i),
                        want[i],
                        got.len(),
                        want.len()
                    );
                }
            }
            match r(200) {
                0..=3 => {
                    let root = t.checkpoint().unwrap();
                    durable = (root, model.clone());
                    t.durable();
                    checkpoints += 1;
                    // The bitmap holds exactly the blocks mapped (D412).
                    let bits: BTreeSet<u64> = t
                        .used_runs()
                        .unwrap()
                        .into_iter()
                        .flat_map(|(p, n)| p..p + n)
                        .collect();
                    let mapped: BTreeSet<u64> = model
                        .values()
                        .filter_map(|m| match m {
                            M::Mapped(p, _) => Some(*p),
                            _ => None,
                        })
                        .collect();
                    assert_eq!(bits, mapped, "seed {seed} step {step}: the bitmap");
                    // Every page is in use by the tree or free, never both.
                    let used: BTreeSet<u64> = t.pages().unwrap().into_iter().collect();
                    let f = free.borrow();
                    assert!(
                        used.is_disjoint(&f),
                        "seed {seed} step {step}: a page in use is free"
                    );
                    assert_eq!(
                        used.len() + f.len(),
                        PAGES.count(),
                        "seed {seed} step {step}: pages leaked"
                    );
                }
                4 | 5 => {
                    // A crash, or one during a checkpoint whose root was
                    // never recorded: the last recorded root reads whole.
                    if r(2) == 0 {
                        t.checkpoint().unwrap();
                        torn += 1;
                    }
                    drop(t);
                    let used = reachable(&dev, durable.0);
                    *free.borrow_mut() = PAGES.filter(|p| !used.contains(p)).collect();
                    t = MapTree::open(
                        dev.clone(),
                        7,
                        Box::new(Alloc(free.clone())),
                        4096,
                        durable.0,
                    );
                    model = durable.1.clone();
                    check_all(
                        &mut t,
                        &model,
                        objects,
                        &format!("seed {seed} step {step} after a crash"),
                    );
                    crashes += 1;
                }
                _ => {}
            }
        }
        check_all(&mut t, &model, objects, &format!("seed {seed} at the end"));
        assert!(
            checkpoints > 50 && crashes > 30 && torn > 10,
            "{checkpoints} {crashes} {torn}"
        );
        if inline {
            assert_eq!(t.root().crcs.root, 0, "no checksum table page");
        }
    }

    /// Single-block writes over a fragmented object take the in-place
    /// path (packed entries and one-block ranges); what they free, the
    /// bitmap and a reopen agree with a model.
    #[test]
    fn single_block_rewrites_change_leaves_in_place() {
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
        let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
        let mut t = MapTree::create(dev.clone(), 7, Box::new(Alloc(free.clone())), 4096, 1 << 24);
        let mut r = rng(11);
        let n = 4000u64;
        let mut model: BTreeMap<u64, (u64, u32)> = BTreeMap::new();
        // Scattered single blocks (packed), and a few long runs.
        for b in 0..n {
            let p = 1_000_000 + (b * 7919) % 3_000_000;
            t.map(3, b, p, &[b as u32]).unwrap();
            model.insert(b, (p, b as u32));
        }
        let root = t.checkpoint().unwrap();
        t.durable();
        let _ = root;
        let before = IN_PLACE.load(std::sync::atomic::Ordering::Relaxed);
        let (mut next, mut low) = (5_000_000u64, 10u64);
        for step in 0..20_000u64 {
            let b = r(n);
            // Mostly within reach of the entry's base; now and then a
            // block below it, which takes the general path.
            let p = if r(8) == 0 {
                low += 1;
                low
            } else {
                next += 1;
                next
            };
            let c = r(1 << 32) as u32;
            let freed = t.map(3, b, p, &[c]).unwrap();
            let (old, _) = model.insert(b, (p, c)).unwrap();
            assert_eq!(freed, vec![(old, 1)], "step {step}: block {b}");
            if step % 997 == 0 {
                let root = t.checkpoint().unwrap();
                t.durable();
                drop(t);
                t = MapTree::open(dev.clone(), 7, Box::new(Alloc(free.clone())), 4096, root);
            }
        }
        let in_place = IN_PLACE.load(std::sync::atomic::Ordering::Relaxed) - before;
        assert!(in_place > 15_000, "{in_place} of 20,000 writes in place");
        for (&b, &(p, c)) in &model {
            assert_eq!(
                t.lookup(3, b).unwrap(),
                Loc::Mapped {
                    physical: p,
                    crc: c
                },
                "block {b}"
            );
        }
        assert_eq!(
            t.locate(3, 0, n).unwrap(),
            model
                .values()
                .map(|&(p, c)| Loc::Mapped {
                    physical: p,
                    crc: c
                })
                .collect::<Vec<_>>()
        );
        let bits: BTreeSet<u64> = t
            .used_runs()
            .unwrap()
            .into_iter()
            .flat_map(|(p, n)| p..p + n)
            .collect();
        assert_eq!(bits, model.values().map(|v| v.0).collect());
        // Every item written again the long way reads the same: the
        // table agrees with what the leaves carry.
        let items = t.items(3).unwrap();
        let blocks: u64 = items.iter().map(|i| i.count).sum();
        assert_eq!(blocks, n);
        t.zero(3, n, 1).unwrap();
        t.unmap(3, n, 1).unwrap();
        for (&b, &(p, c)) in model.iter().step_by(37) {
            t.unmap(3, b, 1).unwrap();
            t.map(3, b, p, &[c]).unwrap();
        }
        for (&b, &(p, c)) in &model {
            assert_eq!(
                t.lookup(3, b).unwrap(),
                Loc::Mapped {
                    physical: p,
                    crc: c
                },
                "block {b} after rewrites"
            );
        }
    }

    /// One edit that brings more than two inner nodes' worth of leaves (a
    /// long run mapped at once, as a conversion does) splits the node into
    /// as many as it needs, with child checksums (145 entries a node) and
    /// without (170).
    #[test]
    fn a_long_run_mapped_at_once_splits_an_inner_node_into_many() {
        for child_crcs in [false, true] {
            let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(40_000 * PAGE as u64));
            let free = Rc::new(RefCell::new((16..40_000).collect::<BTreeSet<u64>>()));
            let mut t = MapTree::open(
                dev.clone(),
                7,
                Box::new(Alloc(free.clone())),
                8192,
                Root {
                    crcs: Radix::new(1 << 26),
                    used: Radix::bitmap(1 << 26, child_crcs),
                    inline: true,
                    child_crcs,
                    ..Default::default()
                },
            );
            // An inner level first.
            for b in 0..2_000u64 {
                t.map(5, b, 1_000_000 + 7 * b, &[b as u32]).unwrap();
            }
            assert!(t.root().height >= 1);
            // 500,000 blocks in one run: about 1,000 ranges, 500 leaves, in
            // one edit.
            let n = 500_000u64;
            let crcs: Vec<u32> = (0..n as u32).collect();
            t.map(6, 0, 10_000_000, &crcs).unwrap();
            let root = t.checkpoint().unwrap();
            t.durable();
            drop(t);
            let scratch = Rc::new(RefCell::new(BTreeSet::new()));
            let mut t = MapTree::open(dev, 7, Box::new(Alloc(scratch)), 64, root);
            for b in (0..n).step_by(9_973).chain([n - 1]) {
                assert_eq!(
                    t.lookup(6, b).unwrap(),
                    Loc::Mapped {
                        physical: 10_000_000 + b,
                        crc: b as u32
                    },
                    "block {b}, child checksums {child_crcs}"
                );
            }
            assert_eq!(
                t.lookup(5, 1_999).unwrap(),
                Loc::Mapped {
                    physical: 1_000_000 + 7 * 1_999,
                    crc: 1_999
                }
            );
        }
    }

    #[test]
    fn a_large_object_splits_into_leaves_and_levels_and_reads_back() {
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
        let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
        let mut t = MapTree::create(dev.clone(), 7, Box::new(Alloc(free)), 8192, 1 << 24);
        // 60,000 single blocks scattered: packed leaves, then inner levels.
        let n = 60_000u64;
        for b in 0..n {
            t.map(5, b, 1_000_000 + (b * 7919) % 5_000_000, &[b as u32])
                .unwrap();
        }
        assert!(t.root().height >= 1, "{:?}", t.root());
        let root = t.checkpoint().unwrap();
        t.durable();
        let scratch = Rc::new(RefCell::new(BTreeSet::new()));
        let mut t2 = MapTree::open(dev, 7, Box::new(Alloc(scratch)), 8, root);
        for b in (0..n).step_by(997) {
            assert_eq!(
                t2.lookup(5, b).unwrap(),
                Loc::Mapped {
                    physical: 1_000_000 + (b * 7919) % 5_000_000,
                    crc: b as u32
                }
            );
        }
        assert!(t2.pool_stats().evictions > 0, "a small pool reads through");
    }
}
