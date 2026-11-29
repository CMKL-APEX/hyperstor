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
use super::inner::{self, CAPACITY, Key};
use super::mapleaf::{self, Item, MAX_BLOCK, MAX_COUNT, What};
use super::page::{self, Kind, PAGE};
use super::radix::Radix;
use crate::{BlockDev, EngineError};
use std::sync::Arc;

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
}

/// Where a logical block is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Loc {
    Hole,
    Zeros,
    Mapped { physical: u64, crc: u32 },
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
                used: Radix::bitmap(blocks),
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
        }
    }

    pub fn pool_stats(&self) -> super::pool::PoolStats {
        self.cow.pool.stats()
    }

    /// The leaf for `key`, the inner steps above it, and the first key of
    /// the next leaf (the end of this leaf's interval), if any.
    fn descend(&mut self, key: Key) -> Result<(Vec<Step>, u64, Option<Key>), EngineError> {
        let mut path = Vec::with_capacity(self.height as usize);
        let mut pno = self.root;
        let mut hi = None;
        for level in (1..=self.height).rev() {
            let f = self.cow.read(pno)?;
            let pg = self.cow.pool.page(f);
            let h = page::parse(pg, pno)?;
            if h.kind != Kind::Inner || h.level != level || h.count == 0 {
                return Err(EngineError::Corrupt(format!(
                    "index page {pno}: a {:?} at level {} with {} entries where an inner node of level {level} belongs",
                    h.kind, h.level, h.count
                )));
            }
            let (idx, child) = inner::find(pg, h.count as usize, key);
            if idx + 1 < h.count as usize {
                hi = Some(inner::entry(pg, idx + 1).0);
            }
            path.push(Step { pno, idx });
            pno = child;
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
        mapleaf::read(pg, h.count, pno)
    }

    /// Where block `block` of object `object` is.
    pub fn lookup(&mut self, object: u64, block: u64) -> Result<Loc, EngineError> {
        if self.root == 0 {
            return Ok(Loc::Hole);
        }
        let (_, leaf, _) = self.descend(Key { object, block })?;
        let items = self.read_leaf(leaf)?;
        let i = items.partition_point(|x| (x.object, x.block) <= (object, block));
        let Some(it) = i.checked_sub(1).map(|i| &items[i]) else {
            return Ok(Loc::Hole);
        };
        if it.object != object || it.end() <= block {
            return Ok(Loc::Hole);
        }
        Ok(match &it.what {
            What::Zeros => Loc::Zeros,
            What::Mapped { physical, crcs } => {
                let off = block - it.block;
                let p = physical + off;
                let crc = match crcs {
                    Some(c) => c[off as usize],
                    None => self.crcs.get(&mut self.cow, p)?,
                };
                Loc::Mapped { physical: p, crc }
            }
        })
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
        self.crcs.set(&mut self.cow, physical, crcs)?;
        let freed = self.edit(
            object,
            block,
            crcs.len() as u64,
            Some(What::Mapped {
                physical,
                crcs: Some(crcs.to_vec()),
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
                self.store_root_leaf(chunked(it))?;
            }
            return Ok(freed);
        }
        let mut start = lo;
        while start < hi {
            if self.root == 0 {
                // Emptied by this edit's earlier leaves.
                if let Some(w) = &whole {
                    self.store_root_leaf(chunked(w.slice(start, hi)))?;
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
            for it in items.drain(..) {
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
                if it.end() > end {
                    kept.push(it.slice(end, it.end()));
                }
            }
            if let Some(w) = &whole {
                kept.extend(chunked(w.slice(start, end)));
            }
            kept.sort_by_key(|x| (x.object, x.block));
            mapleaf::merge(&mut kept);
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
        let chunks = split(items);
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
            ));
        }
        self.replace(path, children)
    }

    fn store_root_leaf(&mut self, items: Vec<Item>) -> Result<(), EngineError> {
        let mut children = Vec::new();
        for c in split(items) {
            let (pno, _) = self.cow.new_page()?;
            self.write_leaf(pno, &c)?;
            children.push((
                Key {
                    object: c[0].object,
                    block: c[0].block,
                },
                pno,
            ));
        }
        self.replace(&[], children)
    }

    fn write_leaf(&mut self, pno: u64, items: &[Item]) -> Result<(), EngineError> {
        let mut buf = vec![0u8; PAGE];
        let generation = self.cow.generation;
        {
            let (crcs, cow) = (&self.crcs, &mut self.cow);
            let mut crc = |p: u64| crcs.get(cow, p);
            mapleaf::write(&mut buf, generation, items, &mut crc)?;
        }
        let f = self.cow.read(pno)?;
        self.cow.pool.page_mut(f).copy_from_slice(&buf);
        Ok(())
    }

    /// Replaces the entry `path.last()` points at with `children` (none
    /// removes it), copying the path up to the root.
    fn replace(&mut self, path: &[Step], children: Vec<(Key, u64)>) -> Result<(), EngineError> {
        let Some((step, up)) = path.split_last() else {
            match children.len() {
                0 => {
                    self.root = 0;
                    self.height = 0;
                }
                1 => self.root = children[0].1,
                _ => {
                    // A new root above the old one's pieces, as many levels
                    // as they need.
                    let mut level = self.height + 1;
                    let mut nodes = children;
                    while nodes.len() > 1 {
                        let mut up_nodes = Vec::new();
                        for chunk in nodes.chunks(CAPACITY) {
                            let (pno, _) = self.cow.new_page()?;
                            self.write_inner(pno, level, chunk);
                            up_nodes.push((chunk[0].0, pno));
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
        let mut entries: Vec<(Key, u64)> =
            (0..h.count as usize).map(|i| inner::entry(pg, i)).collect();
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
        let parts: Vec<Vec<(Key, u64)>> = if entries.len() <= CAPACITY {
            vec![entries]
        } else {
            let half = entries.len().div_ceil(2);
            vec![entries[..half].to_vec(), entries[half..].to_vec()]
        };
        let mut out = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let p = if i == 0 { pno } else { self.cow.new_page()?.0 };
            self.write_inner(p, h.level, part);
            out.push((part[0].0, p));
        }
        self.replace(up, out)
    }

    fn write_inner(&mut self, pno: u64, level: u8, entries: &[(Key, u64)]) {
        let mut buf = vec![0u8; PAGE];
        inner::write(&mut buf, level, self.cow.generation, entries);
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
            let child = inner::entry(pg, 0).1;
            self.cow.drop_page(self.root);
            self.root = child;
            self.height -= 1;
        }
        Ok(())
    }

    /// Writes every changed page and makes them durable, returning the
    /// root to record. Call [`MapTree::durable`] once it is recorded.
    pub fn checkpoint(&mut self) -> Result<Root, EngineError> {
        self.cow.checkpoint()?;
        Ok(self.root())
    }

    /// The root as it stands.
    pub fn root(&self) -> Root {
        Root {
            tree: self.root,
            height: self.height,
            crcs: self.crcs,
            used: self.used,
            generation: self.cow.generation,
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
    pub fn stage(&mut self) -> (Root, Vec<(u64, crate::AlignedBuf)>) {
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

    /// Every page the tree and its checksum table use.
    pub fn pages(&mut self) -> Result<Vec<u64>, EngineError> {
        let mut out = Vec::new();
        let mut stack = if self.root == 0 {
            Vec::new()
        } else {
            vec![(self.root, self.height)]
        };
        while let Some((pno, level)) = stack.pop() {
            out.push(pno);
            if level == 0 {
                continue;
            }
            let p = self.cow.copy_of(pno)?;
            let h = page::parse(&p, pno)?;
            for i in 0..h.count as usize {
                stack.push((inner::entry(&p, i).1, level - 1));
            }
        }
        self.crcs.pages(&mut self.cow, &mut out)?;
        self.used.pages(&mut self.cow, &mut out)?;
        Ok(out)
    }
}

/// A run cut so each piece's count fits an entry.
fn chunked(it: Item) -> Vec<Item> {
    let mut out = Vec::new();
    let mut at = it.block;
    while at < it.end() {
        let to = (at + MAX_COUNT).min(it.end());
        out.push(it.slice(at, to));
        at = to;
    }
    out
}

/// Items cut into leaves that each fit, about evenly by bytes.
fn split(items: Vec<Item>) -> Vec<Vec<Item>> {
    if mapleaf::fits(&items) {
        return vec![items];
    }
    let total = mapleaf::size(&items);
    let parts = total.div_ceil(super::page::PAYLOAD * 3 / 4).max(2);
    let target = total / parts;
    let mut out: Vec<Vec<Item>> = Vec::new();
    let mut cur: Vec<Item> = Vec::new();
    for it in items {
        cur.push(it);
        if mapleaf::size(&cur) >= target {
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
            if mapleaf::fits(&p) || p.len() == 1 {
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
            run(seed, 6000);
        }
    }

    fn run(seed: u64, steps: usize) {
        let mut r = rng(seed);
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
        let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
        let mut t = MapTree::create(dev.clone(), 7, Box::new(Alloc(free.clone())), 4096, 1 << 20);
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
                    M::Zero => None,
                })
                .collect();
            let freed = match r(10) {
                0..=5 => {
                    let crcs: Vec<u32> = (0..n).map(|_| r(1 << 32) as u32).collect();
                    let f = t.map(o, lb, next_phys, &crcs).unwrap();
                    for k in 0..n {
                        model.insert((o, lb + k), M::Mapped(next_phys + k, crcs[k as usize]));
                    }
                    next_phys += n;
                    f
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
                            M::Zero => None,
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
