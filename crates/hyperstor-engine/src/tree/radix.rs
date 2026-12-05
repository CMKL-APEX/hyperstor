//! Copy-on-write arrays indexed by physical block (HS22): the shard's
//! checksum table for blocks in range entries (D409, D434), 32-bit slots
//! in [`Kind::Crcs`] leaves of [`CRCS_PER_PAGE`]; and its free-space
//! bitmap (D412), one bit a block in [`Kind::Bitmap`] leaves of
//! [`BITS_PER_PAGE`].
//!
//! Above the leaves, a fixed number of [`Kind::Radix`] levels of child
//! page numbers, 510 a page, 0 for none; with child checksums (D452), each
//! child's page number and the checksum it was sealed with, 340 a page.
//! A slot or bit under no page reads 0.

use super::cow::Cow;
use super::page::{self, BITS_PER_PAGE, CRCS_PER_PAGE, HEADER, Header, Kind, PAYLOAD};
use crate::EngineError;

/// Children of a radix page.
pub const FANOUT: u64 = fanout(false);

/// Children of a radix page, with child checksums or without.
pub const fn fanout(crcs: bool) -> u64 {
    (PAYLOAD / if crcs { 12 } else { 8 }) as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Radix {
    /// The top page, 0 while every slot reads 0.
    pub root: u64,
    /// Radix levels above the leaves.
    pub levels: u8,
    /// Whether each child's checksum is kept beside it (D452). Not encoded
    /// with the root; the shard's superblock says it.
    pub crcs: bool,
    /// The checksum the top page was sealed with, where known (D452).
    pub crc: Option<u32>,
}

impl Radix {
    /// An empty checksum table for `slots` blocks.
    pub fn new(slots: u64) -> Self {
        Self::with_leaves(slots.div_ceil(CRCS_PER_PAGE as u64), false)
    }

    /// An empty bitmap for `bits` blocks, its links with checksums when
    /// `crcs` (D452).
    pub fn bitmap(bits: u64, crcs: bool) -> Self {
        Self::with_leaves(bits.div_ceil(BITS_PER_PAGE as u64), crcs)
    }

    fn with_leaves(leaves: u64, crcs: bool) -> Self {
        let mut leaves = leaves.max(1);
        let mut levels = 0;
        while leaves > 1 {
            leaves = leaves.div_ceil(fanout(crcs));
            levels += 1;
        }
        Radix {
            root: 0,
            levels,
            crcs,
            crc: None,
        }
    }

    fn digit(&self, leaf: u64, level: u8) -> usize {
        let f = fanout(self.crcs);
        ((leaf / f.pow(level as u32 - 1)) % f) as usize
    }

    fn entry(&self) -> usize {
        if self.crcs { 12 } else { 8 }
    }

    fn child(&self, page: &[u8], i: usize) -> u64 {
        let at = HEADER + self.entry() * i;
        u64::from_le_bytes(page[at..at + 8].try_into().unwrap())
    }

    /// The checksum child `i` was sealed with, where the links keep them.
    fn child_crc(&self, page: &[u8], i: usize) -> Option<u32> {
        self.crcs.then(|| {
            let at = HEADER + 12 * i + 8;
            u32::from_le_bytes(page[at..at + 4].try_into().unwrap())
        })
    }

    /// The top page's checksum, to check it against where links keep them.
    fn want_root(&self) -> Option<u32> {
        self.crc.filter(|_| self.crcs)
    }

    /// The page of leaf `leaf`, if any, checked against its parent's
    /// record where links keep them.
    fn leaf_page(&self, cow: &mut Cow, leaf: u64) -> Result<Option<u64>, EngineError> {
        let mut pno = self.root;
        let mut want = self.want_root();
        for level in (1..=self.levels).rev() {
            if pno == 0 {
                return Ok(None);
            }
            let f = cow.read_sealed(pno, want)?;
            let pg = cow.pool.page(f);
            let d = self.digit(leaf, level);
            want = self.child_crc(pg, d);
            pno = self.child(pg, d);
        }
        if pno == 0 {
            return Ok(None);
        }
        cow.read_sealed(pno, want)?;
        Ok(Some(pno))
    }

    /// Checksum slot `i`.
    pub fn get(&self, cow: &mut Cow, i: u64) -> Result<u32, EngineError> {
        let Some(pno) = self.leaf_page(cow, i / CRCS_PER_PAGE as u64)? else {
            return Ok(0);
        };
        let f = cow.read(pno)?;
        let at = HEADER + 4 * (i % CRCS_PER_PAGE as u64) as usize;
        Ok(u32::from_le_bytes(
            cow.pool.page(f)[at..at + 4].try_into().unwrap(),
        ))
    }

    /// Checksum slots `[first, first + n)`, appended to `out`: one
    /// descent per table page, not per slot.
    pub fn get_run(
        &self,
        cow: &mut Cow,
        first: u64,
        n: u64,
        out: &mut Vec<u32>,
    ) -> Result<(), EngineError> {
        let per = CRCS_PER_PAGE as u64;
        let mut at = first;
        let end = first + n;
        while at < end {
            let leaf = at / per;
            let to = ((leaf + 1) * per).min(end);
            match self.leaf_page(cow, leaf)? {
                None => out.extend(std::iter::repeat_n(0, (to - at) as usize)),
                Some(pno) => {
                    let f = cow.read(pno)?;
                    let pg = cow.pool.page(f);
                    for i in at..to {
                        let o = HEADER + 4 * (i % per) as usize;
                        out.push(u32::from_le_bytes(pg[o..o + 4].try_into().unwrap()));
                    }
                }
            }
            at = to;
        }
        Ok(())
    }

    /// Sets checksum slots `first..` to `values`.
    pub fn set(&mut self, cow: &mut Cow, first: u64, values: &[u32]) -> Result<(), EngineError> {
        let mut i = 0;
        while i < values.len() {
            let at = first + i as u64;
            let leaf = at / CRCS_PER_PAGE as u64;
            let slot = (at % CRCS_PER_PAGE as u64) as usize;
            let n = (CRCS_PER_PAGE - slot).min(values.len() - i);
            let vals = &values[i..i + n];
            self.update(cow, leaf, Kind::Crcs, &mut |pg| {
                for (k, v) in vals.iter().enumerate() {
                    let at = HEADER + 4 * (slot + k);
                    pg[at..at + 4].copy_from_slice(&v.to_le_bytes());
                }
            })?;
            i += n;
        }
        Ok(())
    }

    /// Sets bits `[first, first + n)` to `on`.
    pub fn set_bits(
        &mut self,
        cow: &mut Cow,
        first: u64,
        n: u64,
        on: bool,
    ) -> Result<(), EngineError> {
        let per = BITS_PER_PAGE as u64;
        let mut at = first;
        let end = first + n;
        while at < end {
            let leaf = at / per;
            let from = (at % per) as usize;
            let to = ((leaf + 1) * per).min(end);
            let cnt = (to - at) as usize;
            self.update(cow, leaf, Kind::Bitmap, &mut |pg| {
                for b in from..from + cnt {
                    let byte = HEADER + b / 8;
                    if on {
                        pg[byte] |= 1 << (b % 8);
                    } else {
                        pg[byte] &= !(1 << (b % 8));
                    }
                }
            })?;
            at = to;
        }
        Ok(())
    }

    /// The runs of set bits, in order, as (first, count).
    pub fn bit_runs(&self, cow: &mut Cow) -> Result<Vec<(u64, u64)>, EngineError> {
        let mut leaves = Vec::new();
        self.walk(
            cow,
            self.root,
            self.want_root(),
            self.levels,
            0,
            &mut |leaf, pno, want| leaves.push((leaf, pno, want)),
        )?;
        let per = BITS_PER_PAGE as u64;
        let mut out: Vec<(u64, u64)> = Vec::new();
        for (leaf, pno, want) in leaves {
            let p = cow.copy_sealed(pno, want)?;
            for (i, &byte) in p[HEADER..].iter().enumerate() {
                if byte == 0 {
                    continue;
                }
                for bit in 0..8 {
                    if byte & (1 << bit) == 0 {
                        continue;
                    }
                    let x = leaf * per + (i * 8 + bit) as u64;
                    match out.last_mut() {
                        Some((s, n)) if *s + *n == x => *n += 1,
                        _ => out.push((x, 1)),
                    }
                }
            }
        }
        Ok(out)
    }

    /// Copies the path to leaf `leaf` (making pages as needed), then lets
    /// `f` change the leaf.
    fn update(
        &mut self,
        cow: &mut Cow,
        leaf: u64,
        kind: Kind,
        f: &mut dyn FnMut(&mut [u8]),
    ) -> Result<(), EngineError> {
        if self.root != 0 {
            cow.read_sealed(self.root, self.want_root())?;
        }
        self.root = self.update_at(cow, self.root, self.levels, leaf, kind, f)?;
        Ok(())
    }

    /// Where links keep checksums (D452), seals the pages changed since
    /// the last checkpoint from the leaves up, each parent recording its
    /// children's, and keeps the top page's: before the pool writes them.
    pub fn seal(&mut self, cow: &mut Cow) {
        if self.crcs && self.root != 0 && cow.is_fresh(self.root) {
            self.crc = Some(self.seal_at(cow, self.root, self.levels));
        }
    }

    fn seal_at(&self, cow: &mut Cow, pno: u64, level: u8) -> u32 {
        // Pages changed this interval are dirty, so cached until written.
        let cached = "a page written this interval is cached";
        if level > 0 {
            for i in 0..fanout(true) as usize {
                let f = cow.read(pno).expect(cached);
                let child = self.child(cow.pool.page(f), i);
                if child != 0 && cow.is_fresh(child) {
                    let c = self.seal_at(cow, child, level - 1);
                    let f = cow.read(pno).expect(cached);
                    let at = HEADER + 12 * i + 8;
                    cow.pool.page_mut(f)[at..at + 4].copy_from_slice(&c.to_le_bytes());
                }
            }
        }
        let f = cow.read(pno).expect(cached);
        cow.pool.seal(f)
    }

    fn update_at(
        &self,
        cow: &mut Cow,
        pno: u64,
        level: u8,
        leaf: u64,
        kind: Kind,
        f: &mut dyn FnMut(&mut [u8]),
    ) -> Result<u64, EngineError> {
        let generation = cow.generation;
        let pno = if pno == 0 {
            let (p, fr) = cow.new_page()?;
            let k = if level == 0 { kind } else { Kind::Radix };
            Header::new(k, level, 0, generation).put(cow.pool.page_mut(fr));
            p
        } else {
            cow.writable(pno)?.0
        };
        if level == 0 {
            let fr = cow.read(pno)?;
            let pg = cow.pool.page_mut(fr);
            f(pg);
            pg[12..16].copy_from_slice(&generation.to_le_bytes());
            return Ok(pno);
        }
        let d = self.digit(leaf, level);
        let fr = cow.read(pno)?;
        let (child, want) = (
            self.child(cow.pool.page(fr), d),
            self.child_crc(cow.pool.page(fr), d),
        );
        if child != 0 {
            // Checked before it is copied (D452).
            cow.read_sealed(child, want)?;
        }
        let child = self.update_at(cow, child, level - 1, leaf, kind, f)?;
        // A changed page stays in the pool until the checkpoint; its
        // checksum is recorded here when it is sealed.
        let fr = cow.read(pno)?;
        let pg = cow.pool.page_mut(fr);
        let at = HEADER + self.entry() * d;
        pg[at..at + 8].copy_from_slice(&child.to_le_bytes());
        pg[12..16].copy_from_slice(&generation.to_le_bytes());
        Ok(pno)
    }

    /// Calls `leaf(n, page)` for every leaf page, in order, reading only the
    /// radix pages above them.
    fn walk(
        &self,
        cow: &mut Cow,
        pno: u64,
        want: Option<u32>,
        level: u8,
        base: u64,
        leaf: &mut dyn FnMut(u64, u64, Option<u32>),
    ) -> Result<(), EngineError> {
        if pno == 0 {
            return Ok(());
        }
        if level == 0 {
            leaf(base, pno, want);
            return Ok(());
        }
        let p = cow.copy_sealed(pno, want)?;
        let h = page::parse(&p, pno)?;
        if h.kind != Kind::Radix || h.level != level {
            return Err(EngineError::Corrupt(format!(
                "radix page {pno}: a {:?} at level {}, not radix level {level}",
                h.kind, h.level
            )));
        }
        let span = fanout(self.crcs).pow(level as u32 - 1);
        for i in 0..fanout(self.crcs) as usize {
            self.walk(
                cow,
                self.child(&p, i),
                self.child_crc(&p, i),
                level - 1,
                base + i as u64 * span,
                leaf,
            )?;
        }
        Ok(())
    }

    /// Every page of the array: the radix pages, read, and the leaves,
    /// named but not read.
    pub fn pages(&self, cow: &mut Cow, out: &mut Vec<u64>) -> Result<(), EngineError> {
        let mut links = Vec::new();
        self.links(cow, &mut links)?;
        out.extend(links.into_iter().map(|(p, _)| p));
        Ok(())
    }

    /// Every page of the array with the checksum its parent (or the root)
    /// records for it, where links keep them (D452): what deep scrub
    /// checks each page against.
    pub fn links(
        &self,
        cow: &mut Cow,
        out: &mut Vec<(u64, Option<u32>)>,
    ) -> Result<(), EngineError> {
        self.walk_pages(cow, self.root, self.want_root(), self.levels, out)
    }

    fn walk_pages(
        &self,
        cow: &mut Cow,
        pno: u64,
        want: Option<u32>,
        level: u8,
        out: &mut Vec<(u64, Option<u32>)>,
    ) -> Result<(), EngineError> {
        if pno == 0 {
            return Ok(());
        }
        out.push((pno, want));
        if level == 0 {
            return Ok(());
        }
        let p = cow.copy_sealed(pno, want)?;
        let h = page::parse(&p, pno)?;
        if h.kind != Kind::Radix || h.level != level {
            return Err(EngineError::Corrupt(format!(
                "radix page {pno}: a {:?} at level {}, not radix level {level}",
                h.kind, h.level
            )));
        }
        for i in 0..fanout(self.crcs) as usize {
            self.walk_pages(
                cow,
                self.child(&p, i),
                self.child_crc(&p, i),
                level - 1,
                out,
            )?;
        }
        Ok(())
    }
}
