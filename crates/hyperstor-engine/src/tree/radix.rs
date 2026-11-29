//! A copy-on-write array of 32-bit slots indexed by physical block
//! (D434; HS22 X1): the shard's checksum table for blocks in range
//! entries (D409), and later the free-space bitmap's shape (D412).
//!
//! Leaves are [`Kind::Crcs`] pages of [`CRCS_PER_PAGE`] slots; above them a
//! fixed number of [`Kind::Radix`] levels of child page numbers, 510 a
//! page, 0 for none. A slot under no page reads 0.

use super::cow::Cow;
use super::page::{self, CRCS_PER_PAGE, HEADER, Header, Kind, PAYLOAD};
use crate::EngineError;

/// Children of a radix page.
pub const FANOUT: u64 = (PAYLOAD / 8) as u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Radix {
    /// The top page, 0 while every slot reads 0.
    pub root: u64,
    /// Radix levels above the leaves.
    pub levels: u8,
}

impl Radix {
    /// An empty array for `slots` slots.
    pub fn new(slots: u64) -> Self {
        let mut leaves = slots.div_ceil(CRCS_PER_PAGE as u64).max(1);
        let mut levels = 0;
        while leaves > 1 {
            leaves = leaves.div_ceil(FANOUT);
            levels += 1;
        }
        Radix { root: 0, levels }
    }

    fn digit(&self, leaf: u64, level: u8) -> usize {
        ((leaf / FANOUT.pow(level as u32 - 1)) % FANOUT) as usize
    }

    fn child(page: &[u8], i: usize) -> u64 {
        let at = HEADER + 8 * i;
        u64::from_le_bytes(page[at..at + 8].try_into().unwrap())
    }

    /// Slot `i`.
    pub fn get(&self, cow: &mut Cow, i: u64) -> Result<u32, EngineError> {
        let leaf = i / CRCS_PER_PAGE as u64;
        let mut pno = self.root;
        for level in (1..=self.levels).rev() {
            if pno == 0 {
                return Ok(0);
            }
            let f = cow.read(pno)?;
            pno = Self::child(cow.pool.page(f), self.digit(leaf, level));
        }
        if pno == 0 {
            return Ok(0);
        }
        let f = cow.read(pno)?;
        let at = HEADER + 4 * (i % CRCS_PER_PAGE as u64) as usize;
        Ok(u32::from_le_bytes(
            cow.pool.page(f)[at..at + 4].try_into().unwrap(),
        ))
    }

    /// Sets slots `first..` to `values`.
    pub fn set(&mut self, cow: &mut Cow, first: u64, values: &[u32]) -> Result<(), EngineError> {
        let mut i = 0;
        while i < values.len() {
            let at = first + i as u64;
            let leaf = at / CRCS_PER_PAGE as u64;
            let slot = (at % CRCS_PER_PAGE as u64) as usize;
            let n = (CRCS_PER_PAGE - slot).min(values.len() - i);
            self.root = self.set_at(cow, self.root, self.levels, leaf, slot, &values[i..i + n])?;
            i += n;
        }
        Ok(())
    }

    fn set_at(
        &self,
        cow: &mut Cow,
        pno: u64,
        level: u8,
        leaf: u64,
        slot: usize,
        values: &[u32],
    ) -> Result<u64, EngineError> {
        let generation = cow.generation;
        let pno = if pno == 0 {
            let (p, f) = cow.new_page()?;
            let kind = if level == 0 { Kind::Crcs } else { Kind::Radix };
            Header::new(kind, level, 0, generation).put(cow.pool.page_mut(f));
            p
        } else {
            cow.writable(pno)?.0
        };
        if level == 0 {
            let f = cow.read(pno)?;
            let pg = cow.pool.page_mut(f);
            for (k, v) in values.iter().enumerate() {
                let at = HEADER + 4 * (slot + k);
                pg[at..at + 4].copy_from_slice(&v.to_le_bytes());
            }
            pg[12..16].copy_from_slice(&generation.to_le_bytes());
            return Ok(pno);
        }
        let d = self.digit(leaf, level);
        let f = cow.read(pno)?;
        let child = Self::child(cow.pool.page(f), d);
        let child = self.set_at(cow, child, level - 1, leaf, slot, values)?;
        // A changed page stays in the pool until the checkpoint.
        let f = cow.read(pno)?;
        let pg = cow.pool.page_mut(f);
        let at = HEADER + 8 * d;
        pg[at..at + 8].copy_from_slice(&child.to_le_bytes());
        pg[12..16].copy_from_slice(&generation.to_le_bytes());
        Ok(pno)
    }

    /// Every page of the array.
    pub fn pages(&self, cow: &mut Cow, out: &mut Vec<u64>) -> Result<(), EngineError> {
        fn walk(cow: &mut Cow, pno: u64, level: u8, out: &mut Vec<u64>) -> Result<(), EngineError> {
            if pno == 0 {
                return Ok(());
            }
            out.push(pno);
            if level == 0 {
                return Ok(());
            }
            let p = cow.copy_of(pno)?;
            let h = page::parse(&p, pno)?;
            if h.kind != Kind::Radix || h.level != level {
                return Err(EngineError::Corrupt(format!(
                    "checksum table page {pno}: a {:?} at level {}, not radix level {level}",
                    h.kind, h.level
                )));
            }
            for i in 0..FANOUT as usize {
                walk(cow, Radix::child(&p, i), level - 1, out)?;
            }
            Ok(())
        }
        walk(cow, self.root, self.levels, out)
    }
}
