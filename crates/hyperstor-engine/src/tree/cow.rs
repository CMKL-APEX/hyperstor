//! Copy-on-write over the buffer pool (D410; HS22 X1): a page that the
//! last durable checkpoint names is never changed in place. Changing it
//! copies it to a new page, which stays changeable in place until the
//! next checkpoint; the old page is freed only once a later checkpoint is
//! durable, so a crash at any point leaves the last one whole.

use super::page::PAGE;
use super::pool::{FrameId, Pool};
use crate::{BlockDev, EngineError};
use std::collections::HashSet;
use std::sync::Arc;

/// Where index pages come from: device blocks of the shard's data region
/// (X2 gives them out from the shard's allocator).
pub trait PageAlloc {
    fn alloc(&mut self) -> Result<u64, EngineError>;
    fn free(&mut self, pno: u64);
}

pub struct Cow {
    pub pool: Pool,
    dev: Arc<dyn BlockDev>,
    alloc: Box<dyn PageAlloc>,
    /// Pages written since the last checkpoint: changed in place.
    fresh: HashSet<u64>,
    /// Pages of the last durable checkpoint replaced since.
    retired: Vec<u64>,
    /// Pages a checkpoint retired, freed once it is durable.
    pending: Vec<u64>,
    /// The generation of the pages being written.
    pub generation: u32,
}

impl Cow {
    pub fn new(
        dev: Arc<dyn BlockDev>,
        seed: u32,
        alloc: Box<dyn PageAlloc>,
        frames: usize,
        generation: u32,
    ) -> Self {
        Self {
            pool: Pool::new(dev.clone(), seed, frames),
            dev,
            alloc,
            fresh: HashSet::new(),
            retired: Vec::new(),
            pending: Vec::new(),
            generation,
        }
    }

    /// The frame of page `pno`, to read.
    pub fn read(&mut self, pno: u64) -> Result<FrameId, EngineError> {
        self.pool.get(pno)
    }

    /// The frame of page `pno`, refused if read from the device and not
    /// sealed with `want` (D452, [`Pool::get_sealed`]).
    pub fn read_sealed(&mut self, pno: u64, want: Option<u32>) -> Result<FrameId, EngineError> {
        self.pool.get_sealed(pno, want)
    }

    /// Bytes of page `pno`, copied, refused if read from the device and
    /// not sealed with `want` (D452).
    pub fn copy_sealed(&mut self, pno: u64, want: Option<u32>) -> Result<Vec<u8>, EngineError> {
        let f = self.pool.get_sealed(pno, want)?;
        Ok(self.pool.page(f)[..PAGE].to_vec())
    }

    /// Page `pno` on the device checked against `want` (D452,
    /// [`Pool::check_on_device`]); a page written since the last
    /// checkpoint isn't there yet, and passes.
    pub fn check_on_device(
        &mut self,
        pno: u64,
        want: Option<u32>,
    ) -> Result<Option<crate::AlignedBuf>, EngineError> {
        if self.fresh.contains(&pno) {
            return Ok(None);
        }
        self.pool.check_on_device(pno, want)
    }

    /// Page `pno` written back to its place from the cache (D453,
    /// [`Pool::rewrite`]); whether it was.
    pub fn rewrite(&mut self, pno: u64, want: Option<u32>) -> Result<bool, EngineError> {
        if self.fresh.contains(&pno) {
            return Ok(false);
        }
        self.pool.rewrite(pno, want)
    }

    /// Whether page `pno` was written since the last checkpoint: changed,
    /// so sealed again at the next one.
    pub fn is_fresh(&self, pno: u64) -> bool {
        self.fresh.contains(&pno)
    }

    /// Page `pno` to change: itself if written since the last checkpoint,
    /// else a copy at a new page, `pno` retired. Returns the page to use.
    pub fn writable(&mut self, pno: u64) -> Result<(u64, FrameId), EngineError> {
        if self.fresh.contains(&pno) {
            let f = self.pool.get(pno)?;
            return Ok((pno, f));
        }
        let f = self.pool.get(pno)?;
        let copy = self.pool.page(f).to_vec();
        // The tree names the copy from now on; the old page is read again
        // only after a crash, from the device.
        self.pool.forget(pno);
        let (new, nf) = self.new_page()?;
        self.pool.page_mut(nf).copy_from_slice(&copy);
        self.retired.push(pno);
        Ok((new, nf))
    }

    /// A new, zeroed page.
    pub fn new_page(&mut self) -> Result<(u64, FrameId), EngineError> {
        let pno = self.alloc.alloc()?;
        let f = self.pool.create(pno)?;
        self.fresh.insert(pno);
        Ok((pno, f))
    }

    /// Page `pno` is no longer referenced: freed now if no checkpoint names
    /// it, else once the next one is durable.
    pub fn drop_page(&mut self, pno: u64) {
        self.pool.forget(pno);
        if self.fresh.remove(&pno) {
            self.alloc.free(pno);
        } else {
            self.retired.push(pno);
        }
    }

    /// Ends a checkpoint interval without writing (D444): returns the
    /// changed pages to write, which a commit round makes durable before
    /// the superblock that records the new roots; [`Cow::durable`] once it
    /// is.
    pub fn stage(&mut self) -> Vec<(u64, crate::WriteBuf)> {
        let w = self.pool.take_dirty();
        self.pending.append(&mut self.retired);
        self.fresh.clear();
        self.generation = self.generation.wrapping_add(1);
        w
    }

    /// The pages [`Cow::stage`] gave out are written.
    pub fn written(&mut self) {
        self.pool.written();
    }

    /// Writes every changed page and makes them durable. The caller then
    /// records the new roots durably and calls [`Cow::durable`].
    pub fn checkpoint(&mut self) -> Result<usize, EngineError> {
        let n = self.pool.flush()?;
        self.dev.flush()?;
        self.pending.append(&mut self.retired);
        self.fresh.clear();
        self.generation = self.generation.wrapping_add(1);
        Ok(n)
    }

    /// The checkpoint's roots are durable: free the pages it replaced.
    pub fn durable(&mut self) {
        for pno in self.pending.drain(..) {
            self.pool.forget(pno);
            self.alloc.free(pno);
        }
    }

    /// Whether the pool's dirty pages call for a checkpoint (D442).
    pub fn pressure(&self) -> bool {
        self.pool.pressure()
    }

    /// Pages replaced but not yet free: the last durable checkpoint (or
    /// one being made durable) still names them.
    pub fn held(&self) -> impl Iterator<Item = u64> + '_ {
        self.retired.iter().chain(&self.pending).copied()
    }

    /// Pages of the last durable checkpoint replaced or dropped since:
    /// what the next [`Cow::stage`] takes out of the tree's links (I536).
    pub fn retired_pages(&self) -> &[u64] {
        &self.retired
    }

    /// Bytes of a page, copied: for code that reads one page while
    /// changing another.
    pub fn copy_of(&mut self, pno: u64) -> Result<Vec<u8>, EngineError> {
        let f = self.pool.get(pno)?;
        Ok(self.pool.page(f)[..PAGE].to_vec())
    }
}
