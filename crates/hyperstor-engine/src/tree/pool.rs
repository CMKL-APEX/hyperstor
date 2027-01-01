//! The buffer pool of the on-device index (08-engine.md §7.6, D411; HS22
//! X0): pages cached in frames found through a page table, page number to
//! frame, with no pointers swizzled into the pages.
//!
//! It runs on one reactor's thread, so it takes no locks. A frame is
//! evicted by the clock hand when unpinned and clean; dirty pages stay
//! until [`Pool::flush`] writes them, which a checkpoint does (D410). A
//! memory budget across a device's trees comes with X4.

use super::page::{self, Header, PAGE};
use crate::{AlignedBuf, BlockDev, EngineError, WriteBuf, work};
use hyperstor_codec::IoBuf;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

/// A multiplicative hash for page numbers: a page table lookup cost
/// 0.18–0.47 µs more than a swizzled pointer with it (02-benchmarks.md,
/// 2026-11-28, M6), against more with SipHash.
#[derive(Default)]
struct Mul(u64);

impl Hasher for Mul {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("page numbers only")
    }
    fn write_u64(&mut self, x: u64) {
        self.0 = x.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

/// A frame of the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FrameId(usize);

struct Frame {
    buf: AlignedBuf,
    pno: Option<u64>,
    dirty: bool,
    pins: u32,
    /// Set on each use; the clock hand clears it before evicting.
    used: bool,
    /// Taken by [`Pool::take_dirty`] and not yet known written: kept, so
    /// nothing reads the page back from the device before it is there.
    writing: bool,
    /// Sealed by [`Pool::seal`] since its last change: written as it is.
    sealed: bool,
}

/// Counters, for tests and gauges.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    pub hits: u64,
    pub reads: u64,
    /// Time spent reading them, in the caller's thread (#571).
    pub read_ns: u64,
    /// Pages read elsewhere and taken in ([`Pool::insert_read`], D462):
    /// not reads in the caller's thread.
    pub taken: u64,
    pub evictions: u64,
    pub writes: u64,
    /// Frames taken past the pool's size because none could be evicted.
    pub overflows: u64,
}

pub struct Pool {
    dev: Arc<dyn BlockDev>,
    seed: u32,
    frames: Vec<Frame>,
    table: HashMap<u64, usize, BuildHasherDefault<Mul>>,
    capacity: usize,
    hand: usize,
    stats: PoolStats,
    /// Frames holding a page changed since it was last written.
    dirty: usize,
    /// Frames holding no page: taken before the clock hand evicts. A scan
    /// for them on every miss cost a third of a reactor's time on the
    /// pilot, with 65,536 frames (I490).
    empty: Vec<usize>,
    /// When passing over inner pages last found nothing to evict (in
    /// evictions so far): all pages are then alike for [`INNER_RETRY`]
    /// more (I537).
    inner_failed_at: Option<u64>,
    /// No page is read from the device: a miss is noted in `misses` and
    /// answered [`EngineError::IndexMiss`] (D462, #571 R1).
    no_reads: bool,
    /// Pages missed while `no_reads`, with the checksum their parent
    /// records where it was known.
    misses: Vec<(u64, Option<u32>)>,
    /// The buffer [`Pool::take_dirty`] copies pages into, kept for the
    /// next checkpoint once the writes sliced from it are dropped: memory
    /// already touched copies a page in 0.18 µs, a new allocation took
    /// 5.9 µs a page in faults (D460, I532).
    staging: IoBuf,
}

/// Dirty pages past which a checkpoint is called for, whatever the pool's
/// size (D460): with the cache's half alone, a large cache let 80,000
/// pages build up, and the commit that staged them held its reactor for
/// half a second.
pub const DIRTY_CAP: usize = 8192;

/// Evictions after one that found only inner pages to take, before inner
/// pages are passed over again (I537).
const INNER_RETRY: u64 = 1024;

/// Whether a cached page is an inner page of a tree: an inner node of
/// either tree, or a radix page above checksum or bitmap pages. Its kind
/// is the header's third byte (`page::parse`).
fn is_inner(buf: &[u8]) -> bool {
    matches!(
        buf[2],
        k if k == page::Kind::Inner as u8 || k == page::Kind::SlottedInner as u8 || k == page::Kind::Radix as u8
    )
}

impl Pool {
    /// A pool of at most `capacity` frames over `dev`, for a tree whose
    /// pages are sealed with `seed` (page numbers are device blocks).
    pub fn new(dev: Arc<dyn BlockDev>, seed: u32, capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            dev,
            seed,
            frames: Vec::new(),
            table: HashMap::default(),
            capacity,
            hand: 0,
            stats: PoolStats::default(),
            dirty: 0,
            empty: Vec::new(),
            inner_failed_at: None,
            no_reads: false,
            misses: Vec::new(),
            staging: IoBuf::default(),
        }
    }

    /// Sets how many frames the pool may hold (HS22 X4, D442), dropping
    /// clean, unpinned pages until it holds no more, where it can.
    pub fn set_capacity(&mut self, frames: usize) {
        self.capacity = frames.max(16);
        if self.frames.len() <= self.capacity {
            return;
        }
        let mut kept = Vec::with_capacity(self.capacity);
        let mut over = self.frames.len() - self.capacity;
        for fr in std::mem::take(&mut self.frames) {
            if fr.pno.is_none() || (over > 0 && !fr.dirty && !fr.writing && fr.pins == 0) {
                if let Some(p) = fr.pno {
                    self.table.remove(&p);
                    self.stats.evictions += 1;
                }
                over = over.saturating_sub(1);
                continue;
            }
            kept.push(fr);
        }
        self.frames = kept;
        self.table = self
            .frames
            .iter()
            .enumerate()
            .filter_map(|(i, f)| f.pno.map(|p| (p, i)))
            .collect();
        self.empty.clear();
        self.hand = 0;
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Whether dirty pages fill half the pool, or number [`DIRTY_CAP`]:
    /// time to write them (a checkpoint), before nothing is left to evict,
    /// and while staging them stays short (D460).
    pub fn pressure(&self) -> bool {
        self.dirty * 2 >= self.capacity || self.dirty >= DIRTY_CAP
    }

    /// Pages dirty now.
    pub fn dirty(&self) -> usize {
        self.dirty
    }

    pub fn stats(&self) -> PoolStats {
        self.stats
    }

    /// Pages cached now, and dirty among them.
    pub fn cached(&self) -> (usize, usize) {
        (self.table.len(), self.dirty)
    }

    /// The frame holding page `pno`, read and checked if it isn't cached.
    pub fn get(&mut self, pno: u64) -> Result<FrameId, EngineError> {
        self.get_sealed(pno, None)
    }

    /// [`Pool::get`], and where the page is read from the device and
    /// `want` is given, refused unless it was sealed with that checksum:
    /// the one its parent recorded (D452). A page whose write was lost
    /// leaves an older page there, which passes its own checksum but not
    /// this. A cached page was checked when read, or is the tree's own.
    pub fn get_sealed(&mut self, pno: u64, want: Option<u32>) -> Result<FrameId, EngineError> {
        if let Some(&f) = self.table.get(&pno) {
            self.frames[f].used = true;
            self.stats.hits += 1;
            work::add(|w| &w.lookups, 1);
            return Ok(FrameId(f));
        }
        if self.no_reads {
            if !self.misses.iter().any(|m| m.0 == pno) {
                self.misses.push((pno, want));
            }
            return Err(EngineError::IndexMiss);
        }
        let f = self.free_frame()?;
        let began = std::time::Instant::now();
        let read = self
            .dev
            .read(pno * PAGE as u64, &mut self.frames[f].buf[..PAGE]);
        self.stats.read_ns += began.elapsed().as_nanos() as u64;
        let r = read
            .map_err(EngineError::from)
            .and_then(|()| page::check(&self.frames[f].buf[..PAGE], pno, self.seed).map(|_| ()))
            .and_then(|()| match want {
                Some(w) if page::sealed_with(&self.frames[f].buf[..PAGE]) != w => {
                    Err(EngineError::Corrupt(format!(
                        "index page {pno}: not the page its parent names (sealed {:08x}, named {w:08x})",
                        page::sealed_with(&self.frames[f].buf[..PAGE])
                    )))
                }
                _ => Ok(()),
            });
        if let Err(e) = r {
            self.empty.push(f);
            return Err(e);
        }
        self.stats.reads += 1;
        self.install(f, pno, false);
        Ok(FrameId(f))
    }

    /// Reads page `pno` from the device, past the cache, and checks it
    /// against its own checksum and `want`, the one its parent records
    /// (D452): deep scrub's read. A page changed and not yet written isn't
    /// on the device yet, and passes. Returns the page read, `None` for
    /// one not on the device yet.
    pub fn check_on_device(
        &mut self,
        pno: u64,
        want: Option<u32>,
    ) -> Result<Option<AlignedBuf>, EngineError> {
        if let Some(&f) = self.table.get(&pno) {
            let fr = &self.frames[f];
            if fr.dirty || fr.writing {
                return Ok(None);
            }
        }
        let mut buf = AlignedBuf::zeroed(PAGE);
        self.dev
            .read(pno * PAGE as u64, &mut buf[..PAGE])
            .map_err(EngineError::from)?;
        page::check(&buf[..PAGE], pno, self.seed)?;
        match want {
            Some(w) if page::sealed_with(&buf[..PAGE]) != w => Err(EngineError::Corrupt(format!(
                "index page {pno}: not the page its parent names (sealed {:08x}, named {w:08x})",
                page::sealed_with(&buf[..PAGE])
            ))),
            _ => Ok(Some(buf)),
        }
    }

    /// Writes page `pno` back to its place from the cache, where the cache
    /// holds it as last written or read and checked, sealed with `want`
    /// (D453): what deep scrub does for a page it found damaged on the
    /// device. The bytes are those its parent's record names, so the tree
    /// doesn't change. Returns whether it was written; not where the page
    /// isn't cached, or is changed and not yet written.
    pub fn rewrite(&mut self, pno: u64, want: Option<u32>) -> Result<bool, EngineError> {
        let Some(&f) = self.table.get(&pno) else {
            return Ok(false);
        };
        let fr = &self.frames[f];
        if fr.dirty || fr.writing {
            return Ok(false);
        }
        let pg = &fr.buf[..PAGE];
        if want.is_some_and(|w| page::sealed_with(pg) != w)
            || page::check(pg, pno, self.seed).is_err()
        {
            return Ok(false);
        }
        self.dev.write(pno * PAGE as u64, pg)?;
        self.dev.flush()?;
        Ok(true)
    }

    /// A new, zeroed page `pno`, dirty: a copy-on-write tree writes each
    /// changed page to a new place. `pno` must not be cached.
    pub fn create(&mut self, pno: u64) -> Result<FrameId, EngineError> {
        assert!(!self.table.contains_key(&pno), "page {pno} is cached");
        let f = self.free_frame()?;
        self.frames[f].buf[..PAGE].fill(0);
        self.install(f, pno, true);
        Ok(FrameId(f))
    }

    /// The page in frame `f`.
    pub fn page(&self, f: FrameId) -> &[u8] {
        &self.frames[f.0].buf[..PAGE]
    }

    /// The page in frame `f`, to change: it is dirty until flushed.
    pub fn page_mut(&mut self, f: FrameId) -> &mut [u8] {
        let fr = &mut self.frames[f.0];
        if !fr.dirty {
            self.dirty += 1;
        }
        fr.dirty = true;
        fr.used = true;
        fr.sealed = false;
        &mut fr.buf[..PAGE]
    }

    /// Seals the dirty page in frame `f` now and returns its checksum,
    /// for its parent to record (D452); it is written as sealed unless
    /// changed again.
    pub fn seal(&mut self, f: FrameId) -> u32 {
        let fr = &mut self.frames[f.0];
        assert!(fr.dirty, "only a changed page is sealed again");
        let c = page::seal(
            &mut fr.buf[..PAGE],
            fr.pno.expect("a frame in use"),
            self.seed,
        );
        fr.sealed = true;
        c
    }

    /// The header of the page in frame `f`, as written into it.
    pub fn header(&self, f: FrameId) -> Result<Header, EngineError> {
        let fr = &self.frames[f.0];
        page::parse(&fr.buf[..PAGE], fr.pno.expect("a frame in use"))
    }

    /// Keeps frame `f` from eviction until [`Pool::unpin`].
    pub fn pin(&mut self, f: FrameId) {
        self.frames[f.0].pins += 1;
    }

    pub fn unpin(&mut self, f: FrameId) {
        let fr = &mut self.frames[f.0];
        assert!(fr.pins > 0, "unpinned twice");
        fr.pins -= 1;
    }

    /// Forgets page `pno`, dirty or not: a page a checkpoint replaced, or
    /// one written since that the tree no longer needs.
    pub fn forget(&mut self, pno: u64) {
        if let Some(f) = self.table.remove(&pno) {
            let fr = &mut self.frames[f];
            assert_eq!(fr.pins, 0, "page {pno} is pinned");
            if fr.dirty {
                self.dirty -= 1;
            }
            fr.pno = None;
            fr.dirty = false;
            self.empty.push(f);
        }
    }

    /// Seals and writes every dirty page in one batch, and returns how
    /// many. Durability is the caller's: a checkpoint flushes the device
    /// before it names the new root.
    pub fn flush(&mut self) -> Result<usize, EngineError> {
        let seed = self.seed;
        let mut at = Vec::new();
        for (i, fr) in self.frames.iter_mut().enumerate() {
            if let (Some(pno), true) = (fr.pno, fr.dirty) {
                if !fr.sealed {
                    page::seal(&mut fr.buf[..PAGE], pno, seed);
                }
                at.push((i, pno));
            }
        }
        let writes: Vec<(u64, &[u8])> = at
            .iter()
            .map(|&(i, pno)| (pno * PAGE as u64, &self.frames[i].buf[..PAGE]))
            .collect();
        self.dev.write_batch(&writes)?;
        for &(i, _) in &at {
            self.frames[i].dirty = false;
        }
        self.dirty = 0;
        self.stats.writes += at.len() as u64;
        // Grown past its size while every frame was dirty: back to it.
        if self.frames.len() > self.capacity {
            self.set_capacity(self.capacity);
        }
        Ok(at.len())
    }

    /// Seals every dirty page and returns copies of them to write, by byte
    /// offset, marking them clean (HS22 X4b, D444): the caller writes them
    /// with a commit round, before anything reads the pool again. The
    /// copies are slices of one staging buffer, used again by the next
    /// call if nothing holds a slice of it any more (D460).
    pub fn take_dirty(&mut self) -> Vec<(u64, WriteBuf)> {
        let seed = self.seed;
        let mut at = Vec::new();
        for (i, fr) in self.frames.iter_mut().enumerate() {
            if let (Some(pno), true) = (fr.pno, fr.dirty) {
                if !fr.sealed {
                    page::seal(&mut fr.buf[..PAGE], pno, seed);
                }
                fr.dirty = false;
                fr.writing = true;
                at.push((pno, i));
            }
        }
        let need = at.len() * PAGE;
        if self.staging.len() < need || self.staging.get_mut().is_none() {
            // Room for this many and a quarter more, so a slightly larger
            // checkpoint next time needs no new buffer.
            let pages = at.len() + at.len() / 4;
            self.staging = IoBuf::from(AlignedBuf::zeroed(pages.max(1) * PAGE));
        }
        let buf = self
            .staging
            .get_mut()
            .expect("the staging buffer is ours alone");
        for (j, &(_, i)) in at.iter().enumerate() {
            buf[j * PAGE..(j + 1) * PAGE].copy_from_slice(&self.frames[i].buf[..PAGE]);
        }
        let out: Vec<(u64, WriteBuf)> = at
            .iter()
            .enumerate()
            .map(|(j, &(pno, _))| {
                (
                    pno * PAGE as u64,
                    WriteBuf::Shared(self.staging.slice(j * PAGE..(j + 1) * PAGE)),
                )
            })
            .collect();
        self.dirty = 0;
        self.stats.writes += out.len() as u64;
        work::add(|w| &w.staged, out.len() as u64);
        if self.frames.len() > self.capacity {
            self.set_capacity(self.capacity);
        }
        out
    }

    /// The pages [`Pool::take_dirty`] gave out are on the device: they may
    /// be evicted again.
    pub fn written(&mut self) {
        for fr in self.frames.iter_mut() {
            fr.writing = false;
        }
    }

    /// Reads no page from the device while `on`: a miss is noted and
    /// answered [`EngineError::IndexMiss`] (D462).
    pub fn set_no_reads(&mut self, on: bool) {
        self.no_reads = on;
    }

    /// Whether a page was missed since the last [`Pool::take_misses`].
    pub fn has_misses(&self) -> bool {
        !self.misses.is_empty()
    }

    /// The pages missed since the last call, with the checksums their
    /// parents record where known.
    pub fn take_misses(&mut self) -> Vec<(u64, Option<u32>)> {
        std::mem::take(&mut self.misses)
    }

    /// Takes in page `pno`, read from the device elsewhere (D462): checked
    /// against its own checksum and, where given, the one its parent
    /// records (D452), as a read here would be. Whether it was taken: a
    /// page already cached keeps the cached copy, which may be newer.
    pub fn insert_read(
        &mut self,
        pno: u64,
        bytes: &[u8],
        want: Option<u32>,
    ) -> Result<bool, EngineError> {
        if self.table.contains_key(&pno) {
            return Ok(false);
        }
        let page = bytes.get(..PAGE).ok_or(EngineError::Unaligned)?;
        page::check(page, pno, self.seed)?;
        if let Some(w) = want
            && page::sealed_with(page) != w
        {
            return Err(EngineError::Corrupt(format!(
                "index page {pno}: not the page its parent names (sealed {:08x}, named {w:08x})",
                page::sealed_with(page)
            )));
        }
        let f = self.free_frame()?;
        self.frames[f].buf[..PAGE].copy_from_slice(page);
        self.stats.taken += 1;
        work::add(|w| &w.taken, 1);
        self.install(f, pno, false);
        self.frames[f].sealed = true;
        Ok(true)
    }

    fn install(&mut self, f: usize, pno: u64, dirty: bool) {
        if dirty {
            self.dirty += 1;
        }
        let fr = &mut self.frames[f];
        fr.pno = Some(pno);
        fr.dirty = dirty;
        fr.used = true;
        fr.pins = 0;
        fr.writing = false;
        fr.sealed = false;
        self.table.insert(pno, f);
    }

    /// A frame to load into: an unused one, a new one under the capacity,
    /// or one the clock hand evicts. Fails when every frame is pinned or
    /// dirty: the caller must flush, or the pool is too small.
    fn free_frame(&mut self) -> Result<usize, EngineError> {
        while let Some(f) = self.empty.pop() {
            if self.frames.get(f).is_some_and(|fr| fr.pno.is_none()) {
                return Ok(f);
            }
        }
        if self.frames.len() < self.capacity {
            self.frames.push(Frame {
                buf: AlignedBuf::zeroed(PAGE),
                pno: None,
                dirty: false,
                pins: 0,
                used: false,
                writing: false,
                sealed: false,
            });
            return Ok(self.frames.len() - 1);
        }
        // Two turns: the first clears the use bits it passes. Inner pages
        // are passed over while a leaf can go (D442: inner nodes stay
        // resident, I537), unless that recently found none, as when the
        // cache can't hold even the inner pages: then all pages alike, so
        // a miss doesn't scan the whole pool every time.
        let spare_inner = self
            .inner_failed_at
            .is_none_or(|at| self.stats.evictions >= at + INNER_RETRY);
        let mut passed = 0;
        for spare in [spare_inner, false] {
            if !spare && spare_inner {
                self.inner_failed_at = Some(self.stats.evictions);
            }
            for _ in 0..2 * self.frames.len() {
                passed += 1;
                let f = self.hand;
                self.hand = (self.hand + 1) % self.frames.len();
                let fr = &mut self.frames[f];
                if fr.pins > 0 || fr.dirty || fr.writing {
                    continue;
                }
                if spare && is_inner(&fr.buf) {
                    continue;
                }
                if fr.used {
                    fr.used = false;
                    continue;
                }
                let pno = fr.pno.take().expect("every frame is in use here");
                self.table.remove(&pno);
                self.stats.evictions += 1;
                work::add(|w| &w.passed, passed);
                work::add(|w| &w.evicted, 1);
                return Ok(f);
            }
            if !spare {
                break;
            }
        }
        // Every frame pinned or dirty: go past the budget for now rather
        // than fail a change; the shard's next round sees the pressure and
        // checkpoints, and later evictions bring the pool back (D442).
        self.stats.overflows += 1;
        work::add(|w| &w.passed, passed);
        self.frames.push(Frame {
            buf: AlignedBuf::zeroed(PAGE),
            pno: None,
            dirty: false,
            pins: 0,
            used: false,
            writing: false,
            sealed: false,
        });
        Ok(self.frames.len() - 1)
    }
}

#[cfg(test)]
mod tests {
    use super::super::page::{HEADER, Kind};
    use super::*;
    use crate::MemDev;

    fn pool(capacity: usize) -> Pool {
        Pool::new(Arc::new(MemDev::new(256 * PAGE as u64)), 0x5a17, capacity)
    }

    fn fill(p: &mut Pool, f: FrameId, v: u8) {
        let pg = p.page_mut(f);
        Header::new(Kind::Crcs, 0, 0, 1).put(pg);
        pg[HEADER..].fill(v);
    }

    #[test]
    fn pages_written_come_back_after_eviction() {
        let mut p = pool(4);
        for pno in 10..20 {
            let f = p.create(pno).unwrap();
            fill(&mut p, f, pno as u8);
            if p.cached().1 == 4 {
                p.flush().unwrap();
            }
        }
        p.flush().unwrap();
        for pno in (10..20).rev() {
            let f = p.get(pno).unwrap();
            assert!(
                p.page(f)[HEADER..].iter().all(|&b| b == pno as u8),
                "page {pno}"
            );
        }
        let s = p.stats();
        assert!(s.evictions > 0 && s.reads > 0, "{s:?}");
    }

    #[test]
    fn dirty_and_pinned_pages_stay_and_a_full_pool_grows_past_its_size() {
        let mut p = pool(2);
        let a = p.create(1).unwrap();
        fill(&mut p, a, 1);
        let b = p.create(2).unwrap();
        fill(&mut p, b, 2);
        // Both dirty: nothing to evict, so the pool goes past its size.
        let c = p.create(3).unwrap();
        assert_eq!(p.stats().overflows, 1);
        p.forget(3);
        let _ = c;
        p.flush().unwrap();
        p.pin(a);
        // `b` is clean and unpinned: it goes.
        let c = p.create(3).unwrap();
        fill(&mut p, c, 3);
        assert!(p.page(a)[HEADER..].iter().all(|&x| x == 1));
        p.unpin(a);
    }

    #[test]
    fn a_damaged_page_is_refused_and_not_cached() {
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(64 * PAGE as u64));
        let mut p = Pool::new(dev.clone(), 1, 4);
        let f = p.create(5).unwrap();
        fill(&mut p, f, 9);
        p.flush().unwrap();
        p.forget(5);
        let mut blk = AlignedBuf::zeroed(PAGE);
        dev.read(5 * PAGE as u64, &mut blk[..PAGE]).unwrap();
        blk[2000] ^= 0x40;
        dev.write(5 * PAGE as u64, &blk[..PAGE]).unwrap();
        assert!(matches!(p.get(5), Err(EngineError::Corrupt(_))));
        assert_eq!(p.cached().0, 0);
        // Another tree's seed can't read it either.
        let mut other = Pool::new(dev, 2, 4);
        assert!(other.get(5).is_err());
    }

    /// D460: dirty pages are copied into one staging buffer, used again
    /// for the next checkpoint once nothing holds its slices, and a new
    /// one while they are still held; a pool past [`DIRTY_CAP`] dirty
    /// pages calls for a checkpoint whatever its size.
    #[test]
    fn staging_buffers_are_used_again_once_written() {
        let mut p = pool(64);
        let dirty = |p: &mut Pool, from: u64| {
            for pno in from..from + 3 {
                let f = p.create(pno).unwrap();
                fill(p, f, pno as u8);
            }
        };
        dirty(&mut p, 1);
        let w = p.take_dirty();
        assert_eq!(w.len(), 3);
        for (o, b) in &w {
            assert_eq!(b.len(), PAGE);
            assert_eq!(
                b[HEADER],
                (o / PAGE as u64) as u8,
                "each slice holds its page"
            );
            assert!(
                (b.as_ptr() as usize).is_multiple_of(crate::BLOCK),
                "aligned"
            );
        }
        let first = w[0].1.as_ptr();
        // Still held: the next checkpoint's pages go elsewhere.
        p.written();
        dirty(&mut p, 10);
        let held = p.take_dirty();
        assert_ne!(
            held[0].1.as_ptr(),
            first,
            "a held buffer isn't written over"
        );
        assert_eq!(w[0].1[HEADER], 1, "the held copy is unchanged");
        // Dropped: the buffer is used again.
        drop(w);
        let second = held[0].1.as_ptr();
        drop(held);
        p.written();
        dirty(&mut p, 20);
        let again = p.take_dirty();
        assert_eq!(again[0].1.as_ptr(), second, "used again");
        assert_eq!(again[2].1[HEADER], 22);
        // The cap: a large pool calls for a checkpoint at DIRTY_CAP pages.
        let mut big = Pool::new(
            Arc::new(MemDev::new((DIRTY_CAP as u64 + 8) * PAGE as u64)),
            1,
            4 * DIRTY_CAP,
        );
        for pno in 0..DIRTY_CAP as u64 - 1 {
            let f = big.create(pno).unwrap();
            fill(&mut big, f, 1);
        }
        assert!(!big.pressure());
        let f = big.create(DIRTY_CAP as u64).unwrap();
        fill(&mut big, f, 1);
        assert!(big.pressure(), "{} dirty", big.dirty());
    }

    /// I537: inner pages stay cached while leaves can be evicted, and a
    /// pool of nothing but inner pages still evicts them.
    /// #793: what a hold's log line says of the cache: one miss with every
    /// page in use passes them all, the next one only its own.
    #[test]
    fn a_thread_counts_the_pages_passed_to_evict_one() {
        let mut p = pool(16);
        let mut image = vec![0u8; 20 * PAGE];
        for n in 0..20u64 {
            let b = &mut image[n as usize * PAGE..][..PAGE];
            Header::new(Kind::MapLeaf, 0, 0, 1).put(b);
            page::seal(b, n, 0x5a17);
        }
        let at = |n: u64| &image[n as usize * PAGE..][..PAGE];
        let start = work::so_far();
        for n in 0..16 {
            p.insert_read(n, at(n), None).unwrap();
        }
        p.get(3).unwrap();
        let w = work::so_far().since(&start);
        assert_eq!((w.taken, w.lookups, w.evicted, w.passed), (16, 1, 0, 0));
        for passed in [17, 1] {
            let before = work::so_far();
            p.insert_read(
                16 + u64::from(passed == 1),
                at(16 + u64::from(passed == 1)),
                None,
            )
            .unwrap();
            let w = work::so_far().since(&before);
            assert_eq!((w.evicted, w.passed), (1, passed));
        }
    }

    #[test]
    fn inner_pages_stay_while_leaves_can_go() {
        let mut p = pool(4);
        let inner = |p: &mut Pool, pno: u64| {
            let f = p.create(pno).unwrap();
            Header::new(Kind::Inner, 1, 0, 1).put(p.page_mut(f));
        };
        inner(&mut p, 1);
        for pno in 2..5 {
            let f = p.create(pno).unwrap();
            fill(&mut p, f, pno as u8);
        }
        p.flush().unwrap();
        // Many leaves through a pool of four: the inner page stays.
        for round in 0..5 {
            for pno in 2..40 {
                if round == 0 && pno >= 5 {
                    let f = p.create(pno).unwrap();
                    fill(&mut p, f, pno as u8);
                    p.flush().unwrap();
                } else {
                    p.get(pno).unwrap();
                }
                assert!(p.table.contains_key(&1), "inner page kept, at leaf {pno}");
            }
        }
        // Nothing but inner pages: they are evicted like any other.
        let mut q = pool(2);
        for pno in 1..4 {
            inner(&mut q, pno);
            q.flush().unwrap();
        }
        assert_eq!(q.cached().0, 2);
        assert_eq!(q.stats().overflows, 0);
    }

    /// D444: pages handed out to be written with a round stay in the pool
    /// until they are known written: a page read back before then would be
    /// the old one.
    #[test]
    fn pages_being_written_are_not_evicted_until_written() {
        let mut p = pool(2);
        for pno in [1, 2] {
            let f = p.create(pno).unwrap();
            fill(&mut p, f, pno as u8);
        }
        let w = p.take_dirty();
        assert_eq!(w.len(), 2);
        assert_eq!(p.cached(), (2, 0));
        // Both being written: a new page goes past the pool's size.
        let f = p.create(3).unwrap();
        fill(&mut p, f, 3);
        assert_eq!(p.stats().overflows, 1);
        assert!(p.table.contains_key(&1) && p.table.contains_key(&2));
        // Written: evictable again.
        p.dev
            .write_batch(&w.iter().map(|(o, b)| (*o, &b[..])).collect::<Vec<_>>())
            .unwrap();
        p.written();
        p.flush().unwrap();
        let f = p.create(4).unwrap();
        fill(&mut p, f, 4);
        assert_eq!(p.stats().overflows, 1, "evicted, not grown");
        for pno in [1, 2] {
            let f = p.get(pno).unwrap();
            assert!(p.page(f)[HEADER..].iter().all(|&b| b == pno as u8));
        }
    }

    /// Random creates, reads, changes, forgets and flushes on a small pool,
    /// against a model of what each page holds and what the device holds.
    #[test]
    fn the_pool_matches_a_model() {
        let mut x = 0x9e37_79b9u64;
        let mut next = |m: u64| {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (x >> 33) % m
        };
        let mut p = pool(8);
        let mut now: HashMap<u64, u8> = HashMap::new();
        let mut on_dev: HashMap<u64, u8> = HashMap::new();
        // A pool of dirty pages only is flushed first, as a checkpoint
        // would be.
        fn room(p: &mut Pool, now: &HashMap<u64, u8>, on_dev: &mut HashMap<u64, u8>) {
            if p.cached().1 >= 8 {
                p.flush().unwrap();
                on_dev.extend(now.iter().map(|(&k, &v)| (k, v)));
            }
        }
        for step in 0..20_000u64 {
            let pno = 1 + next(40);
            let v = step as u8;
            match next(5) {
                0 if !now.contains_key(&pno) => {
                    room(&mut p, &now, &mut on_dev);
                    let f = p.create(pno).unwrap();
                    fill(&mut p, f, v);
                    now.insert(pno, v);
                }
                1 if now.contains_key(&pno) => {
                    if on_dev.get(&pno) != now.get(&pno) {
                        assert!(p.table.contains_key(&pno), "a dirty page left the pool");
                    }
                    room(&mut p, &now, &mut on_dev);
                    let f = p.get(pno).unwrap();
                    assert!(
                        p.page(f)[HEADER..].iter().all(|&b| b == now[&pno]),
                        "step {step}"
                    );
                }
                2 if now.contains_key(&pno) => {
                    room(&mut p, &now, &mut on_dev);
                    let f = p.get(pno).unwrap();
                    fill(&mut p, f, v);
                    now.insert(pno, v);
                }
                3 => {
                    p.flush().unwrap();
                    on_dev.extend(now.iter().map(|(&k, &v)| (k, v)));
                }
                4 if now.contains_key(&pno) => {
                    // Dropped unwritten changes leave what the device has.
                    p.forget(pno);
                    match on_dev.get(&pno) {
                        Some(&d) => now.insert(pno, d),
                        None => now.remove(&pno),
                    };
                }
                _ => {}
            }
        }
        p.flush().unwrap();
        for (pno, v) in &now {
            let f = p.get(*pno).unwrap();
            assert!(p.page(f)[HEADER..].iter().all(|b| b == v), "page {pno}");
        }
        assert!(p.stats().evictions > 100, "{:?}", p.stats());
        assert_eq!(
            p.dirty,
            p.frames
                .iter()
                .filter(|f| f.pno.is_some() && f.dirty)
                .count()
        );
    }
}
