//! Payload memory a device is told of once (HS6, an experiment): one
//! region, cut into buffers of a few sizes, that large [`AlignedBuf`]s
//! are taken from. A transport that registers the region can send from
//! such a buffer, and receive into one, without a copy of its own.
//!
//! Off unless `HS_PAYLOAD_ARENA_MB` says how large: then a quarter of it
//! goes to each size. A size with none free takes the next one up; with
//! none at all the buffer is the allocator's, as without the region.
//!
//! [`AlignedBuf`]: crate::AlignedBuf

use std::alloc::{Layout, alloc_zeroed};
use std::ptr::NonNull;
use std::sync::{Mutex, OnceLock};

/// The buffers' sizes.
pub const SIZES: [usize; 4] = [64 << 10, 256 << 10, 1 << 20, 4 << 20];
/// A buffer shorter than this is the allocator's.
pub const MIN: usize = 16 << 10;

struct Class {
    size: usize,
    /// Where its buffers start in the region, and how many they are.
    start: usize,
    count: usize,
    free: Mutex<Vec<u32>>,
}

struct Arena {
    base: usize,
    len: usize,
    classes: Vec<Class>,
}

static ARENA: OnceLock<Option<Arena>> = OnceLock::new();

fn arena() -> Option<&'static Arena> {
    ARENA
        .get_or_init(|| {
            let mb: usize = std::env::var("HS_PAYLOAD_ARENA_MB").ok()?.parse().ok()?;
            Arena::new(mb.checked_mul(1 << 20)?)
        })
        .as_ref()
}

impl Arena {
    fn new(len: usize) -> Option<Arena> {
        let share = len / SIZES.len() / SIZES[SIZES.len() - 1] * SIZES[SIZES.len() - 1];
        if share == 0 {
            return None;
        }
        let len = share * SIZES.len();
        let layout = Layout::from_size_align(len, 2 << 20).ok()?;
        // SAFETY: the layout has a non-zero size. The region is never
        // freed: it lives as long as the process.
        let base = unsafe { alloc_zeroed(layout) };
        if base.is_null() {
            return None;
        }
        let classes = SIZES
            .iter()
            .enumerate()
            .map(|(k, &size)| Class {
                size,
                start: k * share,
                count: share / size,
                free: Mutex::new((0..(share / size) as u32).rev().collect()),
            })
            .collect();
        Some(Arena {
            base: base as usize,
            len,
            classes,
        })
    }

    fn take(&self, len: usize) -> Option<NonNull<u8>> {
        for c in self.classes.iter().filter(|c| c.size >= len) {
            let got = c.free.lock().unwrap_or_else(|e| e.into_inner()).pop();
            if let Some(i) = got {
                return NonNull::new((self.base + c.start + i as usize * c.size) as *mut u8);
            }
        }
        None
    }

    fn give(&self, p: usize) {
        let at = p - self.base;
        let c = self
            .classes
            .iter()
            .rev()
            .find(|c| at >= c.start)
            .expect("the first size starts the region");
        let i = (at - c.start) / c.size;
        debug_assert!(i < c.count && (at - c.start).is_multiple_of(c.size));
        c.free
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(i as u32);
    }
}

/// The region, for a device to be told of: where it starts and how long
/// it is. None when off.
pub fn region() -> Option<(*mut u8, usize)> {
    arena().map(|a| (a.base as *mut u8, a.len))
}

/// Whether the `len` bytes at `p` are all in the region.
pub fn holds(p: *const u8, len: usize) -> bool {
    arena().is_some_and(|a| {
        let p = p as usize;
        p >= a.base && p.checked_add(len).is_some_and(|end| end <= a.base + a.len)
    })
}

/// Buffers free of each size.
pub fn spare() -> Vec<usize> {
    arena().map_or(Vec::new(), |a| {
        a.classes
            .iter()
            .map(|c| c.free.lock().unwrap_or_else(|e| e.into_inner()).len())
            .collect()
    })
}

/// A buffer of at least `len` bytes, block-aligned, its bytes whatever
/// they were. None when off, `len` is not one of its lengths, or none is
/// free.
pub(crate) fn take(len: usize) -> Option<NonNull<u8>> {
    if !(MIN..=SIZES[SIZES.len() - 1]).contains(&len) {
        return None;
    }
    arena()?.take(len)
}

/// Gives back what [`take`] returned.
pub(crate) fn give(p: NonNull<u8>) {
    if let Some(a) = arena() {
        a.give(p.as_ptr() as usize);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_comes_from_its_size_and_goes_back_to_it() {
        let a = Arena::new(64 << 20).unwrap();
        let counts: Vec<usize> = a.classes.iter().map(|c| c.count).collect();
        assert_eq!(counts, [256, 64, 16, 4]);
        let free = |a: &Arena| -> Vec<usize> {
            a.classes
                .iter()
                .map(|c| c.free.lock().unwrap().len())
                .collect()
        };
        for (k, len) in [(0, 16 << 10), (0, 64 << 10), (1, 65 << 10), (2, 1 << 20)] {
            let p = a.take(len).unwrap();
            let at = p.as_ptr() as usize;
            assert!(at.is_multiple_of(4096));
            assert!(at >= a.base && at + len <= a.base + a.len);
            let mut want = counts.clone();
            want[k] -= 1;
            assert_eq!(free(&a), want, "{len} bytes");
            a.give(at);
            assert_eq!(free(&a), counts, "{len} bytes");
        }
    }

    #[test]
    fn a_size_with_none_free_takes_the_next_and_the_last_gives_none() {
        let a = Arena::new(16 << 20).unwrap();
        // One buffer of the largest size, four of the one before.
        let mut got: Vec<usize> = (0..5)
            .map(|_| a.take(1 << 20).unwrap().as_ptr() as usize)
            .collect();
        assert!(a.take(1 << 20).is_none());
        assert!(a.take(4 << 20).is_none());
        assert!(a.take(64 << 10).is_some());
        got.sort_unstable();
        got.dedup();
        assert_eq!(got.len(), 5);
        for p in got {
            a.give(p);
        }
        assert!(a.take(4 << 20).is_some());
    }

    #[test]
    fn too_small_a_region_is_none() {
        assert!(Arena::new(8 << 20).is_none());
    }
}
