//! The payload region: memory a device is told of once, that payloads
//! on their way to and from the wire are put in, so a transport that
//! registered it sends them from where they are and receives them where
//! they stay, with no copy of its own (HS6, 13-protocol.md §13.2).
//!
//! One region, cut into pieces of a few sizes, a quarter of it for each
//! size. Only buffers asked for by name come from it:
//! [`AlignedBuf::payload`] (a client's read, planned on a node) and
//! [`AlignedBuf::payload_for_receive`] (a payload a transport receives).
//! A buffer takes a piece of the smallest size it fits, and no other:
//! with none of that size free, or a length the region has no pieces
//! for, it is the allocator's, as without a region. So a small payload
//! never holds a large piece, and nothing that isn't a payload holds
//! any.
//!
//! Off unless `HS_PAYLOAD_ARENA_MB` says how large, in MiB ([`LEAST`] or
//! more; 0 is off, as unset is), or [`enable`] did before anything
//! asked. A value that is no such size is said on stderr, once, and
//! the process runs without a region.
//!
//! [`AlignedBuf::payload`]: crate::AlignedBuf::payload
//! [`AlignedBuf::payload_for_receive`]: crate::AlignedBuf::payload_for_receive

use std::alloc::{Layout, alloc_zeroed};
use std::ptr::NonNull;
use std::sync::{Mutex, OnceLock};

/// The pieces' sizes.
pub const SIZES: [usize; 4] = [64 << 10, 256 << 10, 1 << 20, 4 << 20];
/// A buffer shorter than this is the allocator's: a transport sends a
/// payload that small with its frame.
pub const MIN: usize = 16 << 10;
/// The least a region is: a piece of the largest size for each size.
pub const LEAST: usize = SIZES.len() * SIZES[SIZES.len() - 1];

struct Class {
    size: usize,
    /// Where its pieces start in the region, and how many they are.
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
            let said = std::env::var_os("HS_PAYLOAD_ARENA_MB")?;
            let why = match asked(&said.to_string_lossy()) {
                Ok(None) => return None,
                Ok(Some(len)) => match Arena::new(len) {
                    Some(a) => return Some(a),
                    None => format!("asks for {} MiB, which could not be allocated", len >> 20),
                },
                Err(why) => why,
            };
            // Not silent: the process runs, its payloads the allocator's
            // and copied by its transport, where a region was asked for.
            eprintln!(
                "hyperstor-codec: no payload region: HS_PAYLOAD_ARENA_MB {why}; \
                 payloads are copied as without one"
            );
            None
        })
        .as_ref()
}

/// The length of the region `HS_PAYLOAD_ARENA_MB` asks for by saying
/// `said`: none for 0, which is off as unset is. An error says what is
/// wrong with it, for the log.
fn asked(said: &str) -> Result<Option<usize>, String> {
    let Ok(mb) = said.parse::<usize>() else {
        if !said.is_empty() && said.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("is {said}, too large"));
        }
        return Err(format!("is {said:?}, not a number of MiB"));
    };
    if mb == 0 {
        return Ok(None);
    }
    match mb.checked_mul(1 << 20) {
        None => Err(format!("is {mb}, too large")),
        Some(len) if len < LEAST => Err(format!(
            "is {mb}, under the least a region is, {}",
            LEAST >> 20
        )),
        Some(len) => Ok(Some(len)),
    }
}

/// Makes the region, of `len` bytes, whatever the environment says: for
/// a test or a tool. False if the process already has one or already
/// went without (something asked before), or `len` is too small for a
/// piece of each size.
pub fn enable(len: usize) -> bool {
    let mut made = false;
    let a = ARENA.get_or_init(|| {
        made = true;
        Arena::new(len)
    });
    made && a.is_some()
}

impl Arena {
    fn new(len: usize) -> Option<Arena> {
        let largest = SIZES[SIZES.len() - 1];
        let share = len / SIZES.len() / largest * largest;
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

    /// A piece of the smallest size that holds `len` bytes, if one is
    /// free.
    fn take(&self, len: usize) -> Option<NonNull<u8>> {
        let c = self.classes.iter().find(|c| c.size >= len)?;
        let i = c.free.lock().unwrap_or_else(|e| e.into_inner()).pop()?;
        NonNull::new((self.base + c.start + i as usize * c.size) as *mut u8)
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

    fn spare(&self) -> Vec<usize> {
        self.classes
            .iter()
            .map(|c| c.free.lock().unwrap_or_else(|e| e.into_inner()).len())
            .collect()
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

/// Pieces free of each size ([`SIZES`]); empty when off.
pub fn spare() -> Vec<usize> {
    arena().map_or(Vec::new(), Arena::spare)
}

/// A piece for `len` bytes, block-aligned, its bytes whatever they
/// were. None when off, when `len` is none of its lengths, or when no
/// piece of its size is free.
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
    fn a_piece_comes_from_its_size_and_goes_back_to_it() {
        let a = Arena::new(64 << 20).unwrap();
        let counts: Vec<usize> = a.classes.iter().map(|c| c.count).collect();
        assert_eq!(counts, [256, 64, 16, 4]);
        for (k, len) in [
            (0, 16 << 10),
            (0, 64 << 10),
            (1, 65 << 10),
            (2, 1 << 20),
            (3, (1 << 20) + 4096),
            (3, 4 << 20),
        ] {
            let p = a.take(len).unwrap();
            let at = p.as_ptr() as usize;
            assert!(at.is_multiple_of(4096));
            assert!(at >= a.base && at + len <= a.base + a.len);
            let mut want = counts.clone();
            want[k] -= 1;
            assert_eq!(a.spare(), want, "{len} bytes");
            a.give(at);
            assert_eq!(a.spare(), counts, "{len} bytes");
        }
        assert!(a.take((4 << 20) + 1).is_none());
    }

    /// A size with none free gives none: a payload never takes a piece
    /// of another size, so small ones can't use up the large pieces.
    #[test]
    fn a_size_with_none_free_gives_none_and_takes_no_other() {
        let a = Arena::new(16 << 20).unwrap();
        assert_eq!(a.spare(), [64, 16, 4, 1]);
        let mut got: Vec<usize> = (0..4)
            .map(|_| a.take(1 << 20).unwrap().as_ptr() as usize)
            .collect();
        assert!(a.take(1 << 20).is_none());
        assert_eq!(a.spare(), [64, 16, 0, 1], "the larger size is untouched");
        for _ in 0..64 {
            assert!(a.take(64 << 10).is_some());
        }
        assert!(a.take(64 << 10).is_none());
        assert_eq!(a.spare(), [0, 16, 0, 1]);
        got.sort_unstable();
        got.dedup();
        assert_eq!(got.len(), 4);
        a.give(got[0]);
        assert_eq!(a.take(1 << 20).unwrap().as_ptr() as usize, got[0]);
    }

    #[test]
    fn too_small_a_region_is_none() {
        assert!(Arena::new(8 << 20).is_none());
    }

    /// What `HS_PAYLOAD_ARENA_MB` may say: a number of MiB, of at least
    /// a piece of each size. 0 is off, as unset is. Anything else is
    /// refused with what is wrong with it, which the process prints
    /// when it then goes without a region.
    #[test]
    fn a_size_that_is_no_regions_is_refused_with_its_reason() {
        assert_eq!(LEAST, 16 << 20);
        assert_eq!(asked("64"), Ok(Some(64 << 20)));
        assert_eq!(asked("16"), Ok(Some(LEAST)));
        assert_eq!(asked("0"), Ok(None));
        for (said, why) in [
            ("abc", "not a number of MiB"),
            ("", "not a number of MiB"),
            ("-1", "not a number of MiB"),
            ("512M", "not a number of MiB"),
            (" 64", "not a number of MiB"),
            ("99999999999999999999999", "too large"),
            ("15", "under the least a region is, 16"),
            ("1", "under the least a region is, 16"),
        ] {
            let e = asked(said).unwrap_err();
            assert!(e.contains(why), "{said:?}: {e}");
            assert!(e.contains(said), "{said:?} is named: {e}");
        }
        let e = asked(&usize::MAX.to_string()).unwrap_err();
        assert!(e.contains("too large"), "{e}");
        // The least is what the region itself takes.
        assert!(Arena::new(LEAST).is_some());
        assert!(Arena::new(LEAST - 1).is_none());
    }
}
