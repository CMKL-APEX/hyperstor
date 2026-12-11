//! Buffers aligned for `O_DIRECT` and NVMe passthrough I/O.

use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;

/// Block size of every engine I/O, and the alignment of its buffers.
pub const BLOCK: usize = 4096;

/// A zeroed heap buffer aligned to [`BLOCK`], whose length is a multiple
/// of [`BLOCK`].
pub struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
    /// A piece of the payload region ([`crate::arena`]), not the
    /// allocator's: given back to the region when dropped.
    arena: bool,
}

// SAFETY: AlignedBuf owns its allocation exclusively, like a Vec<u8>.
unsafe impl Send for AlignedBuf {}
// SAFETY: shared references only allow reads of the owned bytes.
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    /// A zeroed buffer of `len` bytes, rounded up to whole blocks.
    pub fn zeroed(len: usize) -> Self {
        // SAFETY: the layout has a non-zero size.
        Self::with(len, |l| unsafe { alloc_zeroed(l) })
    }

    /// A buffer holding `data`, padded with zeros to whole blocks. Only
    /// the padding is zeroed: zeroing what the copy overwrites cost nearly
    /// as much as the copy (HS5b, I327).
    pub fn from_slice(data: &[u8]) -> Self {
        // SAFETY: the layout has a non-zero size.
        let b = Self::with(data.len(), |l| unsafe { alloc(l) });
        // SAFETY: `ptr` is valid for `b.len >= data.len()` bytes, and the
        // allocation is new, so it doesn't overlap `data`. Every byte is
        // written here, before the buffer can be read.
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), b.ptr.as_ptr(), data.len());
            std::ptr::write_bytes(b.ptr.as_ptr().add(data.len()), 0, b.len - data.len());
        }
        b
    }

    /// A buffer for `n` bytes to be received into, padded with zeros to
    /// whole blocks: a payload arrives aligned, so the engine writes it
    /// as it is (I343). Only the padding is zeroed.
    ///
    /// # Safety
    ///
    /// The first `n` bytes are uninitialized: every one must be written,
    /// through [`AlignedBuf::as_mut_ptr`], before the buffer is read.
    /// Dropping it unread is fine.
    pub unsafe fn for_receive(n: usize) -> Self {
        // SAFETY: the layout has a non-zero size.
        let b = Self::with(n, |l| unsafe { alloc(l) });
        // SAFETY: `ptr` is valid for `b.len >= n` bytes.
        unsafe { std::ptr::write_bytes(b.ptr.as_ptr().add(n), 0, b.len - n) };
        b
    }

    /// [`AlignedBuf::zeroed`], for a payload on its way to the wire: a
    /// piece of the payload region when the process has one and a piece
    /// of its size is free ([`crate::arena`]), which a transport that
    /// registered the region sends from where it is. Only buffers made
    /// here and by [`AlignedBuf::payload_for_receive`] are the region's.
    pub fn payload(len: usize) -> Self {
        match Self::piece(len) {
            Some(b) => {
                // SAFETY: the piece is at least `b.len` bytes, and this
                // buffer's alone.
                unsafe { std::ptr::write_bytes(b.ptr.as_ptr(), 0, b.len) };
                b
            }
            None => Self::zeroed(len),
        }
    }

    /// [`AlignedBuf::for_receive`], for a payload a transport receives:
    /// a piece of the payload region when there is one
    /// ([`AlignedBuf::payload`]), which a transport that registered the
    /// region receives into where it is.
    ///
    /// # Safety
    ///
    /// As for [`AlignedBuf::for_receive`]; a piece's first `n` bytes are
    /// whatever an earlier payload left there.
    pub unsafe fn payload_for_receive(n: usize) -> Self {
        match Self::piece(n) {
            Some(b) => {
                // SAFETY: `ptr` is valid for `b.len >= n` bytes.
                unsafe { std::ptr::write_bytes(b.ptr.as_ptr().add(n), 0, b.len - n) };
                b
            }
            // SAFETY: the caller's promise is this function's.
            None => unsafe { Self::for_receive(n) },
        }
    }

    /// A piece of the payload region for `len` bytes, rounded up to
    /// whole blocks, its bytes whatever they were. None without a
    /// region, for a length it has no pieces for, or with none of its
    /// size free.
    fn piece(len: usize) -> Option<Self> {
        let len = checked_round_up(len.max(BLOCK))?;
        let ptr = crate::arena::take(len)?;
        Some(Self {
            ptr,
            len,
            arena: true,
        })
    }

    /// The start of the buffer, for the kernel to write into.
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// A buffer of `len` bytes, rounded up to whole blocks, from `get`.
    /// Callers bound their lengths well below the address space (a read
    /// is at most a frame's payload, or an object); a length that can't
    /// be rounded up or laid out is a bug, and stops here rather than
    /// wrapping to a smaller buffer.
    fn with(len: usize, get: impl FnOnce(Layout) -> *mut u8) -> Self {
        let len = round_up(len.max(BLOCK));
        let layout = Layout::from_size_align(len, BLOCK)
            .unwrap_or_else(|_| panic!("a buffer of {len} bytes can't be laid out"));
        let p = get(layout);
        let ptr = NonNull::new(p).unwrap_or_else(|| std::alloc::handle_alloc_error(layout));
        Self {
            ptr,
            len,
            arena: false,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: ptr is valid for len initialized bytes while self lives
        // (zeroed, copied and padded with zeros, or received into as
        // `for_receive` requires).
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl AsRef<[u8]> for AlignedBuf {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl DerefMut for AlignedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as in deref, and &mut self gives exclusive access.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        if self.arena {
            return crate::arena::give(self.ptr);
        }
        let layout = Layout::from_size_align(self.len, BLOCK).expect("valid layout");
        // SAFETY: ptr was allocated with this exact layout in `with`.
        unsafe { dealloc(self.ptr.as_ptr(), layout) }
    }
}

impl std::fmt::Debug for AlignedBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AlignedBuf({} bytes)", self.len)
    }
}

/// Rounds `n` up to a multiple of [`BLOCK`], or none if that doesn't fit
/// a `usize`.
pub fn checked_round_up(n: usize) -> Option<usize> {
    n.checked_next_multiple_of(BLOCK)
}

/// Rounds `n` up to a multiple of [`BLOCK`]. Panics if that doesn't fit a
/// `usize`, rather than wrapping to a smaller length.
pub fn round_up(n: usize) -> usize {
    checked_round_up(n).unwrap_or_else(|| panic!("{n} bytes can't be rounded up to whole blocks"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_and_zeroed() {
        let mut b = AlignedBuf::zeroed(5000);
        assert_eq!(b.len(), 8192);
        assert_eq!(b.as_ptr() as usize % BLOCK, 0);
        assert!(b.iter().all(|&x| x == 0));
        b[8191] = 7;
        let c = AlignedBuf::from_slice(&b[..10]);
        assert_eq!(c.len(), BLOCK);
    }

    /// Rounding up is exact to the last whole block below `usize::MAX`,
    /// and a length past it is refused rather than wrapped to zero.
    #[test]
    fn rounding_up_never_wraps() {
        assert_eq!(checked_round_up(0), Some(0));
        assert_eq!(checked_round_up(1), Some(BLOCK));
        assert_eq!(checked_round_up(BLOCK), Some(BLOCK));
        let last = usize::MAX - (BLOCK - 1);
        assert_eq!(checked_round_up(last), Some(last));
        assert_eq!(checked_round_up(last - 1), Some(last));
        assert_eq!(checked_round_up(last + 1), None);
        assert_eq!(checked_round_up(usize::MAX), None);
        assert!(std::panic::catch_unwind(|| round_up(usize::MAX)).is_err());
        // A length that rounds up but can't be laid out stops before any
        // allocation.
        assert!(std::panic::catch_unwind(|| AlignedBuf::zeroed(last)).is_err());
        assert!(std::panic::catch_unwind(|| AlignedBuf::zeroed(usize::MAX)).is_err());
    }

    /// I327: a copy is aligned and holds the data, then zeros to the end
    /// of its last block, at every length and from any source offset.
    #[test]
    fn copies_are_aligned_and_padded_with_zeros() {
        let src: Vec<u8> = (0..(1 << 20) + 9).map(|i| (i % 251) as u8 + 1).collect();
        for len in [0, 1, 4095, 4096, 4097, 300_000, 1 << 20] {
            for from in [0, 1, 7] {
                // A freed buffer of the same size first, so the copy may
                // land in memory that held other data.
                drop(AlignedBuf::from_slice(&vec![0xee; len]));
                let c = AlignedBuf::from_slice(&src[from..from + len]);
                assert_eq!(c.as_ptr() as usize % BLOCK, 0);
                assert_eq!(c.len(), round_up(len.max(1)));
                assert!(c[..len] == src[from..from + len]);
                assert!(c[len..].iter().all(|&x| x == 0), "padding at {len}");
            }
        }
    }
}
