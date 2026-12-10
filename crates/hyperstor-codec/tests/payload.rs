//! Buffers asked for by name come from the payload region
//! (`hyperstor_codec::arena`) when the process has one. In a process of
//! its own, as the region is the process's: this one makes a region,
//! which the crate's other tests go without.

use hyperstor_codec::{AlignedBuf, BLOCK, arena};

fn held(b: &AlignedBuf) -> bool {
    arena::holds(b.as_ptr(), b.len())
}

#[test]
fn payload_buffers_are_pieces_of_the_region_and_no_other_buffers_are() {
    // 16 MiB: 64, 16, 4 and 1 pieces of 64 KiB, 256 KiB, 1 MiB and 4 MiB.
    assert!(arena::enable(16 << 20));
    assert!(!arena::enable(64 << 20), "made once");
    let (base, len) = arena::region().unwrap();
    assert_eq!(len, 16 << 20);
    assert!(arena::holds(base, len) && !arena::holds(base, len + 1));
    let all = [64, 16, 4, 1];
    assert_eq!(arena::spare(), all);

    // Named payload buffers are pieces of their size, aligned, as long
    // as asked (in whole blocks), zeroed whatever the piece held before.
    for (k, n) in [
        (0, 16 << 10),
        (0, 64 << 10),
        (1, (64 << 10) + 1),
        (2, 1 << 20),
        (3, 4 << 20),
    ] {
        let mut b = AlignedBuf::payload(n);
        assert!(held(&b), "{n} bytes");
        assert_eq!(b.as_ptr() as usize % BLOCK, 0);
        assert_eq!(b.len(), n.next_multiple_of(BLOCK));
        assert!(b.iter().all(|&x| x == 0));
        let mut want = all;
        want[k] -= 1;
        assert_eq!(arena::spare(), want, "{n} bytes");
        b.fill(0xa5);
        let at = b.as_ptr();
        drop(b);
        assert_eq!(arena::spare(), all, "{n} bytes: given back");
        // The same piece again: zeroed, though it was written.
        let b = AlignedBuf::payload(n);
        assert_eq!(b.as_ptr(), at);
        assert!(b.iter().all(|&x| x == 0), "{n} bytes: zeroed again");
        drop(b);
        // To receive into: its padding is zeroed, the rest is the
        // receiver's to write.
        let n = n - 100;
        // SAFETY: every byte of the first `n` is written before a read.
        let mut b = unsafe { AlignedBuf::payload_for_receive(n) };
        assert!(held(&b));
        // SAFETY: the buffer is at least `n` bytes.
        unsafe { std::ptr::write_bytes(b.as_mut_ptr(), 7, n) };
        assert!(b[..n].iter().all(|&x| x == 7));
        assert!(b[n..].iter().all(|&x| x == 0), "{n} bytes: padding");
    }
    assert_eq!(arena::spare(), all);

    // Lengths the region has no pieces for, in whole blocks, are the
    // allocator's.
    for n in [0, 1, BLOCK, (16 << 10) - BLOCK, (4 << 20) + 1, 8 << 20] {
        let b = AlignedBuf::payload(n);
        assert!(!held(&b), "{n} bytes");
        assert_eq!(b.len(), n.max(1).next_multiple_of(BLOCK));
        assert!(b.iter().all(|&x| x == 0));
        // SAFETY: never read.
        assert!(!held(&unsafe { AlignedBuf::payload_for_receive(n) }));
    }
    assert_eq!(arena::spare(), all);

    // No other buffer is the region's, whatever its length.
    for n in [16 << 10, 64 << 10, 1 << 20, 4 << 20] {
        assert!(!held(&AlignedBuf::zeroed(n)));
        assert!(!held(&AlignedBuf::from_slice(&vec![1u8; n])));
        // SAFETY: never read.
        assert!(!held(&unsafe { AlignedBuf::for_receive(n) }));
    }
    assert_eq!(arena::spare(), all);

    // With no piece of its size free a payload is the allocator's, and
    // takes no piece of another size.
    let pieces: Vec<AlignedBuf> = (0..4).map(|_| AlignedBuf::payload(1 << 20)).collect();
    assert!(pieces.iter().all(held));
    assert_eq!(arena::spare(), [64, 16, 0, 1]);
    let over = AlignedBuf::payload(1 << 20);
    assert!(!held(&over));
    assert!(over.iter().all(|&x| x == 0));
    assert_eq!(arena::spare(), [64, 16, 0, 1]);
    // A piece moved to another thread goes back from there.
    std::thread::spawn(move || drop(pieces)).join().unwrap();
    assert_eq!(arena::spare(), all);
    assert!(held(&AlignedBuf::payload(1 << 20)));
}
