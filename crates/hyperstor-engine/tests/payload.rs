//! A read whose buffer goes to the wire is planned into a payload buffer
//! by name, a piece of the payload region where the process has one
//! (`hyperstor_codec::arena`, 13-protocol.md §13.2); other reads are
//! not. In a process of its own, as the region is the process's: this
//! one makes a region, which the crate's other tests go without.

use hyperstor_codec::{arena, crc32c};
use hyperstor_engine::*;
use std::sync::Arc;

fn key(name: &str) -> ObjKey {
    ObjKey::new(1, 3, Namespace::Vol, name.as_bytes().to_vec(), 0)
}

fn pattern(seed: u8, blocks: usize) -> Vec<u8> {
    (0..blocks * BLOCK)
        .map(|i| (i as u8).wrapping_mul(31) ^ (i >> 12) as u8 ^ seed)
        .collect()
}

fn write(sh: &mut Shard, key: &ObjKey, block: u64, data: &[u8]) {
    let ops = vec![Op::Write {
        off: block * BLOCK as u64,
        data: data.to_vec().into(),
        crcs: None,
    }];
    let key = key.clone();
    let done = sh.commit(vec![OpList { key, ops }]).unwrap().pop().unwrap();
    done.unwrap();
}

/// A planned read taken to its end as a node does: whether its buffer
/// is a piece of the region, what was read, and its blocks' CRCs.
fn finish(
    d: &Arc<dyn BlockDev>,
    sh: &mut Shard,
    mut plan: ReadPlan,
) -> (bool, AlignedBuf, Vec<u32>) {
    let mut buf = plan.take_buf();
    let held = arena::holds(buf.as_ptr(), buf.len());
    for &(off, at, n) in plan.ios() {
        d.read(off, &mut buf[at..at + n]).unwrap();
    }
    sh.read_end(&plan);
    let (buf, crcs) = plan.finish_crcs(buf).unwrap();
    (held, buf, crcs)
}

fn crcs_of(data: &[u8]) -> Vec<u32> {
    data.chunks(BLOCK).map(crc32c).collect()
}

#[test]
fn a_read_for_the_wire_is_planned_into_a_piece_of_the_region() {
    // 16 MiB: 64, 16, 4 and 1 pieces of 64 KiB, 256 KiB, 1 MiB and 4 MiB.
    assert!(arena::enable(16 << 20));
    let all = [64, 16, 4, 1];
    assert_eq!(arena::spare(), all);
    let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(8192 * BLOCK as u64));
    let cfg = DeviceConfig {
        device_id: 7,
        cluster_id: 9,
        shards: 1,
        log_blocks: None,
        ..Default::default()
    };
    format(&d, &cfg).unwrap();
    let mut sh = open(&d).unwrap().1.pop().unwrap();

    // `a`: 64 blocks (256 KiB), blocks 32 to 47 a hole. `b`, a layer over
    // it: blocks 8 to 15 only. `h`: holes but for its last block.
    let (a, b, h) = (key("a"), key("b"), key("h"));
    let mut want = pattern(1, 64);
    write(&mut sh, &a, 0, &want[..32 * BLOCK]);
    write(&mut sh, &a, 48, &want[48 * BLOCK..]);
    want[32 * BLOCK..48 * BLOCK].fill(0);
    let upper = pattern(2, 8);
    write(&mut sh, &b, 8, &upper);
    let mut layered = want.clone();
    layered[8 * BLOCK..16 * BLOCK].copy_from_slice(&upper);
    let last = pattern(3, 1);
    write(&mut sh, &h, 63, &last);
    let len = 64 * BLOCK as u64;

    // Planned for the wire: a piece of its size, taken while the read
    // runs and given back with its buffer; the bytes and their CRCs.
    let plan = sh.read_payload_begin(&a, 0, len).unwrap();
    assert_eq!(arena::spare(), [64, 15, 4, 1]);
    let (held, buf, crcs) = finish(&d, &mut sh, plan);
    assert!(held);
    assert!(buf[..] == want[..]);
    assert_eq!(crcs, crcs_of(&want));
    drop(buf);
    assert_eq!(arena::spare(), all);

    // The piece held that read's bytes: a read of holes in it is zeros
    // all the same.
    let plan = sh.read_payload_begin(&h, 0, len).unwrap();
    let (held, buf, crcs) = finish(&d, &mut sh, plan);
    assert!(held);
    assert!(buf[..63 * BLOCK].iter().all(|&x| x == 0));
    assert!(buf[63 * BLOCK..] == last[..]);
    assert_eq!(crcs, crcs_of(&buf));
    drop(buf);

    // A layered read for the wire, too.
    let layers = [b.clone(), a.clone()];
    let plan = sh.read_layered_payload_begin(&layers, 0, len).unwrap();
    assert_eq!(arena::spare(), [64, 15, 4, 1]);
    let (held, buf, crcs) = finish(&d, &mut sh, plan);
    assert!(held);
    assert!(buf[..] == layered[..]);
    assert_eq!(crcs, crcs_of(&layered));
    drop(buf);
    assert_eq!(arena::spare(), all);

    // Any other read is the allocator's: recovery's, scrub's and the
    // engine's own never hold a piece.
    let plan = sh.read_begin(&a, 0, len).unwrap();
    assert_eq!(arena::spare(), all);
    let (held, buf, _) = finish(&d, &mut sh, plan);
    assert!(!held);
    assert!(buf[..] == want[..]);
    let plan = sh.read_layered_begin(&layers, 0, len).unwrap();
    let (held, buf, _) = finish(&d, &mut sh, plan);
    assert!(!held);
    assert!(buf[..] == layered[..]);
    let whole = sh.read(&a, 0, len).unwrap();
    assert!(!arena::holds(whole.as_ptr(), whole.len()));
    assert_eq!(arena::spare(), all);

    // A read shorter than the region's pieces are for is the
    // allocator's, for the wire or not.
    let plan = sh.read_payload_begin(&a, 0, 2 * BLOCK as u64).unwrap();
    let (held, buf, _) = finish(&d, &mut sh, plan);
    assert!(!held);
    assert!(buf[..] == want[..2 * BLOCK]);

    // With every piece of its size taken, a read for the wire is the
    // allocator's and reads the same; it takes no piece of another
    // size.
    let plans: Vec<ReadPlan> = (0..16)
        .map(|_| sh.read_payload_begin(&a, 0, len).unwrap())
        .collect();
    assert_eq!(arena::spare(), [64, 0, 4, 1]);
    let plan = sh.read_payload_begin(&a, 0, len).unwrap();
    assert_eq!(arena::spare(), [64, 0, 4, 1]);
    let (held, buf, crcs) = finish(&d, &mut sh, plan);
    assert!(!held);
    assert!(buf[..] == want[..]);
    assert_eq!(crcs, crcs_of(&want));
    // A read abandoned gives its piece back.
    for plan in plans {
        sh.read_end(&plan);
    }
    assert_eq!(arena::spare(), all);
}
