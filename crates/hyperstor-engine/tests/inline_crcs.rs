//! The prototype of checksums kept in leaves (I490's option B,
//! `tree::mapleaf::INLINE_CRCS`), in a binary of its own since the switch
//! is global: objects written at random read back and digest as on a
//! device without the tree, before and after reopening.

use hyperstor_engine::*;
use std::sync::Arc;

#[test]
fn inline_checksums_read_and_digest_as_runs() {
    hyperstor_engine::tree::mapleaf::INLINE_CRCS.store(true, std::sync::atomic::Ordering::Relaxed);
    let mk = |features: Features| {
        let d: Arc<dyn BlockDev> = Arc::new(MemDev::new(100_000 * BLOCK as u64));
        format(
            &d,
            &DeviceConfig {
                device_id: 7,
                cluster_id: 9,
                shards: 1,
                log_blocks: None,
                features,
            },
        )
        .unwrap();
        let sh = open(&d).unwrap().1.pop().unwrap();
        (d, sh)
    };
    let (_, mut runs) = mk(Features::default());
    let (td, mut tree) = mk(Features::with_tree());
    let key = |o: u64| ObjKey::new(1, 3, Namespace::Vol, format!("o{o}").into_bytes(), 0);
    let mut x = 12345u64;
    let mut rnd = |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    for i in 0..3000u64 {
        let o = rnd(40);
        let len = 1 + rnd(if i < 200 { 256 } else { 4 });
        let off = rnd(1024 - len);
        let fill = (i % 251) as u8;
        let list = || OpList {
            key: key(o),
            ops: vec![Op::Write {
                off: off * BLOCK as u64,
                data: vec![fill; (len as usize) * BLOCK].into(),
                crcs: None,
            }],
        };
        runs.commit(vec![list()]).unwrap().pop().unwrap().unwrap();
        tree.commit(vec![list()]).unwrap().pop().unwrap().unwrap();
        if i % 500 == 499 {
            tree.checkpoint().unwrap();
        }
    }
    let check = |tree: &Shard| {
        for o in 0..40 {
            assert_eq!(tree.digest(&key(o)), runs.digest(&key(o)), "object {o}");
            let a = runs.read(&key(o), 0, 1024 * BLOCK as u64).unwrap();
            let b = tree.read(&key(o), 0, 1024 * BLOCK as u64).unwrap();
            assert!(a[..] == b[..], "object {o} reads the same");
        }
    };
    check(&tree);
    tree.checkpoint().unwrap();
    drop(tree);
    check(&open(&td).unwrap().1.pop().unwrap());
}
