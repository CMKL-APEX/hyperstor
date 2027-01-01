//! Behaviour of the engine's operations (spec/08-engine.md §7).

use hyperstor_engine::*;
use std::sync::Arc;

fn dev(blocks: u64) -> Arc<dyn BlockDev> {
    Arc::new(MemDev::new(blocks * BLOCK as u64))
}

fn cfg(shards: u32, log: Option<u64>) -> DeviceConfig {
    DeviceConfig {
        device_id: 7,
        cluster_id: 9,
        shards,
        log_blocks: log,
        ..Default::default()
    }
}

fn key(name: &str) -> ObjKey {
    ObjKey::new(1, 3, Namespace::Vol, name.as_bytes().to_vec(), 0)
}

fn block(fill: u8, n: usize) -> Vec<u8> {
    vec![fill; n * BLOCK]
}

fn one(sh: &mut Shard, key: ObjKey, ops: Vec<Op>) -> Result<Committed, OpError> {
    sh.commit(vec![OpList { key, ops }]).unwrap().pop().unwrap()
}

fn fresh(blocks: u64, log: Option<u64>) -> (Arc<dyn BlockDev>, Shard) {
    let d = dev(blocks);
    format(&d, &cfg(1, log)).unwrap();
    let (_, mut shards) = open(&d).unwrap();
    (d, shards.pop().unwrap())
}

fn reopen(d: &Arc<dyn BlockDev>) -> Shard {
    open(d).unwrap().1.pop().unwrap()
}

#[test]
fn write_read_stat_and_holes() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    let c = one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 4 * BLOCK as u64,
            data: block(1, 2).into(),
            crcs: None,
        }],
    )
    .unwrap();
    assert!(c.revision > 0);
    let st = sh.stat(&k).unwrap();
    assert_eq!(st.size, 6 * BLOCK as u64);
    assert_eq!(st.blocks, 2);
    assert_eq!(st.revision, c.revision);
    let r = sh.read(&k, 0, 8 * BLOCK as u64).unwrap();
    assert!(r[..4 * BLOCK].iter().all(|&b| b == 0), "hole before");
    assert!(r[4 * BLOCK..6 * BLOCK].iter().all(|&b| b == 1));
    assert!(r[6 * BLOCK..].iter().all(|&b| b == 0), "hole after");
    assert!(matches!(
        sh.read(&key("none"), 0, BLOCK as u64),
        Err(EngineError::NotFound)
    ));
    assert!(matches!(
        sh.read(&k, 1, BLOCK as u64),
        Err(EngineError::Unaligned)
    ));
}

/// A read longer than one read may be is refused before its buffer is
/// allocated, the layered read too, and the shard reads on as before.
#[test]
fn reads_longer_than_the_bound_are_refused() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: block(3, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let past = hyperstor_engine::MAX_READ + BLOCK as u64;
    let last = u64::MAX - (BLOCK as u64 - 1);
    for len in [past, last] {
        assert!(matches!(sh.read(&k, 0, len), Err(EngineError::TooLong(l)) if l == len));
        assert!(matches!(
            sh.read_layered_begin(std::slice::from_ref(&k), 0, len),
            Err(EngineError::TooLong(_))
        ));
    }
    let r = sh.read(&k, 0, BLOCK as u64).unwrap();
    assert!(r.iter().all(|&b| b == 3));
}

#[test]
fn small_overwrites_are_deferred_and_survive_reopen() {
    let (d, mut sh) = fresh(4096, None);
    let k = key("a");
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 32).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let free_before = sh.stats().free_blocks;
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 8 * BLOCK as u64,
            data: block(2, 2).into(),
            crcs: None,
        }],
    )
    .unwrap();
    assert_eq!(
        sh.stats().pending_blocks,
        2,
        "small overwrite goes through the log"
    );
    assert_eq!(sh.stats().free_blocks, free_before, "and allocates nothing");
    let r = sh.read(&k, 8 * BLOCK as u64, 2 * BLOCK as u64).unwrap();
    assert!(r.iter().all(|&b| b == 2), "reads see pending data");
    drop(sh);
    let sh = reopen(&d);
    let r = sh.read(&k, 0, 32 * BLOCK as u64).unwrap();
    for (i, b) in r.chunks(BLOCK).enumerate() {
        let want = if (8..10).contains(&i) { 2 } else { 1 };
        assert!(b.iter().all(|&x| x == want), "block {i}");
    }
}

#[test]
fn large_overwrites_redirect_and_free_old_blocks() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 32).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let free = sh.stats().free_blocks;
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: block(3, 32).into(),
            crcs: None,
        }],
    )
    .unwrap();
    assert_eq!(sh.stats().pending_blocks, 0);
    assert_eq!(
        sh.stats().free_blocks,
        free,
        "old blocks freed after the flush"
    );
    assert!(
        sh.read(&k, 0, 32 * BLOCK as u64)
            .unwrap()
            .iter()
            .all(|&b| b == 3)
    );
}

#[test]
fn assertions_and_revisions() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    assert_eq!(
        one(&mut sh, k.clone(), vec![Op::AssertExists, Op::Touch]),
        Err(OpError::AssertFailed { current: 0 })
    );
    assert!(sh.stat(&k).is_none(), "a refused list changes nothing");
    let r1 = one(&mut sh, k.clone(), vec![Op::AssertAbsent, Op::Touch])
        .unwrap()
        .revision;
    let r2 = one(
        &mut sh,
        k.clone(),
        vec![
            Op::AssertRevision(r1),
            Op::SetAttr(b"x".to_vec(), b"1".to_vec()),
        ],
    )
    .unwrap()
    .revision;
    assert!(r2 > r1);
    assert_eq!(
        one(&mut sh, k.clone(), vec![Op::AssertRevision(r1), Op::Delete]),
        Err(OpError::AssertFailed { current: r2 })
    );
    // A pure assertion list changes nothing and reports the revision.
    assert_eq!(
        one(&mut sh, k.clone(), vec![Op::AssertRevision(r2)])
            .unwrap()
            .revision,
        r2
    );
    assert_eq!(
        one(&mut sh, k.clone(), vec![Op::Delete]).unwrap().revision,
        0
    );
    assert!(sh.stat(&k).is_none());
    let r3 = one(&mut sh, k.clone(), vec![Op::Touch]).unwrap().revision;
    assert!(r3 > r2, "revisions never repeat, even after delete");
    // Delete then write in one list: the object is recreated.
    let r4 = one(
        &mut sh,
        k.clone(),
        vec![
            Op::Delete,
            Op::Write {
                off: 0,
                data: block(5, 1).into(),
                crcs: None,
            },
        ],
    )
    .unwrap()
    .revision;
    assert!(r4 > r3);
    assert_eq!(sh.stat(&k).unwrap().size, BLOCK as u64);
}

#[test]
fn unaligned_and_refused_lists_leave_no_trace() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    let res = sh
        .commit(vec![
            OpList {
                key: k.clone(),
                ops: vec![Op::Write {
                    off: 0,
                    data: block(1, 1).into(),
                    crcs: None,
                }],
            },
            OpList {
                key: k.clone(),
                ops: vec![Op::Write {
                    off: 3,
                    data: block(2, 1).into(),
                    crcs: None,
                }],
            },
            OpList {
                key: k.clone(),
                ops: vec![Op::Zero { off: 0, len: 100 }],
            },
            OpList {
                key: key("b"),
                ops: vec![Op::KvPut(b"k".to_vec(), b"v".to_vec())],
            },
        ])
        .unwrap();
    assert!(res[0].is_ok());
    assert_eq!(res[1], Err(OpError::Unaligned));
    assert_eq!(res[2], Err(OpError::Unaligned));
    assert!(res[3].is_ok());
    assert!(
        sh.read(&k, 0, BLOCK as u64)
            .unwrap()
            .iter()
            .all(|&b| b == 1)
    );
    assert_eq!(sh.kv_get(&key("b"), b"k"), Some(&b"v"[..]));
}

#[test]
fn zero_truncate_and_delete_free_space() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    let free0 = sh.stats().free_blocks;
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 16).into(),
            crcs: None,
        }],
    )
    .unwrap();
    one(
        &mut sh,
        k.clone(),
        vec![Op::Zero {
            off: 0,
            len: 4 * BLOCK as u64,
        }],
    )
    .unwrap();
    assert_eq!(sh.stat(&k).unwrap().blocks, 12);
    let r = sh.read(&k, 0, 8 * BLOCK as u64).unwrap();
    assert!(r[..4 * BLOCK].iter().all(|&b| b == 0));
    assert!(r[4 * BLOCK..].iter().all(|&b| b == 1));
    one(
        &mut sh,
        k.clone(),
        vec![Op::Truncate(10 * BLOCK as u64 + 5)],
    )
    .unwrap();
    let st = sh.stat(&k).unwrap();
    assert_eq!(st.size, 10 * BLOCK as u64 + 5);
    assert_eq!(
        st.blocks, 7,
        "blocks 4..11 remain (the partial block stays)"
    );
    one(&mut sh, k.clone(), vec![Op::Delete]).unwrap();
    assert_eq!(sh.stats().free_blocks, free0, "everything returned");
}

#[test]
fn kv_tables_and_attrs() {
    let (d, mut sh) = fresh(4096, None);
    let k = ObjKey::new(2, 0, Namespace::Kv, b"range-1".to_vec(), 0);
    let mut ops = Vec::new();
    for i in 0..100u32 {
        ops.push(Op::KvPut(
            format!("key{i:03}").into_bytes(),
            i.to_le_bytes().to_vec(),
        ));
    }
    ops.push(Op::SetAttr(b"owner".to_vec(), b"s3".to_vec()));
    one(&mut sh, k.clone(), ops).unwrap();
    one(
        &mut sh,
        k.clone(),
        vec![
            Op::KvDelRange(b"key010".to_vec(), b"key020".to_vec()),
            Op::KvDel(b"key000".to_vec()),
        ],
    )
    .unwrap();
    let scan = sh.kv_scan(&k, b"key005", Some(b"key025"), 100);
    let keys: Vec<String> = scan
        .iter()
        .map(|(k, _)| String::from_utf8(k.clone()).unwrap())
        .collect();
    assert_eq!(keys.len(), 5 + 5);
    assert_eq!(keys[0], "key005");
    assert_eq!(keys[5], "key020");
    assert_eq!(sh.kv_scan(&k, b"", None, 3).len(), 3);
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.kv_get(&k, b"key050"), Some(&50u32.to_le_bytes()[..]));
    assert_eq!(sh.kv_get(&k, b"key000"), None);
    assert_eq!(
        sh.attrs(&k).unwrap().get(&b"owner"[..]),
        Some(&b"s3".to_vec())
    );
}

#[test]
fn log_wraps_and_checkpoints_keep_state() {
    // A tiny log forces many checkpoints and ring wraps.
    let (d, mut sh) = fresh(4096, Some(64));
    let mut expect = std::collections::BTreeMap::new();
    for i in 0..400u64 {
        let k = key(&format!("o{}", i % 13));
        let fill = (i % 251) as u8;
        let blocks = 1 + (i % 4) as usize;
        let off = (i % 5) * BLOCK as u64;
        one(
            &mut sh,
            k.clone(),
            vec![Op::Write {
                off,
                data: block(fill, blocks).into(),
                crcs: None,
            }],
        )
        .unwrap();
        for b in 0..blocks as u64 {
            expect.insert((k.clone(), off / BLOCK as u64 + b), fill);
        }
    }
    let st = sh.stats();
    assert!(st.checkpoints > 5, "{st:?}");
    let check = |sh: &Shard| {
        for ((k, lb), fill) in &expect {
            let r = sh.read(k, lb * BLOCK as u64, BLOCK as u64).unwrap();
            assert!(r.iter().all(|b| b == fill), "{k:?} block {lb}");
        }
    };
    check(&sh);
    let idx = sh.index().clone();
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.index(), &idx, "reopen reproduces the index exactly");
    check(&sh);
}

#[test]
fn no_space_and_too_large() {
    let (_d, mut sh) = fresh(512, Some(64));
    let free = sh.stats().free_blocks;
    let k = key("big");
    assert_eq!(
        one(
            &mut sh,
            k.clone(),
            vec![Op::Write {
                off: 0,
                data: block(1, free as usize + 1).into(),
                crcs: None,
            }]
        ),
        Err(OpError::NoSpace)
    );
    let huge: Vec<Op> = (0..2000)
        .map(|i| Op::KvPut(format!("{i:08}").into_bytes(), vec![0; 64]))
        .collect();
    assert_eq!(one(&mut sh, k.clone(), huge), Err(OpError::TooLarge));
    assert!(sh.stat(&k).is_none());
}

#[test]
fn shards_are_independent() {
    let d = dev(8192);
    let info = format(&d, &cfg(4, None)).unwrap();
    assert_eq!(info.regions.len(), 4);
    let (_, mut shards) = open(&d).unwrap();
    for (i, sh) in shards.iter_mut().enumerate() {
        one(
            sh,
            key("same-name"),
            vec![Op::Write {
                off: 0,
                data: block(i as u8 + 1, 1).into(),
                crcs: None,
            }],
        )
        .unwrap();
    }
    drop(shards);
    let (_, shards) = open(&d).unwrap();
    for (i, sh) in shards.iter().enumerate() {
        assert!(
            sh.read(&key("same-name"), 0, BLOCK as u64)
                .unwrap()
                .iter()
                .all(|&b| b == i as u8 + 1)
        );
    }
}

#[test]
fn bad_devices_are_refused() {
    let d = dev(4096);
    assert!(matches!(open(&d), Err(EngineError::NotFormatted)));
    let small = dev(32);
    assert!(matches!(
        format(&small, &cfg(1, None)),
        Err(EngineError::TooSmall)
    ));
}

/// Reads block `b`, lets `f` change it, and writes it back.
fn patch(d: &Arc<dyn BlockDev>, b: u64, f: impl FnOnce(&mut [u8])) {
    let mut buf = AlignedBuf::zeroed(BLOCK);
    d.read_batch(&mut [(b * BLOCK as u64, &mut buf)]).unwrap();
    f(&mut buf);
    d.write_batch(&[(b * BLOCK as u64, &buf)]).unwrap();
}

#[test]
fn features_this_build_does_not_know_are_refused_unless_compatible() {
    // A newer build's flags, as this one sees them (D157).
    let with = |features: Features| {
        let d = dev(4096);
        format(
            &d,
            &DeviceConfig {
                features,
                ..cfg(1, None)
            },
        )
        .unwrap();
        d
    };
    let d = with(Features {
        incompat: 1 << 20,
        ..Default::default()
    });
    assert!(matches!(
        open(&d),
        Err(EngineError::UnsupportedFeatures {
            incompat: 0x10_0000,
            ro_compat: 0
        })
    ));
    // No build opens read-only yet, so these are refused too.
    let d = with(Features {
        ro_compat: 1,
        ..Default::default()
    });
    assert!(matches!(
        open(&d),
        Err(EngineError::UnsupportedFeatures {
            incompat: 0,
            ro_compat: 1
        })
    ));
    // Compatible ones are ignored, and kept.
    let d = with(Features {
        compat: 1 << 40,
        ..Default::default()
    });
    let (info, mut shards) = open(&d).unwrap();
    assert_eq!(info.features.compat, 1 << 40);
    assert_eq!(info.features.ignored(), 1 << 40);
    one(
        &mut shards[0],
        key("a"),
        vec![Op::Write {
            off: 0,
            data: block(5, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    drop(shards);
    assert_eq!(device::info(&d).unwrap().features.compat, 1 << 40);
    assert_eq!(
        &reopen(&d).read(&key("a"), 0, BLOCK as u64).unwrap()[..],
        &block(5, 1)[..]
    );
}

#[test]
fn only_a_blank_device_reads_as_not_formatted() {
    // hyperstord formats a device that is NotFormatted, so a newer format
    // or a damaged superblock must never read as one.
    assert!(matches!(open(&dev(4096)), Err(EngineError::NotFormatted)));

    let newer = dev(4096);
    format(&newer, &cfg(1, None)).unwrap();
    for b in 0..2 {
        patch(&newer, b, |buf| {
            buf[8..12].copy_from_slice(&3u32.to_le_bytes())
        });
    }
    assert!(matches!(open(&newer), Err(EngineError::NewerFormat(3))));

    // Both copies and the backup (D271) damaged.
    let damaged = dev(4096);
    let blocks = format(&damaged, &cfg(1, None)).unwrap().blocks;
    for b in [0, 1, blocks - 1] {
        patch(&damaged, b, |buf| buf[30] ^= 0xff);
    }
    assert!(matches!(open(&damaged), Err(EngineError::Corrupt(_))));

    // One good copy is enough.
    let one_copy = dev(4096);
    format(&one_copy, &cfg(1, None)).unwrap();
    patch(&one_copy, 0, |buf| buf[30] ^= 0xff);
    assert!(open(&one_copy).is_ok());

    // A shard without a superblock is damaged too: formatting writes the
    // shards before the device superblock.
    // Both slots gone, the mirrors at the end of the log ring serve
    // (D267); with them gone too, the shard is damaged.
    let no_shard = dev(4096);
    let info = format(&no_shard, &cfg(1, None)).unwrap();
    let r = info.regions[0];
    for b in 0..2 {
        patch(&no_shard, r.start + b, |buf| buf.fill(0));
    }
    assert!(open(&no_shard).is_ok(), "the mirrors serve");
    for b in [
        r.start,
        r.start + 1,
        r.start + r.log_blocks,
        r.start + r.log_blocks + 1,
    ] {
        patch(&no_shard, b, |buf| buf.fill(0));
    }
    assert!(matches!(open(&no_shard), Err(EngineError::Corrupt(_))));
}

/// D271: both copies at the start damaged, the backup in the last block
/// serves; all three wiped (a partition table, a `dd`), the shards'
/// superblocks are still there, so the device is damaged, never blank:
/// nothing formats over it.
#[test]
fn a_backup_superblock_serves_and_shards_are_never_formatted_over() {
    let damaged = dev(4096);
    let blocks = format(&damaged, &cfg(1, None)).unwrap().blocks;
    for b in 0..2 {
        patch(&damaged, b, |buf| buf[30] ^= 0xff);
    }
    assert!(open(&damaged).is_ok(), "the backup serves");
    patch(&damaged, blocks - 1, |buf| buf[30] ^= 0xff);
    assert!(matches!(open(&damaged), Err(EngineError::Corrupt(_))));

    let wiped = dev(4096);
    let blocks = format(&wiped, &cfg(1, None)).unwrap().blocks;
    for b in [0, 1, blocks - 1] {
        patch(&wiped, b, |buf| buf.fill(0));
    }
    assert!(matches!(open(&wiped), Err(EngineError::Corrupt(_))));
    let sig = hyperstor_engine::probe::signature(&wiped).unwrap();
    assert!(
        sig.is_some_and(|s| s.contains("hyperstor")),
        "format-device refuses it"
    );
}

#[test]
fn a_torn_first_checkpoint_falls_back_to_the_formatted_superblock() {
    // The first open writes a checkpoint, and its superblock (number 2)
    // goes to slot A; format's (number 1) must be in slot B, or a torn
    // write leaves the shard with neither.
    let d = dev(4096);
    let info = format(&d, &cfg(1, None)).unwrap();
    drop(open(&d).unwrap());
    let a = info.regions[0].start;
    patch(&d, a, |buf| buf[8] ^= 0xff);
    let mut sh = reopen(&d);
    one(
        &mut sh,
        key("a"),
        vec![Op::Write {
            off: 0,
            data: block(3, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    drop(sh);
    assert_eq!(
        &reopen(&d).read(&key("a"), 0, BLOCK as u64).unwrap()[..],
        &block(3, 1)[..]
    );
}

#[test]
fn corrupted_data_is_detected_on_read() {
    let (d, mut sh) = fresh(4096, None);
    let k = key("a");
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 16).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let pb = match sh.index().objects[&k].lookup(3) {
        hyperstor_engine::index::Loc::Mapped { pblock, .. } => pblock,
        _ => unreachable!(),
    };
    let mut junk = AlignedBuf::zeroed(BLOCK);
    junk.fill(0xee);
    d.write(pb * BLOCK as u64, &junk).unwrap();
    assert!(matches!(
        sh.read(&k, 0, 16 * BLOCK as u64),
        Err(EngineError::Checksum { lblock: 3 })
    ));
    assert!(sh.read(&k, 0, 3 * BLOCK as u64).is_ok());
}

#[test]
fn io_error_poisons_until_reopen() {
    let d: Arc<FaultDev> = Arc::new(FaultDev::new(4096 * BLOCK as u64));
    let dd: Arc<dyn BlockDev> = d.clone();
    format(&dd, &cfg(1, None)).unwrap();
    let mut sh = open(&dd).unwrap().1.pop().unwrap();
    one(
        &mut sh,
        key("a"),
        vec![Op::Write {
            off: 0,
            data: block(1, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    d.fail_after(0);
    assert!(
        sh.commit(vec![OpList {
            key: key("a"),
            ops: vec![Op::Touch]
        }])
        .is_err()
    );
    assert!(matches!(
        sh.commit(vec![OpList {
            key: key("a"),
            ops: vec![Op::Touch]
        }]),
        Err(EngineError::Poisoned)
    ));
}

/// Digests (09-replication.md §8.5) depend on what an object reads as, not
/// on how it got there: written whole or in pieces, holes or zero blocks,
/// before or after a reopen. Any change to a block, an attribute, a key
/// or the size changes the digest.
#[test]
fn digests_follow_content_not_history() {
    let (d, mut sh) = fresh(4096, None);
    let mut data = block(1, 4);
    data[2 * BLOCK..3 * BLOCK].fill(0);
    // A: written whole, with a block of zeros in the middle.
    one(
        &mut sh,
        key("a"),
        vec![Op::Write {
            off: 0,
            data: data.clone().into(),
            crcs: None,
        }],
    )
    .unwrap();
    // B: the same in pieces, leaving that block a hole.
    let b = key("b");
    one(
        &mut sh,
        b.clone(),
        vec![Op::Write {
            off: 3 * BLOCK as u64,
            data: block(1, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    one(
        &mut sh,
        b.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 2).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let digest = |sh: &Shard, k: &str| sh.digest(&key(k)).unwrap();
    assert_eq!(digest(&sh, "a"), digest(&sh, "b"));
    assert_eq!(sh.digest(&key("none")), None);

    let base = digest(&sh, "a");
    let changes: Vec<(&str, Vec<Op>)> = vec![
        (
            "block",
            vec![Op::Write {
                off: BLOCK as u64,
                data: block(2, 1).into(),
                crcs: None,
            }],
        ),
        (
            "filled hole",
            vec![Op::Write {
                off: 2 * BLOCK as u64,
                data: block(3, 1).into(),
                crcs: None,
            }],
        ),
        ("attribute", vec![Op::SetAttr(b"k".to_vec(), b"v".to_vec())]),
        ("key", vec![Op::KvPut(b"k".to_vec(), b"v".to_vec())]),
        ("size", vec![Op::Truncate(6 * BLOCK as u64)]),
    ];
    for (i, (what, ops)) in changes.into_iter().enumerate() {
        let k = format!("c{i}");
        one(
            &mut sh,
            key(&k),
            vec![Op::Write {
                off: 0,
                data: data.clone().into(),
                crcs: None,
            }],
        )
        .unwrap();
        assert_eq!(digest(&sh, &k), base, "{what}: same content first");
        one(&mut sh, key(&k), ops).unwrap();
        assert_ne!(digest(&sh, &k), base, "{what} must change the digest");
    }
    let before: Vec<_> = ["a", "b", "c0", "c3"].map(|k| digest(&sh, k)).into();
    drop(sh);
    let sh = reopen(&d);
    let after: Vec<_> = ["a", "b", "c0", "c3"].map(|k| digest(&sh, k)).into();
    assert_eq!(before, after, "digests survive a reopen");
}

/// A large object's digest is kept until the object changes (I179): two
/// objects built alike agree, every kind of change to one sets them apart
/// until the other gets the same change, and nothing stale is answered
/// after a delete and remake or a reopen.
#[test]
fn large_objects_keep_their_digest_until_they_change() {
    use hyperstor_engine::DIGEST_CACHE_MIN;
    let (d, mut sh) = fresh(8192, None);
    let table: Vec<Op> = (0..DIGEST_CACHE_MIN + 10)
        .map(|i| Op::KvPut(format!("k{i:06}").into_bytes(), vec![i as u8; 64]))
        .collect();
    for k in ["x", "y"] {
        // In a few lists: each one gives the object a new revision.
        for part in table.chunks(300) {
            one(&mut sh, key(k), part.to_vec()).unwrap();
        }
    }
    let digest = |sh: &Shard, k: &str| sh.digest(&key(k)).unwrap();
    assert_eq!(digest(&sh, "x"), digest(&sh, "y"));
    assert_eq!(digest(&sh, "x"), digest(&sh, "x"), "asked again");
    let changes: Vec<(&str, Vec<Op>)> = vec![
        ("new key", vec![Op::KvPut(b"new".to_vec(), b"v".to_vec())]),
        (
            "changed value",
            vec![Op::KvPut(b"k000001".to_vec(), b"other".to_vec())],
        ),
        ("deleted key", vec![Op::KvDel(b"k000002".to_vec())]),
        ("attribute", vec![Op::SetAttr(b"a".to_vec(), b"v".to_vec())]),
        (
            "data",
            vec![Op::Write {
                off: 0,
                data: block(5, 1).into(),
                crcs: None,
            }],
        ),
        ("size", vec![Op::Truncate(3 * BLOCK as u64)]),
    ];
    for (what, ops) in changes {
        one(&mut sh, key("x"), ops.clone()).unwrap();
        assert_ne!(digest(&sh, "x"), digest(&sh, "y"), "{what} must change it");
        one(&mut sh, key("y"), ops).unwrap();
        assert_eq!(digest(&sh, "x"), digest(&sh, "y"), "{what} on both");
    }
    // Deleted and made again as it was: the digest of what is there now.
    let now = digest(&sh, "y");
    one(&mut sh, key("x"), vec![Op::Delete]).unwrap();
    assert_eq!(sh.digest(&key("x")), None);
    for part in table.chunks(300) {
        one(&mut sh, key("x"), part.to_vec()).unwrap();
    }
    assert_ne!(digest(&sh, "x"), now);
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(digest(&sh, "y"), now, "the same after a reopen");
}

/// A large object's digest taken a part at a time (I188) is the digest
/// taken at once, whatever the size of the parts, across attributes and
/// key–value table; it is cached like one; a change between parts makes
/// the caller begin again; a small object's comes at once.
#[test]
fn a_large_digest_comes_in_parts_and_agrees() {
    use hyperstor_engine::DIGEST_CACHE_MIN;
    let (d, mut sh) = fresh(8192, None);
    let mut ops: Vec<Op> = (0..DIGEST_CACHE_MIN + 10)
        .map(|i| Op::KvPut(format!("k{i:06}").into_bytes(), vec![i as u8; 64]))
        .collect();
    ops.extend((0..20).map(|i| Op::SetAttr(format!("a{i}").into_bytes(), vec![i; 8])));
    ops.push(Op::Write {
        off: 0,
        data: block(3, 2).into(),
        crcs: None,
    });
    for k in ["x", "y"] {
        for part in ops.chunks(300) {
            one(&mut sh, key(k), part.to_vec()).unwrap();
        }
    }
    let whole = sh.digest(&key("y")).unwrap();
    let parts = |sh: &Shard, budget: usize| -> (u64, usize) {
        let mut n = 0;
        let mut step = sh.digest_begin(&key("x")).unwrap();
        loop {
            match step {
                DigestPart::Done(v) => return (v, n),
                DigestPart::More(g) => {
                    n += 1;
                    step = sh.digest_part(g, budget).unwrap();
                }
            }
        }
    };
    for budget in [1, 100, 5000, 1 << 20] {
        drop(sh);
        sh = reopen(&d);
        let (v, n) = parts(&sh, budget);
        assert_eq!(v, whole, "in parts of {budget} bytes");
        assert!(n >= 1);
        if budget == 1 {
            assert!(n > DIGEST_CACHE_MIN, "a part per entry: {n}");
        }
        assert!(
            matches!(sh.digest_begin(&key("x")), Some(DigestPart::Done(c)) if c == whole),
            "cached once done"
        );
    }
    // A change between parts: begin again.
    drop(sh);
    let mut sh = reopen(&d);
    let Some(DigestPart::More(g)) = sh.digest_begin(&key("x")) else {
        panic!("a large object is digested in parts");
    };
    let Some(DigestPart::More(g)) = sh.digest_part(g, 100) else {
        panic!("more to do");
    };
    one(&mut sh, key("x"), vec![Op::KvDel(b"k000005".to_vec())]).unwrap();
    assert!(sh.digest_part(g, 100).is_none(), "changed meanwhile");
    one(&mut sh, key("y"), vec![Op::KvDel(b"k000005".to_vec())]).unwrap();
    assert_eq!(parts(&sh, 100).0, sh.digest(&key("y")).unwrap());
    one(
        &mut sh,
        key("small"),
        vec![Op::KvPut(b"k".to_vec(), b"v".to_vec())],
    )
    .unwrap();
    assert!(matches!(
        sh.digest_begin(&key("small")),
        Some(DigestPart::Done(v)) if Some(v) == sh.digest(&key("small"))
    ));
    assert!(sh.digest_begin(&key("none")).is_none());
}

/// Snapshot versions (08-engine.md §7.2, D104): a read through layers takes
/// each block from the first version that holds it; absorbing an older
/// version moves the blocks the newer one lacks without copying, frees
/// the ones it overrides, and survives a reopen.
#[test]
fn versions_read_through_layers_and_merge_without_copying() {
    let (d, mut sh) = fresh(4096, None);
    let v = |e: u64| ObjKey::new(1, 3, Namespace::Vol, b"chunk".to_vec(), e);
    // Epoch 1 holds blocks 0..4; epoch 3 overrides 1..3 and adds 6.
    one(
        &mut sh,
        v(1),
        vec![Op::Write {
            off: 0,
            data: block(1, 4).into(),
            crcs: None,
        }],
    )
    .unwrap();
    one(
        &mut sh,
        v(3),
        vec![
            Op::Write {
                off: BLOCK as u64,
                data: block(3, 2).into(),
                crcs: None,
            },
            Op::Write {
                off: 6 * BLOCK as u64,
                data: block(3, 1).into(),
                crcs: None,
            },
        ],
    )
    .unwrap();
    // Another name, same prefix: not a version of this chunk.
    one(
        &mut sh,
        ObjKey::new(1, 3, Namespace::Vol, b"chunkX".to_vec(), 2),
        vec![Op::Touch],
    )
    .unwrap();
    assert_eq!(sh.versions(&v(0)), vec![1, 3]);
    let fills = |r: &[u8]| -> Vec<u8> { r.chunks(BLOCK).map(|b| b[0]).collect() };
    let r = sh.read_layered(&[v(3), v(1)], 0, 8 * BLOCK as u64).unwrap();
    assert_eq!(fills(&r), [1, 3, 3, 1, 0, 0, 3, 0]);
    // At epoch 2 only version 1 is visible.
    let r = sh.read_layered(&[v(1)], 0, 8 * BLOCK as u64).unwrap();
    assert_eq!(fills(&r), [1, 1, 1, 1, 0, 0, 0, 0]);
    assert!(matches!(
        sh.read_layered(&[v(9)], 0, 4096),
        Err(EngineError::NotFound)
    ));
    // Deleting the snapshot at epoch 1: version 3 absorbs version 1.
    let free = sh.stats().free_blocks;
    assert_eq!(
        one(&mut sh, v(3), vec![Op::Absorb(v(3))]),
        Err(OpError::SelfAbsorb)
    );
    one(&mut sh, v(3), vec![Op::Absorb(v(1))]).unwrap();
    assert!(sh.stat(&v(1)).is_none());
    assert_eq!(sh.versions(&v(0)), vec![3]);
    let r = sh.read(&v(3), 0, 8 * BLOCK as u64).unwrap();
    assert_eq!(
        fills(&r),
        [1, 3, 3, 1, 0, 0, 3, 0],
        "nothing seen at the head changed"
    );
    // The two overridden blocks were freed; the moved two were not copied.
    assert_eq!(sh.stats().free_blocks, free + 2);
    let r = sh.read(&v(3), 0, 8 * BLOCK as u64).unwrap();
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.read(&v(3), 0, 8 * BLOCK as u64).unwrap()[..], r[..]);
    assert_eq!(sh.stats().free_blocks, free + 2);
    assert!(sh.stat(&v(1)).is_none());
}

/// `Take` (24-pools-and-devices.md §27.5): an object moves to another key
/// whole, its blocks without a copy and its attributes and key–value
/// table with it, in a record whose size doesn't grow with them; what the
/// target held is freed; a missing source changes nothing; across a
/// reopen.
#[test]
fn take_moves_an_object_whole() {
    let (d, mut sh) = fresh(8192, None);
    let (src, dst) = (
        key("parent"),
        ObjKey::new(1, 7, Namespace::Vol, b"parent".to_vec(), 0),
    );
    let mut ops = vec![
        Op::Write {
            off: 0,
            data: block(5, 4).into(),
            crcs: None,
        },
        Op::SetAttr(b"a".to_vec(), b"1".to_vec()),
    ];
    // A table too big to copy op by op in one record.
    for i in 0..2000u32 {
        ops.push(Op::KvPut(i.to_be_bytes().to_vec(), vec![9; 200]));
    }
    for chunk in ops.chunks(200) {
        one(&mut sh, src.clone(), chunk.to_vec()).unwrap();
    }
    one(
        &mut sh,
        dst.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 2).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let free = sh.stats().free_blocks;
    assert_eq!(
        one(&mut sh, src.clone(), vec![Op::Take(src.clone())]),
        Err(OpError::SelfAbsorb)
    );
    let c = one(&mut sh, dst.clone(), vec![Op::Take(src.clone())]).unwrap();
    assert!(c.revision > 0);
    assert!(sh.stat(&src).is_none());
    assert_eq!(
        sh.stats().free_blocks,
        free + 2,
        "the target's 2 freed, none copied"
    );
    let check = |sh: &Shard| {
        let r = sh.read(&dst, 0, 4 * BLOCK as u64).unwrap();
        assert!(r.iter().all(|&b| b == 5));
        assert_eq!(
            sh.attrs(&dst).unwrap().get(&b"a"[..]).map(|v| &v[..]),
            Some(&b"1"[..])
        );
        assert_eq!(
            sh.kv_get(&dst, &1999u32.to_be_bytes()),
            Some(&[9u8; 200][..])
        );
        assert!(sh.stat(&src).is_none());
    };
    check(&sh);
    // Nothing to take: unchanged.
    one(&mut sh, dst.clone(), vec![Op::Take(src.clone())]).unwrap();
    check(&sh);
    drop(sh);
    let sh = reopen(&d);
    check(&sh);
}

/// Paged checkpoints (D105): a checkpoint writes the pages changed since
/// the last one began; pages are cut as they fill and dropped once empty,
/// and a reopen loads every page.
#[test]
fn checkpoints_write_only_the_pages_that_changed() {
    let (d, mut sh) = fresh(8192, None);
    sh.set_checkpoint_page(1024);
    let put = |sh: &mut Shard, i: u64, v: u8| {
        one(
            sh,
            key(&format!("o{i:03}")),
            vec![Op::KvPut(b"v".to_vec(), vec![v; 100])],
        )
        .unwrap();
    };
    for i in 0..200 {
        put(&mut sh, i, 1);
    }
    sh.checkpoint().unwrap();
    let st = sh.stats();
    assert!(st.checkpoint_pages > 15, "pages are cut: {st:?}");
    // A bound, length, checksum and extent per page.
    assert!(
        st.checkpoint_directory_bytes > st.checkpoint_pages * 30,
        "{st:?}"
    );
    let written = |sh: &Shard| sh.stats().checkpoint_pages_written;
    // The checkpoint above began before the puts that followed its first
    // pages; one more settles everything.
    sh.checkpoint().unwrap();
    let w = written(&sh);
    sh.checkpoint().unwrap();
    assert_eq!(written(&sh) - w, 0, "nothing changed, no page written");
    put(&mut sh, 50, 2);
    let w = written(&sh);
    sh.checkpoint().unwrap();
    assert_eq!(written(&sh) - w, 1, "one change, one page");
    // Deleting a run of objects empties pages, which are dropped.
    let pages = sh.stats().checkpoint_pages;
    for i in 100..160 {
        one(&mut sh, key(&format!("o{i:03}")), vec![Op::Delete]).unwrap();
    }
    sh.checkpoint().unwrap();
    sh.checkpoint().unwrap();
    let st = sh.stats();
    assert!(st.checkpoint_pages < pages, "empty pages dropped: {st:?}");
    let idx = sh.index().clone();
    let bounds = idx.bounds.clone();
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.index(), &idx, "reopen reproduces the index exactly");
    assert_eq!(sh.index().bounds, bounds);
    assert_eq!(sh.stats().checkpoint_pages, st.checkpoint_pages);
    assert_eq!(sh.kv_get(&key("o050"), b"v"), Some(&[2u8; 100][..]));
    assert_eq!(sh.kv_get(&key("o120"), b"v"), None);
}

/// A full shard stays usable: data that doesn't fit is refused, but the
/// checkpoints that keep the log moving still find room, so the shard
/// isn't poisoned and frees space again when objects go.
#[test]
fn a_full_shard_refuses_data_but_keeps_checkpointing() {
    let (d, mut sh) = fresh(2048, Some(64));
    sh.set_checkpoint_page(1024);
    let mut n = 0u64;
    loop {
        let k = key(&format!("f{n:04}"));
        let r = sh
            .commit(vec![OpList {
                key: k,
                ops: vec![
                    Op::Write {
                        off: 0,
                        data: block(n as u8, 1).into(),
                        crcs: None,
                    },
                    Op::KvPut(b"k".to_vec(), vec![1; 64]),
                ],
            }])
            .expect("a full shard is not poisoned");
        match r.into_iter().next().unwrap() {
            Ok(_) => n += 1,
            Err(OpError::NoSpace) => break,
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(n > 1000, "filled with {n} objects");
    // Full: more data is refused, and that doesn't poison the shard.
    let r = sh
        .commit(vec![OpList {
            key: key("new"),
            ops: vec![Op::Write {
                off: 0,
                data: block(1, 1).into(),
                crcs: None,
            }],
        }])
        .expect("not poisoned");
    assert_eq!(r[0], Err(OpError::NoSpace));
    // What frees space still goes through the log, and the log's
    // checkpoints still find room.
    let c0 = sh.stats().checkpoints;
    for i in 0..2000u64 {
        sh.commit(vec![OpList {
            key: key(&format!("f{:04}", i % n)),
            ops: vec![Op::KvDel(b"absent".to_vec())],
        }])
        .expect("checkpoints find room on a full shard")
        .pop()
        .unwrap()
        .unwrap();
    }
    assert!(sh.stats().checkpoints > c0 + 5, "{:?}", sh.stats());
    for i in 0..n / 2 {
        one(&mut sh, key(&format!("f{i:04}")), vec![Op::Delete]).unwrap();
    }
    one(
        &mut sh,
        key("again"),
        vec![Op::Write {
            off: 0,
            data: block(9, 4).into(),
            crcs: None,
        }],
    )
    .unwrap();
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.read(&key("again"), 0, 4096).unwrap()[0], 9);
}

/// A device that counts the writes and flushes made through it.
struct Counting {
    inner: Arc<MemDev>,
    writes: std::sync::atomic::AtomicU64,
}

impl Counting {
    fn count(&self) {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl BlockDev for Counting {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn read(&self, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
        self.inner.read(off, buf)
    }
    fn write(&self, off: u64, buf: &[u8]) -> std::io::Result<()> {
        self.count();
        self.inner.write(off, buf)
    }
    fn flush(&self) -> std::io::Result<()> {
        self.count();
        self.inner.flush()
    }
}

#[test]
fn commit_rounds_leave_every_write_to_their_writer() {
    // The daemon writes each round on its reactor's ring (I199): the
    // shard's own device calls would hold the reactor, so a round must
    // carry all of its upkeep too, checkpoints and deferred blocks
    // included (I281). A tiny log forces many checkpoints, small slices
    // and pages many rounds of each, and a pending limit of 0 applies
    // deferred blocks in every round.
    let mem = Arc::new(MemDev::new(4096 * BLOCK as u64));
    let plain: Arc<dyn BlockDev> = mem.clone();
    format(&plain, &cfg(1, Some(64))).unwrap();
    let counting = Arc::new(Counting {
        inner: mem.clone(),
        writes: Default::default(),
    });
    let d: Arc<dyn BlockDev> = counting.clone();
    let mut sh = open(&d).unwrap().1.pop().unwrap();
    // Opening may write a first checkpoint; from here on, nothing.
    counting
        .writes
        .store(0, std::sync::atomic::Ordering::Relaxed);
    sh.set_checkpoint_slice(256);
    sh.set_checkpoint_page(512);
    sh.set_pending_limit(0);
    let mut model: std::collections::BTreeMap<String, Vec<u8>> = Default::default();
    let mut deferred = 0;
    for round in 0..400u32 {
        let name = format!("o{}", round % 7);
        let fill = (round % 251) as u8 + 1;
        let ops = match model.get(&name) {
            None => vec![Op::Write {
                off: 0,
                data: block(fill, 16).into(),
                crcs: None,
            }],
            Some(_) if round % 23 == 0 => vec![Op::Delete],
            Some(_) => vec![Op::Write {
                off: (round as u64 % 16) * BLOCK as u64,
                data: block(fill, 1).into(),
                crcs: None,
            }],
        };
        let mut lists: std::collections::VecDeque<OpList> = vec![OpList {
            key: key(&name),
            ops: ops.clone(),
        }]
        .into();
        match &ops[0] {
            Op::Delete => {
                model.remove(&name);
            }
            Op::Write { off, data, .. } => {
                let v = model.entry(name.clone()).or_default();
                let end = *off as usize + data.len();
                if v.len() < end {
                    v.resize(end, 0);
                }
                v[*off as usize..end].copy_from_slice(data);
            }
            _ => unreachable!(),
        }
        let mut r = sh.commit_begin(&mut lists).unwrap();
        // Blocks of other objects applied in place in this round read as
        // they will be while their writes wait. (The round's own object
        // may be on extents not yet written: nothing reads it until the
        // round ends.)
        for (n, want) in model.iter().filter(|(n, _)| **n != name) {
            let got = sh.read(&key(n), 0, want.len() as u64).unwrap();
            assert!(got[..] == want[..], "{n} mid-round {round}");
        }
        let writes = r.take_writes();
        let io: Vec<(u64, &[u8])> = writes.iter().map(|(o, b)| (*o, &b[..])).collect();
        mem.write_batch(&io).unwrap();
        mem.flush().unwrap();
        if let Some(sup) = r.take_seal() {
            for (at, b) in sup {
                mem.write(at, &b).unwrap();
            }
            mem.flush().unwrap();
        }
        deferred += sh.stats().pending_blocks;
        for c in sh.commit_end(r, Ok(())).unwrap() {
            c.unwrap();
        }
        sh.commit_done();
    }
    assert_eq!(
        counting.writes.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the shard wrote or flushed in its own device calls"
    );
    let st = sh.stats();
    assert!(st.checkpoints > 5, "{st:?}");
    assert!(st.checkpoint_slices > 5, "{st:?}");
    assert!(deferred > 100, "deferred writes: {deferred}");
    drop(sh);
    let sh = reopen(&plain);
    for (n, want) in &model {
        let got = sh.read(&key(n), 0, want.len() as u64).unwrap();
        assert!(got[..] == want[..], "{n} after reopen");
    }
    assert_eq!(sh.stats().objects, model.len() as u64);
}

/// `n` blocks, each filled with a byte of its own, so a CRC filed under
/// the wrong block doesn't match it.
fn distinct(seed: u8, n: usize) -> Vec<u8> {
    (0..n)
        .flat_map(|i| [((seed as usize + i) % 250 + 1) as u8; BLOCK])
        .collect()
}

fn crcs_of(data: &[u8]) -> Option<Vec<u32>> {
    Some(data.chunks(BLOCK).map(hyperstor_codec::crc32c).collect())
}

/// A write that comes with its blocks' CRCs, already checked against the
/// data (I306), keeps each one with its block: across every run a
/// fragmented shard splits it into, through a deferred overwrite, and
/// after reopening, where reads check every block against its CRC.
#[test]
fn a_write_keeps_the_crcs_it_came_with() {
    let (d, mut sh) = fresh(1024, Some(64));
    // One-block objects until the shard is full, then every other one
    // deleted: the free space is in holes, so a large write is split.
    let mut n = 0;
    while one(
        &mut sh,
        key(&format!("f{n}")),
        vec![Op::Write {
            off: 0,
            data: block(9, 1).into(),
            crcs: None,
        }],
    )
    .is_ok()
    {
        n += 1;
    }
    for i in (0..n).step_by(2) {
        one(&mut sh, key(&format!("f{i}")), vec![Op::Delete]).unwrap();
    }
    let k = key("a");
    let data = distinct(1, 64);
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            crcs: crcs_of(&data),
            data: data.clone().into(),
        }],
    )
    .unwrap();
    assert!(
        sh.index().objects[&k].blocks.runs().len() > 1,
        "the write is split across runs"
    );
    assert_eq!(&sh.read(&k, 0, 64 * BLOCK as u64).unwrap()[..], &data[..]);
    let small = distinct(100, 2);
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 30 * BLOCK as u64,
            crcs: crcs_of(&small),
            data: small.clone().into(),
        }],
    )
    .unwrap();
    assert_eq!(sh.stats().pending_blocks, 2, "the overwrite is deferred");
    drop(sh);
    let sh = reopen(&d);
    let mut want = data;
    want[30 * BLOCK..32 * BLOCK].copy_from_slice(&small);
    assert_eq!(&sh.read(&k, 0, 64 * BLOCK as u64).unwrap()[..], &want[..]);
}

/// The engine doesn't recompute CRCs it is given: a list whose CRCs don't
/// count its blocks is refused, leaving no trace, and a block whose CRC
/// doesn't match (data damaged after it was checked) is caught on read
/// instead of being stored as good.
#[test]
fn a_write_whose_crcs_disagree_is_refused_or_caught_on_read() {
    let (_d, mut sh) = fresh(4096, None);
    let k = key("a");
    let data = distinct(1, 4);
    let mut short = crcs_of(&data).unwrap();
    short.pop();
    assert_eq!(
        one(
            &mut sh,
            k.clone(),
            vec![Op::Write {
                off: 0,
                data: data.clone().into(),
                crcs: Some(short),
            }],
        ),
        Err(OpError::Crcs)
    );
    assert!(!sh.index().objects.contains_key(&k));
    let mut wrong = crcs_of(&data).unwrap();
    wrong[2] ^= 1;
    one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: data.into(),
            crcs: Some(wrong),
        }],
    )
    .unwrap();
    assert!(matches!(
        sh.read(&k, 0, 4 * BLOCK as u64),
        Err(EngineError::Checksum { lblock: 2 })
    ));
    assert!(sh.read(&k, 0, 2 * BLOCK as u64).is_ok());
}

#[test]
fn an_aligned_write_goes_to_the_device_from_where_it_arrived() {
    // I343: a payload a node received into an aligned buffer is written
    // from that buffer, with no copy; one that isn't aligned is copied
    // into one that is.
    let (d, mut sh) = fresh(4096, None);
    let len = 256 << 10;
    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let aligned = IoBuf::aligned(AlignedBuf::from_slice(&data), len);
    let mut spaced = vec![0u8];
    spaced.extend_from_slice(&data);
    let unaligned = IoBuf::from(spaced).slice(1..len + 1);
    assert!(aligned.is_aligned() && !unaligned.is_aligned());
    for (name, payload, shared) in [("a", &aligned, true), ("u", &unaligned, false)] {
        let mut lists: std::collections::VecDeque<OpList> = vec![OpList {
            key: key(name),
            ops: vec![Op::Write {
                off: 0,
                data: payload.clone(),
                crcs: None,
            }],
        }]
        .into();
        let mut r = sh.commit_begin(&mut lists).unwrap();
        let writes = r.take_writes();
        assert!(
            writes
                .iter()
                .all(|(_, b)| (b.as_ptr() as usize).is_multiple_of(BLOCK))
        );
        let from_payload = writes.iter().any(|(_, b)| b.as_ptr() == payload.as_ptr());
        assert_eq!(from_payload, shared, "{name}");
        let io: Vec<(u64, &[u8])> = writes.iter().map(|(o, b)| (*o, &b[..])).collect();
        d.write_batch(&io).unwrap();
        d.flush().unwrap();
        for c in sh.commit_end(r, Ok(())).unwrap() {
            c.unwrap();
        }
        sh.commit_done();
        assert!(sh.read(&key(name), 0, len as u64).unwrap()[..] == data[..]);
    }
}

/// HS22 X3 (D440): on a device with metadata trees, a list whose
/// key-value key wouldn't fit the tree's keys is refused whole as too
/// large, and the shard goes on; keys that fit, and large values, are
/// kept and survive a reopen.
#[test]
fn metadata_tree_keys_past_the_limit_are_refused_and_large_values_kept() {
    let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(64 << 20));
    format(
        &dev,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 1,
            shards: 1,
            log_blocks: None,
            features: Features::with_tree(),
        },
    )
    .unwrap();
    let mut sh = open(&dev).unwrap().1.pop().unwrap();
    let key = ObjKey::new(1, 0, Namespace::Kv, b"range".to_vec(), 0);
    let big = vec![7u8; 300_000];
    let r = sh
        .commit(vec![
            OpList {
                key: key.clone(),
                ops: vec![Op::KvPut(vec![b'k'; 4000], b"v".to_vec())],
            },
            OpList {
                key: key.clone(),
                ops: vec![
                    Op::KvPut(b"small".to_vec(), b"v".to_vec()),
                    Op::KvPut(b"large".to_vec(), big.clone()),
                ],
            },
        ])
        .unwrap();
    assert!(matches!(r[0], Err(OpError::TooLarge)), "{:?}", r[0]);
    assert!(r[1].is_ok(), "{:?}", r[1]);
    sh.checkpoint().unwrap();
    drop(sh);
    let sh = open(&dev).unwrap().1.pop().unwrap();
    sh.check_tree_space().unwrap();
    let o = sh.index().objects.get(&key).unwrap();
    assert_eq!(o.kv.get(&b"large"[..]), Some(&big));
    assert_eq!(
        o.kv.get(&b"small"[..]).map(|v| v.as_slice()),
        Some(&b"v"[..])
    );
    assert_eq!(o.kv.len(), 2);
}

/// HS22 X4 (D442): with a page cache far smaller than the index, a shard
/// with trees evicts clean pages, checkpoints when dirty pages fill half
/// of it, and reads everything back, before and after a reopen.
#[test]
fn a_small_index_cache_evicts_and_checkpoints_and_loses_nothing() {
    let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(512 << 20));
    format(
        &dev,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 1,
            shards: 1,
            log_blocks: Some(4096),
            features: Features::with_tree(),
        },
    )
    .unwrap();
    let mut sh = open(&dev).unwrap().1.pop().unwrap();
    sh.set_index_cache(0);
    // 2,000 objects of 16 single blocks written apart: many leaves and
    // checksum pages, far over 1 MiB of index.
    let objs = 2000u64;
    let write = |o: u64, b: u64| OpList {
        key: ObjKey::new(
            1,
            (o % 64) as u32,
            Namespace::Vol,
            o.to_le_bytes().to_vec(),
            0,
        ),
        ops: vec![Op::Write {
            off: b * 2 * BLOCK as u64,
            data: vec![(o + b) as u8; BLOCK].into(),
            crcs: None,
        }],
    };
    for b in 0..16 {
        for chunk in (0..objs).collect::<Vec<_>>().chunks(64) {
            let r = sh
                .commit(chunk.iter().map(|&o| write(o, b)).collect())
                .unwrap();
            assert!(r.iter().all(|x| x.is_ok()));
        }
    }
    let check = |sh: &Shard| {
        for o in (0..objs).step_by(37) {
            let l = write(o, 7);
            let got = sh.read(&l.key, 7 * 2 * BLOCK as u64, BLOCK as u64).unwrap();
            assert!(got.iter().all(|&x| x == (o + 7) as u8), "object {o}");
        }
    };
    check(&sh);
    let (_, reads, evictions, cached, _) = sh.index_cache_stats();
    assert!(evictions > 1000 && reads > 1000, "{evictions} {reads}");
    assert!(cached <= 1 << 20, "the cache holds {cached} bytes");
    assert!(sh.stats().checkpoints > 1);
    drop(sh);
    let mut sh = open(&dev).unwrap().1.pop().unwrap();
    sh.set_index_cache(0);
    sh.check_tree_space().unwrap();
    check(&sh);
}

/// A run longer than the tree's page reserve covers in checksum-table
/// pages (about 2 GiB) converts: the reserve is topped up within a run,
/// not only between runs (HS22 X4d, prism2's device 2).
#[test]
#[ignore = "takes 5 GiB of memory: cargo test --release -- --ignored"]
fn a_run_of_gigabytes_converts_to_the_tree() {
    let blocks = 1_300_000u64; // 5.0 GiB
    let d = dev(blocks);
    format(&d, &cfg(1, None)).unwrap();
    let mut sh = open(&d).unwrap().1.pop().unwrap();
    let k = key("long");
    let mib = 256u64;
    let n = 1_150_000 / mib; // 4.4 GiB in 1 MiB writes, one long run
    for i in 0..n {
        one(
            &mut sh,
            k.clone(),
            vec![Op::Write {
                off: i * mib * BLOCK as u64,
                data: block((i % 251) as u8, mib as usize).into(),
                crcs: None,
            }],
        )
        .unwrap();
    }
    sh.checkpoint().unwrap();
    drop(sh);
    let (_, mut shards) = convert_to_tree(&d).unwrap();
    let sh = shards.pop().unwrap();
    assert!(sh.has_meta_tree());
    for i in [0, n / 2, n - 1] {
        let r = sh.read(&k, i * mib * BLOCK as u64, BLOCK as u64).unwrap();
        assert_eq!(r[0], (i % 251) as u8, "MiB {i}");
    }
    drop(sh);
    let sh = reopen(&d);
    let r = sh
        .read(&k, (n - 1) * mib * BLOCK as u64, BLOCK as u64)
        .unwrap();
    assert_eq!(r[0], ((n - 1) % 251) as u8);
}

/// Many objects with fragmented maps, shaped like a pilot NVMe device
/// (about 10 runs an object), convert; prints the time it takes, to
/// estimate a node's downtime (`HS_CONVERT_OBJECTS`, 20,000 by default).
#[test]
#[ignore = "takes minutes and GiB of memory: cargo test --release -- --ignored --nocapture"]
fn many_fragmented_objects_convert_to_the_tree() {
    convert_many(cfg(1, None), "from format 2");
}

/// The same from format 5 to 6 (D452): both trees built again, with their
/// links' checksums; how long a pilot device's conversion takes.
#[test]
#[ignore = "takes minutes and GiB of memory: cargo test --release -- --ignored --nocapture"]
fn many_fragmented_objects_convert_from_format_5_to_6() {
    convert_many(
        DeviceConfig {
            features: format_5(),
            ..cfg(1, None)
        },
        "from format 5",
    );
}

fn convert_many(config: DeviceConfig, from: &str) {
    let objects: u64 = std::env::var("HS_CONVERT_OBJECTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000);
    let per = 10u64;
    let d = dev(objects * per * 2 + 300_000);
    format(&d, &config).unwrap();
    let mut sh = open(&d).unwrap().1.pop().unwrap();
    let t = std::time::Instant::now();
    for o in 0..objects {
        // Every other block of the object: ten separate runs.
        let lists: Vec<OpList> = (0..per)
            .map(|b| OpList {
                key: key(&format!("o{o}")),
                ops: vec![Op::Write {
                    off: 2 * b * BLOCK as u64,
                    data: block((o % 251) as u8, 1).into(),
                    crcs: None,
                }],
            })
            .collect();
        for r in sh.commit(lists).unwrap() {
            r.unwrap();
        }
    }
    sh.checkpoint().unwrap();
    eprintln!(
        "{objects} objects, {} runs written in {:?}",
        objects * per,
        t.elapsed()
    );
    drop(sh);
    let t = std::time::Instant::now();
    let (_, mut shards) = convert_to_tree(&d).unwrap();
    eprintln!("converted {from} in {:?}", t.elapsed());
    let mut sh = shards.pop().unwrap();
    assert!(sh.has_meta_tree() && sh.has_child_crcs());
    let t = std::time::Instant::now();
    let n = sh.index_scrub_start().unwrap();
    eprintln!("deep scrub listed {n} index pages in {:?}", t.elapsed());
    for o in [0, objects / 2, objects - 1] {
        let r = sh
            .read(
                &key(&format!("o{o}")),
                2 * (per - 1) * BLOCK as u64,
                BLOCK as u64,
            )
            .unwrap();
        assert_eq!(r[0], (o % 251) as u8, "object {o}");
    }
    drop(sh);
    let t = std::time::Instant::now();
    let mut sh = reopen(&d);
    eprintln!("opened again in {:?}", t.elapsed());
    // What a pass of deep scrub holds the shard for to list the index,
    // its cache as opening left it, and what reading every page takes.
    let t = std::time::Instant::now();
    let reads = sh.index_cache_stats().1;
    let n = sh.index_scrub_start().unwrap();
    let read = sh.index_cache_stats().1 - reads;
    eprintln!(
        "after opening, listed {n} index pages in {:?}, reading {read} from the device",
        t.elapsed()
    );
    // Only inner pages are read to list, about one in a hundred.
    assert!(read * 50 < n as u64, "{read} pages read to list {n}");
    let t = std::time::Instant::now();
    let mut i = 0;
    while i < sh.index_scrub_list().len() {
        assert!(sh.scrub_index_page(i).unwrap().is_none());
        i += 1;
    }
    eprintln!("scrubbed every page ({i}) in {:?}", t.elapsed());
}

/// An object whose keys and values take thousands of metadata pages (a
/// bucket's index, say), and one value of several MiB, convert: the
/// tree's page reserve is topped up as they go in, not once an object
/// (prism2's device 2's second attempt).
#[test]
fn an_object_with_many_keys_converts_to_the_tree() {
    let (d, mut sh) = fresh(200_000, None);
    let k = key("index");
    let n = 60_000u32;
    for start in (0..n).step_by(1000) {
        let ops = (start..start + 1000)
            .map(|i| {
                Op::KvPut(
                    format!("entry-{i:08}").into_bytes(),
                    vec![(i % 251) as u8; 100],
                )
            })
            .collect();
        one(&mut sh, k.clone(), ops).unwrap();
    }
    let big = key("big");
    one(
        &mut sh,
        big.clone(),
        vec![Op::KvPut(b"v".to_vec(), vec![7; 6 << 20])],
    )
    .unwrap();
    sh.checkpoint().unwrap();
    drop(sh);
    let (_, mut shards) = convert_to_tree(&d).unwrap();
    let sh = shards.pop().unwrap();
    assert!(sh.has_meta_tree());
    drop(sh);
    let sh = reopen(&d);
    for i in [0, n / 2, n - 1] {
        let v = sh
            .kv_get(&k, format!("entry-{i:08}").as_bytes())
            .expect("kept");
        assert_eq!(v, &[(i % 251) as u8; 100][..], "entry {i}");
    }
    assert_eq!(sh.kv_get(&big, b"v").expect("kept").len(), 6 << 20);
    // And on the tree, a round that writes as much.
    let mut sh = sh;
    one(
        &mut sh,
        big.clone(),
        vec![Op::KvPut(b"w".to_vec(), vec![8; 6 << 20])],
    )
    .unwrap();
    sh.checkpoint().unwrap();
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.kv_get(&big, b"w").expect("kept"), &[8; 6 << 20][..]);
}

/// Digests of objects in the tree are kept until the object changes
/// (I490), and agree with the same object's digest on a device without
/// the tree after every kind of change.
#[test]
fn digests_in_the_tree_are_kept_and_follow_every_change() {
    let mk = |features: Features| {
        let d = dev(20_000);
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
    let k = key("vol");
    let steps: Vec<Vec<Op>> = vec![
        vec![Op::Write {
            off: 0,
            data: block(1, 8).into(),
            crcs: None,
        }],
        // Out of order, one block at a time.
        vec![Op::Write {
            off: 5 * BLOCK as u64,
            data: block(2, 1).into(),
            crcs: None,
        }],
        vec![Op::Write {
            off: 2 * BLOCK as u64,
            data: block(3, 1).into(),
            crcs: None,
        }],
        vec![Op::Zero {
            off: 3 * BLOCK as u64,
            len: BLOCK as u64,
        }],
        vec![Op::Truncate(6 * BLOCK as u64)],
        vec![Op::SetAttr(b"a".to_vec(), b"1".to_vec())],
        vec![Op::KvPut(b"k".to_vec(), b"v".to_vec())],
        vec![Op::Write {
            off: 5 * BLOCK as u64,
            data: block(4, 1).into(),
            crcs: None,
        }],
    ];
    let mut seen = std::collections::HashSet::new();
    for (i, ops) in steps.into_iter().enumerate() {
        one(&mut runs, k.clone(), ops.clone()).unwrap();
        one(&mut tree, k.clone(), ops).unwrap();
        let d = tree.digest(&k).unwrap();
        assert_eq!(d, runs.digest(&k).unwrap(), "step {i}");
        assert_eq!(tree.digest(&k), Some(d), "kept, step {i}");
        assert!(seen.insert(d), "step {i} changed the digest");
    }
    let d = tree.digest(&k);
    tree.checkpoint().unwrap();
    drop(tree);
    assert_eq!(reopen(&td).digest(&k), d, "the same after reopening");
}

/// An object's runs read from the tree, checksums and all, are the runs
/// it had before converting, for objects written out of order across
/// table pages (I491: a range's checksums are read a page at a time).
#[test]
fn runs_read_from_the_tree_match_the_runs_before_converting() {
    let (d, mut sh) = fresh(200_000, None);
    let objects = 200u64;
    // Interleaved writes of 1–40 blocks: runs that cross table pages
    // (1,020 checksums a page) at every offset.
    for r in 0..12u64 {
        let lists: Vec<OpList> = (0..objects)
            .map(|o| OpList {
                key: key(&format!("o{o}")),
                ops: vec![Op::Write {
                    off: r * 64 * BLOCK as u64,
                    data: block(((o + r) % 251) as u8, (1 + (o * 7 + r) % 40) as usize).into(),
                    crcs: None,
                }],
            })
            .collect();
        for x in sh.commit(lists).unwrap() {
            x.unwrap();
        }
    }
    sh.checkpoint().unwrap();
    let before: Vec<_> = (0..objects)
        .map(|o| sh.digest(&key(&format!("o{o}"))).unwrap())
        .collect();
    drop(sh);
    let (_, mut shards) = convert_to_tree(&d).unwrap();
    let sh = shards.pop().unwrap();
    for (o, b) in before.iter().enumerate() {
        assert_eq!(sh.digest(&key(&format!("o{o}"))), Some(*b), "object {o}");
    }
}

/// The features of a format-4 device: both trees, ranges' checksums in
/// the table (D434).
fn format_4() -> Features {
    let mut f = format_5();
    f.incompat &= !INCOMPAT_LEAF_CRCS;
    f
}

/// The features of a format-5 device: checksums in the leaves (D449),
/// none in the links between pages (D452).
fn format_5() -> Features {
    let mut f = Features::with_tree();
    f.incompat &= !INCOMPAT_CHILD_CRCS;
    f
}

fn dev_with(blocks: u64, features: Features) -> (Arc<dyn BlockDev>, Shard) {
    let d = dev(blocks);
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
}

/// Writes at random, long and short, to `objects` objects on each shard,
/// the same writes on all.
fn same_writes(shards: &mut [&mut Shard], objects: u64, writes: u64) {
    let mut x = 12345u64;
    let mut rnd = |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    for i in 0..writes {
        let o = rnd(objects);
        let len = 1 + rnd(if i < writes / 10 { 900 } else { 6 });
        let off = rnd(1024 - len.min(1023));
        let fill = (i % 251) as u8;
        for sh in shards.iter_mut() {
            one(
                sh,
                key(&format!("o{o}")),
                vec![Op::Write {
                    off: off * BLOCK as u64,
                    data: block(fill, len as usize).into(),
                    crcs: None,
                }],
            )
            .unwrap();
        }
        if i % 500 == 499 {
            for sh in shards.iter_mut() {
                sh.checkpoint().unwrap();
            }
        }
    }
}

/// Format 5 keeps a range's checksums in its leaf (D449), and format 6
/// also every link's page's checksum (D452): objects written at random
/// read back and digest as on a device without the tree and as on format
/// 4, before and after reopening; their trees have no table pages.
#[test]
fn format_5_reads_and_digests_as_runs_and_format_4() {
    let (_, mut runs) = dev_with(100_000, Features::current());
    let (_, mut four) = dev_with(100_000, format_4());
    let (d5, mut five) = dev_with(100_000, format_5());
    let (d6, mut six) = dev_with(100_000, Features::with_tree());
    assert!(five.has_leaf_crcs() && !four.has_leaf_crcs());
    assert!(six.has_child_crcs() && !five.has_child_crcs());
    same_writes(&mut [&mut runs, &mut four, &mut five, &mut six], 40, 3000);
    let check = |five: &Shard| {
        for o in 0..40 {
            let k = key(&format!("o{o}"));
            assert_eq!(five.digest(&k), runs.digest(&k), "object {o}");
            assert_eq!(five.digest(&k), four.digest(&k), "object {o}");
            let a = runs.read(&k, 0, 1024 * BLOCK as u64).unwrap();
            let b = five.read(&k, 0, 1024 * BLOCK as u64).unwrap();
            assert!(a[..] == b[..], "object {o} reads the same");
        }
        five.check_tree_space().unwrap();
    };
    for (d, mut sh, six) in [(d5, five, false), (d6, six, true)] {
        check(&sh);
        sh.checkpoint().unwrap();
        drop(sh);
        let sh = reopen(&d);
        assert!(sh.has_leaf_crcs());
        assert_eq!(sh.has_child_crcs(), six);
        check(&sh);
    }
}

/// A format-5 device converts to format 6 (D452): new trees whose links
/// carry their pages' checksums, built from the old ones with object
/// numbers, metadata and a value in overflow pages kept; the old trees'
/// pages are free again; the data reads and digests as before, after
/// reopening too; converting again changes nothing; deep scrub then reads
/// every page of the new trees and finds them all as their parents name
/// them.
#[test]
fn a_format_5_device_converts_to_format_6() {
    let (_, mut runs) = dev_with(100_000, Features::current());
    let (d, mut five) = dev_with(100_000, format_5());
    same_writes(&mut [&mut runs, &mut five], 40, 2000);
    let big: Vec<u8> = (0..20_000u32).map(|i| (i * 7) as u8).collect();
    for sh in [&mut runs, &mut five] {
        one(
            sh,
            key("o3"),
            vec![
                Op::KvPut(b"k".to_vec(), b"v".to_vec()),
                Op::KvPut(b"big".to_vec(), big.clone()),
                Op::SetAttr(b"a".to_vec(), b"1".to_vec()),
            ],
        )
        .unwrap();
    }
    five.checkpoint().unwrap();
    let free5 = five.stats().free_blocks;
    drop(five);
    let (info, mut shards) = convert_to_tree(&d).unwrap();
    assert!(info.features.child_crcs());
    let six = shards.pop().unwrap();
    assert!(six.has_child_crcs() && six.has_leaf_crcs());
    let check = |six: &Shard| {
        for o in 0..40 {
            let k = key(&format!("o{o}"));
            assert_eq!(six.digest(&k), runs.digest(&k), "object {o}");
            let a = runs.read(&k, 0, 1024 * BLOCK as u64).unwrap();
            let b = six.read(&k, 0, 1024 * BLOCK as u64).unwrap();
            assert!(a[..] == b[..], "object {o} reads the same");
        }
        assert_eq!(six.kv_get(&key("o3"), b"k"), Some(&b"v"[..]));
        assert_eq!(six.kv_get(&key("o3"), b"big"), Some(&big[..]));
        six.check_tree_space().unwrap();
    };
    check(&six);
    // The old trees went back to free space: the new ones are about as
    // large (a few more inner pages for 4 bytes a link).
    let free6 = six.stats().free_blocks;
    assert!(free6 + 400 >= free5, "free {free5} before, {free6} after");
    drop(six);
    let mut six = reopen(&d);
    assert!(six.has_child_crcs());
    check(&six);
    let (_, mut again) = {
        drop(six);
        convert_to_tree(&d).unwrap()
    };
    six = again.pop().unwrap();
    check(&six);
    let n = six.index_scrub_start().unwrap();
    assert!(n > 10, "{n} index pages");
    let mut i = 0;
    while i < six.index_scrub_list().len() {
        six.scrub_index_page(i).unwrap();
        i += 1;
    }
    // The value in overflow pages joined the list as its leaf was read,
    // and every link carries its page's checksum.
    assert!(i >= n + 5, "{i} pages scrubbed, {n} listed at the start");
    assert!(six.index_scrub_list().iter().all(|l| l.want.is_some()));
    assert_eq!(six.stats().index_damage, 0);
}

/// Pages the trees replaced since the last checkpoint are still what it
/// names, and what recovery reads after a crash; no current page links to
/// them. Deep scrub reads them against their own checksums, and one found
/// damaged is made unneeded by a checkpoint written at once (D453), so
/// the shard reopens and reads back: without that, the reopen meets the
/// damage.
#[test]
fn deep_scrub_makes_a_damaged_replaced_page_unneeded() {
    for scrub in [false, true] {
        let (d, mut sh) = dev_with(100_000, Features::with_tree());
        same_writes(&mut [&mut sh], 40, 1500);
        sh.checkpoint().unwrap();
        // Changes after the checkpoint: pages it names are replaced.
        one(
            &mut sh,
            key("o3"),
            vec![Op::SetAttr(b"a".to_vec(), b"2".to_vec())],
        )
        .unwrap();
        for o in 0..40 {
            one(
                &mut sh,
                key(&format!("o{o}")),
                vec![Op::Write {
                    off: 0,
                    data: block(7, 1).into(),
                    crcs: None,
                }],
            )
            .unwrap();
        }
        sh.index_scrub_start().unwrap();
        let held: Vec<u64> = sh
            .index_scrub_list()
            .iter()
            .filter(|l| l.want.is_none())
            .map(|l| l.pno)
            .collect();
        assert!(!held.is_empty(), "pages the checkpoint names were replaced");
        // Every one of them damaged on the device.
        for &p in &held {
            let mut b = vec![0u8; BLOCK];
            d.read(p * BLOCK as u64, &mut b).unwrap();
            b[200] ^= 0xff;
            d.write(p * BLOCK as u64, &b).unwrap();
        }
        if scrub {
            let mut i = 0;
            while i < sh.index_scrub_list().len() {
                sh.scrub_index_page(i).unwrap();
                i += 1;
            }
            let st = sh.stats();
            assert!(
                st.index_damage >= 1 && st.index_checkpointed == st.index_damage,
                "{st:?}"
            );
        }
        // A crash: what the last checkpoint names is opened.
        drop(sh);
        let r = open(&d).and_then(|(_, mut v)| {
            let sh = v.pop().unwrap();
            for o in 0..40 {
                let b = sh.read(&key(&format!("o{o}")), 0, BLOCK as u64)?;
                assert_eq!(b[0], 7, "object {o}");
            }
            Ok(())
        });
        assert_eq!(r.is_ok(), scrub, "{r:?}");
    }
}

/// A page the pass listed as current that a write replaces before scrub
/// reaches it is then named only by the last checkpoint, which recovery
/// reads after a crash: found damaged, it is made unneeded by a
/// checkpoint (D453), not passed over as moved on.
#[test]
fn deep_scrub_checks_a_page_replaced_after_the_pass_began() {
    let (d, mut sh) = dev_with(100_000, Features::with_tree());
    same_writes(&mut [&mut sh], 40, 1500);
    sh.checkpoint().unwrap();
    sh.index_scrub_start().unwrap();
    let current: std::collections::BTreeSet<u64> = sh
        .index_scrub_list()
        .iter()
        .filter(|l| l.want.is_some())
        .map(|l| l.pno)
        .collect();
    // Writes after the list: leaves it named as current are replaced.
    for o in 0..40 {
        one(
            &mut sh,
            key(&format!("o{o}")),
            vec![Op::Write {
                off: 0,
                data: block(9, 1).into(),
                crcs: None,
            }],
        )
        .unwrap();
    }
    let mut struck = 0;
    for i in 0..sh.index_scrub_list().len() {
        let p = sh.index_scrub_list()[i].pno;
        if current.contains(&p) && sh.index_scrub_list()[i].want.is_some() {
            let mut b = vec![0u8; BLOCK];
            d.read(p * BLOCK as u64, &mut b).unwrap();
            // Only pages the writes replaced: still on the device as the
            // last checkpoint wrote them.
            let mut now = vec![0u8; BLOCK];
            d.read(p * BLOCK as u64, &mut now).unwrap();
            if b[2] == 1 {
                b[300] ^= 0xff;
                d.write(p * BLOCK as u64, &b).unwrap();
                struck += 1;
            }
        }
    }
    assert!(struck > 0);
    let mut i = 0;
    let mut repairs = Vec::new();
    while i < sh.index_scrub_list().len() {
        // A leaf damaged and still current with no cached copy would fail
        // the shard; these are all in the cache or replaced.
        repairs.push(sh.scrub_index_page(i).unwrap());
        i += 1;
    }
    assert!(
        repairs.contains(&Some(IndexRepair::Checkpointed)),
        "{:?}",
        sh.stats()
    );
    let st = sh.stats();
    assert_eq!(st.index_damage, st.index_rewritten + st.index_checkpointed);
    drop(sh);
    // A crash: what the last checkpoint names opens and reads back.
    let sh = reopen(&d);
    for o in 0..40 {
        assert_eq!(
            sh.read(&key(&format!("o{o}")), 0, BLOCK as u64).unwrap()[0],
            9
        );
    }
}

/// A metadata leaf changed since the last checkpoint isn't on the device
/// yet, but the value chains it names may be: an object's large value
/// under a record rewritten on every write. Deep scrub takes the leaf's
/// links from the cache and still reads those overflow pages (D452), so
/// one damaged on the device is found and written back.
#[test]
fn deep_scrub_reads_the_values_of_a_leaf_changed_since_the_checkpoint() {
    let (d, mut sh) = dev_with(100_000, Features::with_tree());
    let big: Vec<u8> = (0..30_000u32).map(|i| (i * 13) as u8).collect();
    one(
        &mut sh,
        key("o1"),
        vec![Op::KvPut(b"big".to_vec(), big.clone())],
    )
    .unwrap();
    sh.checkpoint().unwrap();
    // The record changes: its leaf is a fresh copy until the next
    // checkpoint, the value's overflow pages unchanged on the device.
    one(
        &mut sh,
        key("o1"),
        vec![Op::Write {
            off: 0,
            data: block(3, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    // Every overflow page on the device damaged (freed ones harmless).
    let mut struck = 0;
    let mut b = vec![0u8; BLOCK];
    for p in 0..100_000u64 {
        d.read(p * BLOCK as u64, &mut b).unwrap();
        if b[..3] == [b'H', b'X', 8] {
            b[500] ^= 0xff;
            d.write(p * BLOCK as u64, &b).unwrap();
            struck += 1;
        }
    }
    assert!(struck >= 7, "{struck} overflow pages");
    sh.index_scrub_start().unwrap();
    let mut i = 0;
    while i < sh.index_scrub_list().len() {
        sh.scrub_index_page(i).unwrap();
        i += 1;
    }
    let st = sh.stats();
    assert!(st.index_damage >= 7, "{st:?}");
    assert_eq!(st.index_damage, st.index_rewritten, "{st:?}");
    sh.checkpoint().unwrap();
    drop(sh);
    let sh = reopen(&d);
    assert_eq!(sh.kv_get(&key("o1"), b"big"), Some(&big[..]));
}

/// Deep scrub of the index while the trees keep changing (D452): between
/// the list a pass starts with and the read of each page, writes and
/// checkpoints move pages, free them and reuse their places for others,
/// and metadata grows value chains. None of that is damage: every page is
/// looked up again before it is counted, so a busy shard's pass finds
/// nothing, with its cache as large as the index or small enough that
/// pages come and go.
#[test]
fn deep_scrub_of_a_changing_index_finds_no_damage() {
    for cache in [None, Some(64 * BLOCK as u64)] {
        let (_, mut sh) = dev_with(300_000, Features::with_tree());
        if let Some(c) = cache {
            sh.set_index_cache(c);
        }
        same_writes(&mut [&mut sh], 200, 8000);
        sh.checkpoint().unwrap();
        // HS_SCRUB_PASSES runs more, for a longer check.
        let passes: u32 = std::env::var("HS_SCRUB_PASSES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);
        for pass in 0..passes {
            sh.index_scrub_start().unwrap();
            let mut i = 0;
            let mut x = 7u64 + pass as u64;
            while i < sh.index_scrub_list().len() {
                assert!(
                    sh.scrub_index_page(i).unwrap().is_none(),
                    "pass {pass} page {i}"
                );
                i += 1;
                // Writes between pages, and now and then a checkpoint, so
                // pages listed are replaced, freed and taken again.
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let o = (x >> 33) % 200;
                let ops = if i % 7 == 0 {
                    // A value long enough for overflow pages, replaced.
                    vec![Op::KvPut(b"big".to_vec(), vec![(i % 251) as u8; 9_000])]
                } else {
                    vec![Op::Write {
                        off: ((x >> 40) % 1000) * BLOCK as u64,
                        data: block((i % 251) as u8, 1 + (x >> 50) as usize % 8).into(),
                        crcs: None,
                    }]
                };
                one(&mut sh, key(&format!("o{o}")), ops).unwrap();
                if i % 10 == 0 {
                    sh.checkpoint().unwrap();
                }
            }
            assert!(i > 300, "pass {pass}: {i} pages");
        }
        let st = sh.stats();
        assert_eq!(
            (st.index_damage, st.index_rewritten, st.index_checkpointed),
            (0, 0, 0),
            "cache {cache:?}"
        );
        sh.checkpoint().unwrap();
        sh.check_tree_space().unwrap();
    }
}

/// Deep scrub of the index (D452, D453): an index page whose last write
/// was lost leaves an older page of the same shard in its place, sealed
/// for that place. On format 5 deep scrub passes it, as reads would. On
/// format 6 the checksum its parent records refuses it: where the cache
/// holds the page as its parent names it, scrub writes it back and the
/// shard goes on; where it doesn't, the shard fails (D268) rather than
/// read stale mappings.
#[test]
fn deep_scrub_finds_a_stale_index_page_only_with_child_checksums() {
    for (features, six, cached) in [
        (format_5(), false, true),
        (Features::with_tree(), true, true),
        (Features::with_tree(), true, false),
    ] {
        let (d, mut sh) = dev_with(100_000, features);
        same_writes(&mut [&mut sh], 40, 1500);
        sh.checkpoint().unwrap();
        sh.index_scrub_start().unwrap();
        let image = |pno: u64| {
            let mut b = vec![0u8; BLOCK];
            d.read(pno * BLOCK as u64, &mut b).unwrap();
            b
        };
        let before: std::collections::BTreeMap<u64, Vec<u8>> = sh
            .index_scrub_list()
            .iter()
            .map(|l| (l.pno, image(l.pno)))
            .collect();
        // More writes, so copy-on-write puts new pages where old ones were.
        same_writes(&mut [&mut sh], 40, 1500);
        sh.checkpoint().unwrap();
        sh.index_scrub_start().unwrap();
        // A leaf (named, not read, by the listing), so that without the
        // cache only scrub's own read meets it.
        let pno = sh
            .index_scrub_list()
            .iter()
            .map(|l| l.pno)
            .find(|&p| {
                before
                    .get(&p)
                    .is_some_and(|b| *b != image(p) && b[2] == 1 && image(p)[2] == 1)
            })
            .expect("a leaf written again in place of an older one");
        let good = image(pno);
        if !cached {
            // A restart since: opening reads no block-map leaf, so the
            // node's memory doesn't hold it.
            drop(sh);
            d.write(pno * BLOCK as u64, &before[&pno]).unwrap();
            sh = reopen(&d);
        } else {
            // Its last write was lost: the older page is still there.
            d.write(pno * BLOCK as u64, &before[&pno]).unwrap();
        }
        sh.index_scrub_start().unwrap();
        let mut j = 0;
        let r: Result<Vec<Option<IndexRepair>>, _> = std::iter::from_fn(|| {
            (j < sh.index_scrub_list().len()).then(|| {
                j += 1;
                sh.scrub_index_page(j - 1)
            })
        })
        .collect();
        let st = sh.stats();
        match (six, cached) {
            (false, _) => {
                assert!(
                    r.unwrap().iter().all(|x| x.is_none()),
                    "format 5 can't tell"
                );
                assert_eq!(st.index_damage, 0);
            }
            (true, true) => {
                assert_eq!(
                    r.unwrap()
                        .iter()
                        .filter(|x| **x == Some(IndexRepair::Rewritten))
                        .count(),
                    1
                );
                assert_eq!((st.index_damage, st.index_rewritten), (1, 1));
                assert!(image(pno) == good, "written back as its parent names it");
                sh.checkpoint().expect("the shard goes on");
                drop(sh);
                let sh = reopen(&d);
                sh.check_tree_space().unwrap();
            }
            (true, false) => {
                let e = r.expect_err("format 6 refuses the stale page");
                assert!(
                    e.to_string().contains("not the page its parent names"),
                    "{e}"
                );
                assert_eq!((st.index_damage, st.index_rewritten), (1, 0));
                assert!(sh.checkpoint().is_err(), "the shard has failed");
            }
        }
    }
}

/// A format-4 device converts to format 5 (D451): a new block-map tree
/// built from the old one, with the table's checksums, object numbers
/// and metadata kept; the old tree's pages are free again; the data reads
/// and digests as before, after reopening too; converting again changes
/// nothing.
#[test]
fn a_format_4_device_converts_to_format_5() {
    let (_, mut runs) = dev_with(100_000, Features::current());
    let (d, mut four) = dev_with(100_000, format_4());
    same_writes(&mut [&mut runs, &mut four], 40, 2000);
    for sh in [&mut runs, &mut four] {
        one(
            sh,
            key("o3"),
            vec![
                Op::KvPut(b"k".to_vec(), b"v".to_vec()),
                Op::SetAttr(b"a".to_vec(), b"1".to_vec()),
            ],
        )
        .unwrap();
    }
    four.checkpoint().unwrap();
    let free4 = four.stats().free_blocks;
    drop(four);
    let (info, mut shards) = convert_to_tree(&d).unwrap();
    assert!(info.features.leaf_crcs() && info.features.child_crcs());
    let five = shards.pop().unwrap();
    assert!(five.has_leaf_crcs() && five.has_meta_tree() && five.has_child_crcs());
    let check = |five: &Shard| {
        for o in 0..40 {
            let k = key(&format!("o{o}"));
            assert_eq!(five.digest(&k), runs.digest(&k), "object {o}");
            let a = runs.read(&k, 0, 1024 * BLOCK as u64).unwrap();
            let b = five.read(&k, 0, 1024 * BLOCK as u64).unwrap();
            assert!(a[..] == b[..], "object {o} reads the same");
        }
        assert_eq!(five.kv_get(&key("o3"), b"k"), Some(&b"v"[..]));
        five.check_tree_space().unwrap();
    };
    check(&five);
    // The old tree and its table went back to free space (the new
    // leaves hold the checksums instead: within a few hundred blocks).
    let free5 = five.stats().free_blocks;
    assert!(free5 + 400 >= free4, "free {free4} before, {free5} after");
    drop(five);
    let five = reopen(&d);
    assert!(five.has_leaf_crcs());
    check(&five);
    // Reopened, the tree's page reserve is refilled to its size: within
    // what it may hold, nothing lost.
    let after = five.stats().free_blocks;
    assert!(
        after.abs_diff(free5) <= 4 * 1024,
        "free {free5}, after reopening {after}"
    );
    drop(five);
    let (_, mut again) = convert_to_tree(&d).unwrap();
    check(&again.pop().unwrap());
}

/// A backfill push replaces an object whole (`Delete`, then its data and
/// keys). Deleting an object whose key-value table fills many leaves
/// rewrites each of them, though the round's reserve of tree pages is
/// sized from what the list writes; each shape here commits and leaves
/// the shard usable, on formats 4 and 5 (checked for the pilot's failed
/// devices, 2026-12-04, I513).
#[test]
fn deleting_large_objects_on_the_tree_stays_within_the_reserve() {
    for features in [format_4(), Features::with_tree()] {
        let (_d, mut sh) = dev_with(400_000, features);
        let k = key("table");
        let n = 40_000u32;
        for start in (0..n).step_by(2000) {
            let ops = (start..start + 2000)
                .map(|i| {
                    Op::KvPut(
                        format!("entry-{i:08}").into_bytes(),
                        vec![(i % 251) as u8; 200],
                    )
                })
                .collect();
            one(&mut sh, k.clone(), ops).unwrap();
        }
        let blocks = key("blocks");
        one(
            &mut sh,
            blocks.clone(),
            vec![Op::Write {
                off: 0,
                data: block(3, 16_384).into(),
                crcs: None,
            }],
        )
        .unwrap();
        sh.checkpoint().unwrap();
        // A push of each: the old copy deleted, the new one written.
        let push = |k: &ObjKey, ops: Vec<Op>| OpList {
            key: k.clone(),
            ops,
        };
        let mut kv: Vec<Op> = vec![Op::Delete];
        kv.extend((0..100u32).map(|i| Op::KvPut(format!("new-{i}").into_bytes(), vec![1; 100])));
        let r = sh.commit(vec![
            push(&k, kv),
            push(
                &blocks,
                vec![
                    Op::Delete,
                    Op::Write {
                        off: 0,
                        data: block(4, 8).into(),
                        crcs: None,
                    },
                ],
            ),
            push(
                &key("other"),
                vec![Op::KvDelRange(Vec::new(), vec![0xff; 8])],
            ),
        ]);
        let r = r.unwrap_or_else(|e| panic!("{features:?}: the shard failed: {e}"));
        assert!(r.iter().all(|x| x.is_ok()), "{features:?}: {r:?}");
        one(
            &mut sh,
            key("after"),
            vec![Op::KvPut(b"a".to_vec(), b"b".to_vec())],
        )
        .unwrap();
        sh.check_tree_space().unwrap();
    }
}

/// I513: a list that needs more tree pages than the device has free is
/// refused (`NoSpace`), and the shard stays up: it reads, commits what fits
/// and opens again. It used to fail the shard, which took every PG on the
/// device down.
#[test]
fn a_full_tree_device_refuses_the_list_not_the_shard() {
    for features in [format_4(), Features::with_tree()] {
        let (d, mut sh) = dev_with(60_000, features);
        let k = key("kept");
        one(
            &mut sh,
            k.clone(),
            vec![Op::KvPut(b"a".to_vec(), b"b".to_vec())],
        )
        .unwrap();
        // Fill the data space until writes are refused, in large writes
        // and then single blocks.
        let mut i = 0;
        let mut size = 256;
        loop {
            let w = Op::Write {
                off: 0,
                data: block(5, size).into(),
                crcs: None,
            };
            match sh.commit(vec![OpList {
                key: key(&format!("fill{i}")),
                ops: vec![w],
            }]) {
                Ok(mut r) => {
                    if r.pop().unwrap().is_err() {
                        if size == 1 {
                            break;
                        }
                        size = 1;
                    }
                }
                Err(e) => panic!("{features:?}: the shard failed while filling: {e}"),
            }
            i += 1;
            assert!(i < 100_000, "never full");
        }
        let free = sh.stats().free_blocks;
        eprintln!("{features:?}: {free} blocks free, {i} writes");
        // A value of 2 MiB needs more tree pages than the reserve holds and
        // the device has free.
        let r = sh
            .commit(vec![
                OpList {
                    key: key("big"),
                    ops: vec![Op::KvPut(b"v".to_vec(), vec![7; 2 << 20])],
                },
                OpList {
                    key: k.clone(),
                    ops: vec![Op::RmAttr(b"none".to_vec())],
                },
            ])
            .unwrap_or_else(|e| panic!("{features:?}: the shard failed: {e}"));
        assert!(matches!(r[0], Err(OpError::NoSpace)), "{features:?}: {r:?}");
        assert_eq!(
            sh.kv_get(&k, b"a"),
            Some(&b"b"[..]),
            "{features:?}: still reads"
        );
        // Room again: the device takes writes as before.
        one(&mut sh, key("fill0"), vec![Op::Delete])
            .unwrap_or_else(|e| panic!("{features:?}: {e:?}"));
        drop(sh);
        let sh = reopen(&d);
        assert_eq!(
            sh.kv_get(&k, b"a"),
            Some(&b"b"[..]),
            "{features:?}: after reopening"
        );
    }
}

/// D460's measurement: commit times on format 6 with a 1 GiB index cache,
/// random key-value updates over `HS_CKPT_OBJECTS` objects (3 million),
/// and the commits that ran a checkpoint. `cargo test --release -p
/// hyperstor-engine --test engine checkpoint_commits_with_a_large_cache
/// -- --ignored --nocapture`.
#[test]
#[ignore]
fn checkpoint_commits_with_a_large_cache() {
    let objects: u64 = std::env::var("HS_CKPT_OBJECTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3_000_000);
    let d = dev(1_000_000);
    format(
        &d,
        &DeviceConfig {
            device_id: 7,
            cluster_id: 9,
            shards: 1,
            log_blocks: Some(400_000),
            features: Features::with_tree(),
        },
    )
    .unwrap();
    let mut sh = open(&d).unwrap().1.pop().unwrap();
    sh.set_index_cache(1 << 30);
    for o in (0..objects).step_by(256) {
        let lists = (o..(o + 256).min(objects))
            .map(|i| OpList {
                key: key(&format!("o{i}")),
                ops: vec![Op::KvPut(b"k".to_vec(), vec![1; 64])],
            })
            .collect();
        sh.commit(lists).unwrap();
    }
    sh.checkpoint().unwrap();
    let mut x = 12345u64;
    let mut rnd = |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    let (mut all, mut ckpt) = (Vec::new(), Vec::new());
    for i in 0..60_000u64 {
        let lists: Vec<OpList> = (0..4)
            .map(|_| OpList {
                key: key(&format!("o{}", rnd(objects))),
                ops: vec![Op::KvPut(b"k".to_vec(), vec![(i % 251) as u8; 64])],
            })
            .collect();
        let before = sh.stats().checkpoints;
        let t = std::time::Instant::now();
        sh.commit(lists).unwrap();
        let us = t.elapsed().as_micros();
        all.push(us);
        if sh.stats().checkpoints != before {
            ckpt.push(us);
        }
    }
    all.sort();
    ckpt.sort();
    let n = all.len();
    eprintln!(
        "{objects} objects: commits p50 {} µs, p99 {} µs; {} checkpointed, median {} µs, worst {} µs",
        all[n / 2],
        all[n * 99 / 100],
        ckpt.len(),
        ckpt.get(ckpt.len() / 2).copied().unwrap_or(0),
        ckpt.last().copied().unwrap_or(0)
    );
}

/// A reference to `blocks` blocks of content `c`'s unit from `offset`,
/// whose block `k` is all `c + k`.
fn reference(c: u8, offset: u8, blocks: u8) -> Reference {
    let crcs: Vec<u32> = (offset..offset + blocks)
        .map(|k| hyperstor_codec::crc32c(&[c + k; BLOCK]))
        .collect();
    Reference {
        domain: 5,
        content: [c; 32],
        offset,
        crcs: Crcs::from_slice(&crcs),
    }
}

/// D576: a PG counts the references added or moved into its objects (a
/// `Refer`, an `Absorb` that moves references, a `Take`), so a sweep
/// scanning it in slices can tell one passed under it; other writes, and
/// other PGs' references, leave its count alone.
#[test]
fn a_pg_counts_the_references_added_or_moved_into_it() {
    let (d, sh) = dev_with(100_000, Features::with_tree());
    drop(sh);
    enable_references(&d).unwrap();
    let mut sh = reopen(&d);
    let v = |pg, name: &str, version| {
        ObjKey::new(1, pg, Namespace::Vol, name.as_bytes().to_vec(), version)
    };
    let write = |c: u8| Op::Write {
        off: 0,
        data: (0..16u8)
            .flat_map(|i| [c + i; BLOCK])
            .collect::<Vec<u8>>()
            .into(),
        crcs: None,
    };
    let (a, b) = (v(3, "a", 1), v(3, "a", 2));
    one(&mut sh, a.clone(), vec![write(40)]).unwrap();
    one(&mut sh, v(4, "x", 0), vec![write(90)]).unwrap();
    assert_eq!((sh.ref_moves(1, 3), sh.ref_moves(1, 4)), (0, 0));
    one(
        &mut sh,
        a.clone(),
        vec![Op::Refer {
            off: 0,
            reference: reference(40, 0, 16),
        }],
    )
    .unwrap();
    let after_refer = sh.ref_moves(1, 3);
    assert!(after_refer > 0, "a Refer counts");
    assert_eq!(sh.ref_moves(1, 4), 0, "only in its own PG");
    one(
        &mut sh,
        a.clone(),
        vec![Op::SetAttr(b"x".to_vec(), b"1".to_vec())],
    )
    .unwrap();
    one(&mut sh, v(3, "c", 0), vec![write(60)]).unwrap();
    assert_eq!(sh.ref_moves(1, 3), after_refer, "plain writes don't");
    // The newer version takes the older one's reference.
    one(&mut sh, b.clone(), vec![Op::Absorb(a.clone())]).unwrap();
    let after_absorb = sh.ref_moves(1, 3);
    assert!(
        after_absorb > after_refer,
        "an Absorb moving references counts"
    );
    assert!(sh.referenced(&b).is_some_and(|r| !r.is_empty()));
    // A Take into another PG counts there.
    one(&mut sh, v(4, "b", 2), vec![Op::Take(b.clone())]).unwrap();
    assert!(sh.ref_moves(1, 4) > 0);
    assert_eq!(sh.ref_moves(1, 3), after_absorb);
}

/// Dedup DD0 (34-dedup.md §37.10.2): a device of format 6 takes
/// references only once its flag is set; a unit converted reads through
/// its reference, frees its blocks, digests as before, and survives a
/// reopen; a plain read refuses it rather than answer zeros.
#[test]
fn a_unit_converted_to_a_reference_reads_through_it_and_frees_its_blocks() {
    let (d, mut sh) = dev_with(100_000, Features::with_tree());
    let k = key("unit");
    let data: Vec<u8> = (0..16u8).flat_map(|i| [40 + i; BLOCK]).collect();
    let c = one(
        &mut sh,
        k.clone(),
        vec![Op::Write {
            off: 0,
            data: data.clone().into(),
            crcs: None,
        }],
    )
    .unwrap();
    let digest = sh.digest(&k).unwrap();
    let held = sh.held(&k);
    let refer = |r: Reference| Op::Refer {
        off: 0,
        reference: r,
    };
    // Not before format 7.
    assert_eq!(
        one(&mut sh, k.clone(), vec![refer(reference(40, 0, 16))]),
        Err(OpError::NoReferences)
    );
    drop(sh);
    let info = enable_references(&d).unwrap();
    assert!(info.features.refs());
    assert_eq!(enable_references(&d).unwrap(), info, "once is enough");
    let mut sh = reopen(&d);
    assert!(sh.has_references());
    // A reference past its unit, or of no blocks, is refused.
    let mut past = reference(40, 8, 8);
    past.offset = 9;
    assert_eq!(
        one(&mut sh, k.clone(), vec![refer(past)]),
        Err(OpError::BadReference)
    );
    // Converted on the revision hashed; a write since aborts it.
    let free = sh.stats();
    let free_before = free.free_blocks;
    assert!(matches!(
        one(
            &mut sh,
            k.clone(),
            vec![
                Op::AssertRevision(c.revision + 1),
                refer(reference(40, 0, 16))
            ]
        ),
        Err(OpError::AssertFailed { .. })
    ));
    one(
        &mut sh,
        k.clone(),
        vec![Op::AssertRevision(c.revision), refer(reference(40, 0, 16))],
    )
    .unwrap();
    sh.checkpoint().unwrap();
    assert!(
        sh.stats().free_blocks >= free_before + 16,
        "its blocks freed"
    );
    // Logical usage: the blocks still count as the object's (D497).
    assert_eq!(sh.stat(&k).unwrap().blocks, 16);
    // And as held: what a scrub compares, and what shows through another
    // version's hole (#833).
    assert_eq!(sh.held(&k), held, "converted or not, it holds the same");
    let over = ObjKey {
        version: k.version + 1,
        ..k.clone()
    };
    assert_eq!(sh.held_elsewhere(&over, k.name.len(), 2, 20), [(2, 14)]);
    assert_eq!(
        sh.digest(&k),
        Some(digest),
        "digests as the blocks it reads as"
    );
    assert!(matches!(
        sh.read(&k, 0, 16 * BLOCK as u64),
        Err(EngineError::Referenced { lblock: 0 })
    ));
    for sh in [&mut sh, &mut reopen(&d)] {
        let (buf, refs) = sh
            .read_referenced(&k, 4 * BLOCK as u64, 8 * BLOCK as u64)
            .unwrap();
        assert!(buf.iter().all(|&b| b == 0), "left for the caller");
        assert_eq!(refs, vec![(4, reference(40, 4, 8))]);
        // What dedup's sweep marks: the content, once (34-dedup.md §37.10.6).
        assert_eq!(sh.referenced(&k), Some(vec![(5, [40; 32])]));
    }
    assert_eq!(sh.referenced(&key("none")), None);
}

/// A write over part of a reference splits it; the rest keeps its place
/// in the unit. A clone's read through its parent finds the parent's
/// reference; a snapshot merged into the next newer one (absorb) moves
/// the references that one lacks.
#[test]
fn references_split_under_writes_and_move_with_layers_and_absorbs() {
    let mut f = Features::with_tree();
    f.incompat |= INCOMPAT_REFS;
    let (d, mut sh) = dev_with(100_000, f);
    let (old, new) = (key("v1"), key("v2"));
    one(
        &mut sh,
        old.clone(),
        vec![Op::Refer {
            off: 0,
            reference: reference(10, 0, 16),
        }],
    )
    .unwrap();
    assert_eq!(sh.stat(&old).unwrap().size, 16 * BLOCK as u64);
    one(
        &mut sh,
        old.clone(),
        vec![Op::Write {
            off: 5 * BLOCK as u64,
            data: block(99, 2).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let (buf, refs) = sh.read_referenced(&old, 0, 16 * BLOCK as u64).unwrap();
    assert_eq!(
        refs,
        vec![(0, reference(10, 0, 5)), (7, reference(10, 7, 9))]
    );
    assert!(buf[5 * BLOCK..7 * BLOCK].iter().all(|&b| b == 99));
    assert_eq!(sh.referenced_blocks(&old), Some(14), "dedup's accounting");
    // The newer layer holds block 0 itself; the rest reads through to the
    // older one's references.
    one(
        &mut sh,
        new.clone(),
        vec![Op::Write {
            off: 0,
            data: block(1, 1).into(),
            crcs: None,
        }],
    )
    .unwrap();
    let layers = [new.clone(), old.clone()];
    let mut plan = sh.read_layered_begin(&layers, 0, 8 * BLOCK as u64).unwrap();
    assert_eq!(
        plan.references(),
        &[(1, reference(10, 1, 4)), (7, reference(10, 7, 1))],
        "block 0 is the newer layer's"
    );
    let refs = plan.take_references();
    assert_eq!(refs.len(), 2);
    sh.read_end(&plan);
    // The older layer merged into the newer (D104).
    one(&mut sh, new.clone(), vec![Op::Absorb(old.clone())]).unwrap();
    assert!(sh.stat(&old).is_none());
    for sh in [&mut sh, &mut reopen(&d)] {
        let (buf, refs) = sh.read_referenced(&new, 0, 16 * BLOCK as u64).unwrap();
        assert_eq!(
            refs,
            vec![(1, reference(10, 1, 4)), (7, reference(10, 7, 9))]
        );
        assert!(buf[..BLOCK].iter().all(|&b| b == 1));
        assert!(buf[5 * BLOCK..7 * BLOCK].iter().all(|&b| b == 99));
        assert_eq!(sh.stat(&new).unwrap().blocks, 16);
        assert_eq!(sh.referenced_blocks(&new), Some(13));
    }
    // A write over every referenced block leaves none (dedup's undo).
    one(
        &mut sh,
        new.clone(),
        vec![Op::Write {
            off: 0,
            data: block(7, 16).into(),
            crcs: None,
        }],
    )
    .unwrap();
    assert_eq!(sh.referenced_blocks(&new), Some(0));
    assert_eq!(sh.referenced(&new), Some(vec![]));
    assert_eq!(sh.referenced_blocks(&key("none")), None);
}

/// A backfill push of an object with a large key–value table, in one list
/// as large as the shard takes (the daemon cuts the table at half of
/// `max_list_bytes`): each entry sits in the metadata tree under the
/// object's prefix, so it takes more pages than its key and value alone.
/// On the pilot, 2026-12-17, such a list of 58,003 entries ran the tree's
/// reserve out and failed two format-6 devices (NoSpace, I608).
#[test]
fn a_push_of_a_large_key_value_table_fits_its_tree_reserve() {
    let (_d, mut sh) = dev_with(1_000_000, Features::with_tree());
    let k = key("an-object-with-a-name-as-long-as-a-volumes-chunk-0000000000");
    let limit = sh.max_list_bytes() / 2;
    let mut ops = vec![Op::Delete];
    let mut bytes = 0;
    let mut i = 0u32;
    while bytes < limit {
        let name = format!("entry-{i:024}").into_bytes();
        let value = vec![(i % 251) as u8; 213];
        bytes += name.len() + value.len() + 32;
        ops.push(Op::KvPut(name, value));
        i += 1;
    }
    eprintln!("{} entries, {bytes} bytes, limit {limit}", ops.len() - 1);
    let r = sh
        .commit(vec![OpList {
            key: k.clone(),
            ops,
        }])
        .unwrap_or_else(|e| panic!("the shard failed: {e}; {:?}", sh.failure_note()));
    assert!(r[0].is_ok(), "{r:?}");
    assert_eq!(
        sh.kv_get(&k, format!("entry-{:024}", i - 1).as_bytes()),
        Some(&vec![((i - 1) % 251) as u8; 213][..])
    );
    sh.check_tree_space().unwrap();
}

/// Small updates scattered over a large key–value table copy a leaf of
/// the metadata tree each, and the inner page above it, far more than
/// their bytes take: each of these lists commits, and the shard stays up
/// (I608).
#[test]
fn scattered_updates_to_a_large_table_fit_their_tree_reserve() {
    let (_d, mut sh) = dev_with(1_000_000, Features::with_tree());
    let k = key("an-object-with-a-name-as-long-as-a-volumes-chunk-0000000000");
    let n = 100_000u32;
    for start in (0..n).step_by(10_000) {
        let ops = (start..start + 10_000)
            .map(|i| Op::KvPut(format!("entry-{i:024}").into_bytes(), vec![1; 213]))
            .collect();
        one(&mut sh, k.clone(), ops).unwrap();
    }
    sh.checkpoint().unwrap();
    for step in [50u32, 20, 10] {
        let ops = (0..n)
            .step_by(step as usize)
            .map(|i| Op::KvPut(format!("entry-{i:024}").into_bytes(), vec![2; 8]))
            .collect::<Vec<_>>();
        let r = sh
            .commit(vec![OpList {
                key: k.clone(),
                ops,
            }])
            .unwrap_or_else(|e| {
                panic!(
                    "every {step}th: the shard failed: {e}; {:?}",
                    sh.failure_note()
                )
            });
        assert!(r[0].is_ok(), "every {step}th: {r:?}");
        sh.checkpoint().unwrap();
    }
    assert_eq!(
        sh.kv_get(&k, format!("entry-{:024}", 10).as_bytes()),
        Some(&[2u8; 8][..])
    );
    assert_eq!(
        sh.kv_get(&k, format!("entry-{:024}", 11).as_bytes()),
        Some(&[1u8; 213][..])
    );
    sh.check_tree_space().unwrap();
}
