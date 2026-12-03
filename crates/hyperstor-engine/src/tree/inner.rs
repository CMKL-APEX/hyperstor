//! Inner nodes of block-map trees (08-engine.md §7.6, D419; HS22 X0):
//! fixed 16-byte keys, an object's number in its shard and a logical
//! block, each with its child's page number, and in a tree with child
//! checksums (D452) the checksum the child was sealed with. Entries are
//! sorted; entry `i` covers keys from its own up to the next entry's.

use super::page::{HEADER, Header, Kind, PAGE, PAYLOAD};
use std::sync::atomic::AtomicBool;

/// Whether shards give their block-map trees child checksums (D452):
/// the benchmark's prototype switch (`HS_BENCH_CHILD_CRCS`), read when a
/// shard opens its tree. No device records it yet, so it is only for
/// devices formatted with it set, as I492's prototype was.
pub static CHILD_CRCS: AtomicBool = AtomicBool::new(false);

/// A block-map tree's key: an object's number in its shard, and a
/// logical block of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Key {
    pub object: u64,
    pub block: u64,
}

/// An entry's bytes: key and child page, and the child's checksum where
/// the tree keeps them.
const fn entry_len(crcs: bool) -> usize {
    if crcs { 28 } else { 24 }
}

/// Entries an inner node holds: 170 (a tree keeps them about 70% full,
/// so about 119 children each); 145 with child checksums.
pub const fn capacity(crcs: bool) -> usize {
    PAYLOAD / entry_len(crcs)
}

/// Entries an inner node without child checksums holds.
pub const CAPACITY: usize = capacity(false);

/// Writes an inner node of `level` (1 and up) holding `entries` (key,
/// child page, child checksum), sorted by key, into `page`; the
/// checksums are written only when `crcs`, and the page's own is left to
/// [`super::page::seal`].
pub fn write(page: &mut [u8], level: u8, generation: u32, entries: &[(Key, u64, u32)], crcs: bool) {
    assert!(level >= 1, "an inner node is above the leaves");
    assert!(entries.len() <= capacity(crcs), "{} entries", entries.len());
    debug_assert!(entries.windows(2).all(|w| w[0].0 < w[1].0), "unsorted");
    assert_eq!(page.len(), PAGE);
    page.fill(0);
    Header::new(Kind::Inner, level, entries.len() as u16, generation).put(page);
    for (i, (k, child, crc)) in entries.iter().enumerate() {
        let at = HEADER + i * entry_len(crcs);
        page[at..at + 8].copy_from_slice(&k.object.to_le_bytes());
        page[at + 8..at + 16].copy_from_slice(&k.block.to_le_bytes());
        page[at + 16..at + 24].copy_from_slice(&child.to_le_bytes());
        if crcs {
            page[at + 24..at + 28].copy_from_slice(&crc.to_le_bytes());
        }
    }
}

/// Points entry `i` of an inner node at `child`, in place.
pub fn set_child(page: &mut [u8], i: usize, child: u64, crcs: bool) {
    let at = HEADER + i * entry_len(crcs) + 16;
    page[at..at + 8].copy_from_slice(&child.to_le_bytes());
}

/// The checksum entry `i`'s child was sealed with, in a tree with child
/// checksums.
pub fn crc(page: &[u8], i: usize) -> u32 {
    let at = HEADER + i * entry_len(true) + 24;
    u32::from_le_bytes(page[at..at + 4].try_into().unwrap())
}

/// Records the checksum entry `i`'s child was sealed with, in place.
pub fn set_crc(page: &mut [u8], i: usize, crc: u32) {
    let at = HEADER + i * entry_len(true) + 24;
    page[at..at + 4].copy_from_slice(&crc.to_le_bytes());
}

/// Entry `i` of an inner node: key and child page.
pub fn entry(page: &[u8], i: usize, crcs: bool) -> (Key, u64) {
    let at = HEADER + i * entry_len(crcs);
    let u = |o: usize| u64::from_le_bytes(page[at + o..at + o + 8].try_into().unwrap());
    (
        Key {
            object: u(0),
            block: u(8),
        },
        u(16),
    )
}

/// The entry whose range holds `key` among the first `count`: the last
/// with a key at or below it, or the first if `key` is below them all.
/// Returns its index and child page.
pub fn find(page: &[u8], count: usize, key: Key, crcs: bool) -> (usize, u64) {
    assert!(count > 0, "an empty inner node");
    let (mut lo, mut hi) = (0, count);
    while lo < hi {
        let m = (lo + hi) / 2;
        if entry(page, m, crcs).0 <= key {
            lo = m + 1;
        } else {
            hi = m;
        }
    }
    let i = lo.saturating_sub(1);
    (i, entry(page, i, crcs).1)
}

#[cfg(test)]
mod tests {
    use super::super::page::{check, seal};
    use super::*;

    fn k(object: u64, block: u64) -> Key {
        Key { object, block }
    }

    #[test]
    fn a_full_node_round_trips_and_finds_each_range() {
        for crcs in [false, true] {
            let cap = capacity(crcs);
            let entries: Vec<(Key, u64, u32)> = (0..cap as u64)
                .map(|i| (k(i / 10, (i % 10) * 100), 1000 + i, 0xc0de_0000 + i as u32))
                .collect();
            let mut p = vec![0u8; PAGE];
            write(&mut p, 1, 5, &entries, crcs);
            seal(&mut p, 77, 3);
            let h = check(&p, 77, 3).unwrap();
            assert_eq!((h.kind, h.level, h.count as usize), (Kind::Inner, 1, cap));
            for (i, e) in entries.iter().enumerate() {
                assert_eq!(entry(&p, i, crcs), (e.0, e.1));
                if crcs {
                    assert_eq!(crc(&p, i), e.2);
                }
                // A key inside the entry's range finds it.
                assert_eq!(find(&p, cap, k(e.0.object, e.0.block + 50), crcs), (i, e.1));
                assert_eq!(find(&p, cap, e.0, crcs), (i, e.1));
            }
            // Below the first key: the first entry.
            let mut p2 = vec![0u8; PAGE];
            write(&mut p2, 2, 5, &entries[3..], crcs);
            assert_eq!(find(&p2, cap - 3, k(0, 0), crcs), (0, entries[3].1));
        }
        assert_eq!((capacity(false), capacity(true)), (170, 145));
    }

    #[test]
    fn a_childs_checksum_changes_in_place_and_leaves_the_rest() {
        let entries: Vec<(Key, u64, u32)> = (0..5).map(|i| (k(i, 0), 10 + i, 0)).collect();
        let mut p = vec![0u8; PAGE];
        write(&mut p, 1, 1, &entries, true);
        set_crc(&mut p, 2, 0xfeed_beef);
        set_child(&mut p, 3, 99, true);
        assert_eq!(crc(&p, 2), 0xfeed_beef);
        assert_eq!((crc(&p, 1), crc(&p, 3)), (0, 0));
        assert_eq!(entry(&p, 3, true), (k(3, 0), 99));
        assert_eq!(entry(&p, 2, true), (k(2, 0), 12));
    }
}
