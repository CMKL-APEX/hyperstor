//! Inner nodes of block-map trees (08-engine.md §7.6, D419; HS22 X0):
//! fixed 16-byte keys, an object's number in its shard and a logical
//! block, each with its child's page number. Entries are sorted; entry
//! `i` covers keys from its own up to the next entry's.

use super::page::{HEADER, Header, Kind, PAGE, PAYLOAD};

/// A block-map tree's key: an object's number in its shard, and a
/// logical block of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Key {
    pub object: u64,
    pub block: u64,
}

const ENTRY: usize = 24;

/// Entries an inner node holds: 170 (a tree keeps them about 70% full,
/// so about 119 children each).
pub const CAPACITY: usize = PAYLOAD / ENTRY;

/// Writes an inner node of `level` (1 and up) holding `entries` (key,
/// child page), sorted by key, into `page`; the checksum is left to
/// [`super::page::seal`].
pub fn write(page: &mut [u8], level: u8, generation: u32, entries: &[(Key, u64)]) {
    assert!(level >= 1, "an inner node is above the leaves");
    assert!(entries.len() <= CAPACITY, "{} entries", entries.len());
    debug_assert!(entries.windows(2).all(|w| w[0].0 < w[1].0), "unsorted");
    assert_eq!(page.len(), PAGE);
    page.fill(0);
    Header::new(Kind::Inner, level, entries.len() as u16, generation).put(page);
    for (i, (k, child)) in entries.iter().enumerate() {
        let at = HEADER + i * ENTRY;
        page[at..at + 8].copy_from_slice(&k.object.to_le_bytes());
        page[at + 8..at + 16].copy_from_slice(&k.block.to_le_bytes());
        page[at + 16..at + 24].copy_from_slice(&child.to_le_bytes());
    }
}

/// Points entry `i` of an inner node at `child`, in place.
pub fn set_child(page: &mut [u8], i: usize, child: u64) {
    let at = HEADER + i * ENTRY + 16;
    page[at..at + 8].copy_from_slice(&child.to_le_bytes());
}

/// Entry `i` of an inner node.
pub fn entry(page: &[u8], i: usize) -> (Key, u64) {
    let at = HEADER + i * ENTRY;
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
pub fn find(page: &[u8], count: usize, key: Key) -> (usize, u64) {
    assert!(count > 0, "an empty inner node");
    let (mut lo, mut hi) = (0, count);
    while lo < hi {
        let m = (lo + hi) / 2;
        if entry(page, m).0 <= key {
            lo = m + 1;
        } else {
            hi = m;
        }
    }
    let i = lo.saturating_sub(1);
    (i, entry(page, i).1)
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
        let entries: Vec<(Key, u64)> = (0..CAPACITY as u64)
            .map(|i| (k(i / 10, (i % 10) * 100), 1000 + i))
            .collect();
        let mut p = vec![0u8; PAGE];
        write(&mut p, 1, 5, &entries);
        seal(&mut p, 77, 3);
        let h = check(&p, 77, 3).unwrap();
        assert_eq!(
            (h.kind, h.level, h.count as usize),
            (Kind::Inner, 1, CAPACITY)
        );
        for (i, e) in entries.iter().enumerate() {
            assert_eq!(entry(&p, i), *e);
            // A key inside the entry's range finds it.
            assert_eq!(find(&p, CAPACITY, k(e.0.object, e.0.block + 50)), (i, e.1));
            assert_eq!(find(&p, CAPACITY, e.0), (i, e.1));
        }
        // Below the first key: the first entry.
        let mut p2 = vec![0u8; PAGE];
        write(&mut p2, 2, 5, &entries[3..]);
        assert_eq!(find(&p2, CAPACITY - 3, k(0, 0)), (0, entries[3].1));
    }
}
