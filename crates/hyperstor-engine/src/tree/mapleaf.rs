//! Leaves of block-map trees (08-engine.md §7.6, D408, D409; HS22 X1).
//!
//! A leaf holds items sorted by (object, logical block), each a run of an
//! object's blocks: mapped to a physical extent, or reading as zeros
//! without one (D357). On the page, items are grouped by object: the
//! object's number (u64) and its entry count (u16), then its entries:
//!
//! | Entry | Bytes |
//! |---|---|
//! | range | block u32, count and tag u32, physical block u64 (16) |
//! | packed | block u32, count and tag u32, base u64, then per block an offset u32 from the base and its CRC32C u32 (16 + 8 a block) |
//! | zeros | block u32, count and tag u32 (8) |
//!
//! The tag is the count's top two bits. A stretch of logically adjacent
//! runs goes packed when that is smaller than a range each, as on a VM
//! disk after random overwrites. Range blocks' checksums are in the
//! shard's checksum table, by physical block (D434); packed entries also
//! carry theirs, so reading a fragmented stretch needs no table page.

use super::page::{HEADER, Header, Kind, PAGE, PAYLOAD};
use crate::EngineError;

/// The largest count an entry holds: 30 bits.
pub const MAX_COUNT: u64 = (1 << 30) - 1;
/// Logical blocks are 32-bit in a leaf: objects up to 16 TiB.
pub const MAX_BLOCK: u64 = u32::MAX as u64;
/// Blocks a packed entry holds at most, so one always fits a leaf.
pub const MAX_PACKED: usize = 256;

const TAG_RANGE: u32 = 0;
const TAG_PACKED: u32 = 1;
const TAG_ZEROS: u32 = 2;

/// A run of an object's logical blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub object: u64,
    pub block: u64,
    pub count: u64,
    pub what: What,
}

/// A run's checksums: one held inline, more on the heap. A packed leaf
/// decodes to hundreds of single-block runs, and a heap allocation each
/// was most of what reading one cost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Crcs {
    One(u32),
    Many(Vec<u32>),
}

impl Crcs {
    pub fn from_slice(c: &[u32]) -> Self {
        match c {
            [one] => Crcs::One(*one),
            _ => Crcs::Many(c.to_vec()),
        }
    }

    /// Appends `more`.
    pub fn extend(&mut self, more: &[u32]) {
        match self {
            Crcs::Many(v) => v.extend_from_slice(more),
            Crcs::One(c) => {
                let mut v = Vec::with_capacity(1 + more.len());
                v.push(*c);
                v.extend_from_slice(more);
                *self = Crcs::Many(v);
            }
        }
    }
}

impl std::ops::Deref for Crcs {
    type Target = [u32];
    fn deref(&self) -> &[u32] {
        match self {
            Crcs::One(c) => std::slice::from_ref(c),
            Crcs::Many(v) => v,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum What {
    /// Mapped to `[physical, physical + count)`. `crcs` are known when the
    /// run came from a packed entry or a write, `None` when only the
    /// checksum table has them.
    Mapped { physical: u64, crcs: Option<Crcs> },
    /// Reads as zeros.
    Zeros,
}

impl Item {
    pub fn end(&self) -> u64 {
        self.block + self.count
    }

    /// The part `[from, to)` of this run (within it).
    pub fn slice(&self, from: u64, to: u64) -> Item {
        debug_assert!(self.block <= from && from < to && to <= self.end());
        let off = from - self.block;
        let n = to - from;
        let what = match &self.what {
            What::Mapped { physical, crcs } => What::Mapped {
                physical: physical + off,
                crcs: crcs
                    .as_ref()
                    .map(|c| Crcs::from_slice(&c[off as usize..(off + n) as usize])),
            },
            What::Zeros => What::Zeros,
        };
        Item {
            object: self.object,
            block: from,
            count: n,
            what,
        }
    }

    /// Whether `next` follows this run on both sides, so they merge.
    fn joins(&self, next: &Item) -> bool {
        if self.object != next.object || self.end() != next.block {
            return false;
        }
        match (&self.what, &next.what) {
            (What::Zeros, What::Zeros) => true,
            (
                What::Mapped {
                    physical: a,
                    crcs: ca,
                },
                What::Mapped {
                    physical: b,
                    crcs: cb,
                },
            ) => a + self.count == *b && ca.is_some() == cb.is_some(),
            _ => false,
        }
    }
}

/// Merges runs that follow each other on both sides, in place.
pub fn merge(items: &mut Vec<Item>) {
    let mut out: Vec<Item> = Vec::with_capacity(items.len());
    for it in items.drain(..) {
        if let Some(last) = out.last_mut()
            && last.joins(&it)
            && last.count + it.count
                <= if inline_crcs() {
                    MAX_PACKED as u64
                } else {
                    MAX_COUNT
                }
        {
            last.count += it.count;
            if let (What::Mapped { crcs: Some(a), .. }, What::Mapped { crcs: Some(b), .. }) =
                (&mut last.what, it.what)
            {
                a.extend(&b);
            }
            continue;
        }
        out.push(it);
    }
    *items = out;
}

/// [`merge`] of `items` (merged but for the `n` items inserted at `i`):
/// only those and their neighbours can join.
pub fn merge_around(items: &mut Vec<Item>, i: usize, n: usize) {
    let lo = i.saturating_sub(1);
    let hi = (i + n + 1).min(items.len());
    let mut part: Vec<Item> = items.drain(lo..hi).collect();
    merge(&mut part);
    items.splice(lo..lo, part);
}

/// How `items` (sorted, merged) are coded: for each maximal stretch of
/// one object's logically adjacent mapped runs, ranges or packed
/// entries, whichever is smaller. Returns the entries as
/// (first item, items) groups with a flag for packed.
/// A prototype of keeping every checksum in the leaves (I490's option B),
/// for benchmarks only: every mapped stretch is coded as packed entries,
/// and the checksum table is neither written nor read. Set before a
/// device is formatted, never on a device written without it: its
/// ranges' checksums would read as 0. Not a format: a device written
/// with it is only for the benchmark that wrote it.
pub static INLINE_CRCS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether [`INLINE_CRCS`] is set.
pub fn inline_crcs() -> bool {
    INLINE_CRCS.load(std::sync::atomic::Ordering::Relaxed)
}

fn plan(items: &[Item]) -> Vec<(usize, usize, bool)> {
    let inline = inline_crcs();
    let mut out = Vec::new();
    let mut i = 0;
    while i < items.len() {
        if items[i].what == What::Zeros {
            out.push((i, 1, false));
            i += 1;
            continue;
        }
        let mut j = i + 1;
        while j < items.len()
            && items[j].object == items[i].object
            && items[j - 1].end() == items[j].block
            && matches!(items[j].what, What::Mapped { .. })
        {
            j += 1;
        }
        let blocks: u64 = items[i..j].iter().map(|x| x.count).sum();
        let ranges = 16 * (j - i) as u64;
        let packed = 16 * blocks.div_ceil(MAX_PACKED as u64) + 8 * blocks;
        // Offsets from a base are 32-bit: a stretch spread wider stays
        // ranges.
        let phys = |x: &Item| match x.what {
            What::Mapped { physical, .. } => (physical, physical + x.count),
            What::Zeros => unreachable!(),
        };
        let lo = items[i..j].iter().map(|x| phys(x).0).min().unwrap();
        let hi = items[i..j].iter().map(|x| phys(x).1).max().unwrap();
        if (packed < ranges || inline) && hi - lo <= u32::MAX as u64 {
            out.push((i, j - i, true));
        } else {
            for k in i..j {
                out.push((k, 1, false));
            }
        }
        i = j;
    }
    out
}

/// The bytes `items` (sorted, merged) take in a leaf's payload.
pub fn size(items: &[Item]) -> usize {
    planned_size(items, &plan(items))
}

fn planned_size(items: &[Item], plan: &[(usize, usize, bool)]) -> usize {
    let mut n = 0;
    let mut object = None;
    for &(first, len, packed) in plan {
        if object != Some(items[first].object) {
            n += 10;
            object = Some(items[first].object);
        }
        n += if packed {
            let blocks: u64 = items[first..first + len].iter().map(|x| x.count).sum();
            16 * blocks.div_ceil(MAX_PACKED as u64) as usize + 8 * blocks as usize
        } else if items[first].what == What::Zeros {
            8
        } else {
            16
        };
    }
    n
}

/// Whether `items` fit one leaf.
pub fn fits(items: &[Item]) -> bool {
    size(items) <= PAYLOAD
}

/// Writes a leaf holding `items` (sorted, merged, fitting) into `page`.
/// `crc` gives a mapped block's checksum where an item doesn't carry it
/// and the block goes into a packed entry.
pub fn write(
    page: &mut [u8],
    generation: u32,
    items: &[Item],
    crc: &mut dyn FnMut(u64) -> Result<u32, EngineError>,
) -> Result<(), EngineError> {
    write_planned(page, generation, items, &plan(items), crc)
}

/// [`write()`], if `items` (sorted, merged) fit a leaf: `false`, and the
/// page untouched, where they don't. Plans the coding once for both.
pub fn write_if_fits(
    page: &mut [u8],
    generation: u32,
    items: &[Item],
    crc: &mut dyn FnMut(u64) -> Result<u32, EngineError>,
) -> Result<bool, EngineError> {
    let p = plan(items);
    if planned_size(items, &p) > PAYLOAD {
        return Ok(false);
    }
    write_planned(page, generation, items, &p, crc)?;
    Ok(true)
}

fn write_planned(
    page: &mut [u8],
    generation: u32,
    items: &[Item],
    plan: &[(usize, usize, bool)],
    crc: &mut dyn FnMut(u64) -> Result<u32, EngineError>,
) -> Result<(), EngineError> {
    assert_eq!(page.len(), PAGE);
    page.fill(0);
    let mut at = HEADER;
    let mut groups = 0u16;
    let mut count_at = 0;
    let mut object = None;
    let put32 = |page: &mut [u8], at: &mut usize, v: u32| {
        page[*at..*at + 4].copy_from_slice(&v.to_le_bytes());
        *at += 4;
    };
    let put64 = |page: &mut [u8], at: &mut usize, v: u64| {
        page[*at..*at + 8].copy_from_slice(&v.to_le_bytes());
        *at += 8;
    };
    for &(first, len, packed) in plan {
        let it = &items[first];
        if object != Some(it.object) {
            object = Some(it.object);
            groups += 1;
            put64(page, &mut at, it.object);
            count_at = at;
            at += 2;
        }
        let mut entries = u16::from_le_bytes([page[count_at], page[count_at + 1]]);
        if packed {
            // Blocks of the stretch, each with its place and checksum.
            let mut blocks: Vec<(u64, u32)> = Vec::new();
            for x in &items[first..first + len] {
                let What::Mapped { physical, crcs } = &x.what else {
                    unreachable!("packed stretches are mapped")
                };
                for k in 0..x.count {
                    let c = match crcs {
                        Some(c) => c[k as usize],
                        None => crc(physical + k)?,
                    };
                    blocks.push((physical + k, c));
                }
            }
            let mut lb = it.block;
            for chunk in blocks.chunks(MAX_PACKED) {
                let base = chunk.iter().map(|b| b.0).min().unwrap();
                put32(page, &mut at, lb as u32);
                put32(page, &mut at, chunk.len() as u32 | (TAG_PACKED << 30));
                put64(page, &mut at, base);
                for &(p, c) in chunk {
                    put32(page, &mut at, (p - base) as u32);
                    put32(page, &mut at, c);
                }
                lb += chunk.len() as u64;
                entries += 1;
            }
        } else {
            put32(page, &mut at, it.block as u32);
            match &it.what {
                What::Mapped { physical, .. } => {
                    put32(page, &mut at, it.count as u32 | (TAG_RANGE << 30));
                    put64(page, &mut at, *physical);
                }
                What::Zeros => put32(page, &mut at, it.count as u32 | (TAG_ZEROS << 30)),
            }
            entries += 1;
        }
        page[count_at..count_at + 2].copy_from_slice(&entries.to_le_bytes());
    }
    assert!(at <= PAGE, "the leaf overflowed: {at} bytes");
    Header::new(Kind::MapLeaf, 0, groups, generation).put(page);
    Ok(())
}

/// What a leaf says of one block, read from the page without decoding it
/// ([`read`] builds every item; a lookup needs one entry).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Found {
    Hole,
    Zeros,
    /// In a range entry of `count` blocks whose first physical block is
    /// at `phys_at` on the page: its checksum is in the table.
    Range {
        physical: u64,
        count: u64,
        phys_at: usize,
    },
    /// In a packed entry whose blocks count from `base`, with its
    /// checksum; its offset from the base is at `crc_at - 4` on the page.
    Packed {
        physical: u64,
        crc: u32,
        crc_at: usize,
        base: u64,
    },
}

/// Block `block` of `object` in a leaf page whose header says `groups`
/// groups.
pub fn find(
    page: &[u8],
    groups: u16,
    object: u64,
    block: u64,
    pno: u64,
) -> Result<Found, EngineError> {
    let bad = || EngineError::Corrupt(format!("index leaf {pno}: entries overrun the page"));
    let u32_at = |at: usize| -> Result<u32, EngineError> {
        Ok(u32::from_le_bytes(
            page.get(at..at + 4).ok_or_else(bad)?.try_into().unwrap(),
        ))
    };
    let u64_at = |at: usize| -> Result<u64, EngineError> {
        Ok(u64::from_le_bytes(
            page.get(at..at + 8).ok_or_else(bad)?.try_into().unwrap(),
        ))
    };
    let mut at = HEADER;
    for _ in 0..groups {
        let obj = u64_at(at)?;
        let n = u16::from_le_bytes(
            page.get(at + 8..at + 10)
                .ok_or_else(bad)?
                .try_into()
                .unwrap(),
        );
        at += 10;
        if obj > object {
            break;
        }
        for _ in 0..n {
            let first = u32_at(at)? as u64;
            let ct = u32_at(at + 4)?;
            let (tag, count) = (ct >> 30, (ct & ((1 << 30) - 1)) as u64);
            let len = match tag {
                TAG_RANGE => 16,
                TAG_ZEROS => 8,
                TAG_PACKED => 16 + 8 * count as usize,
                _ => {
                    return Err(EngineError::Corrupt(format!(
                        "index leaf {pno}: unknown entry tag {tag}"
                    )));
                }
            };
            if obj == object {
                if first > block {
                    return Ok(Found::Hole);
                }
                if block < first + count {
                    let k = block - first;
                    return Ok(match tag {
                        TAG_RANGE => Found::Range {
                            physical: u64_at(at + 8)? + k,
                            count,
                            phys_at: at + 8,
                        },
                        TAG_ZEROS => Found::Zeros,
                        _ => {
                            let base = u64_at(at + 8)?;
                            let e = at + 16 + 8 * k as usize;
                            Found::Packed {
                                physical: base + u32_at(e)? as u64,
                                crc: u32_at(e + 4)?,
                                crc_at: e + 4,
                                base,
                            }
                        }
                    });
                }
            }
            at += len;
        }
        if obj == object {
            break;
        }
    }
    Ok(Found::Hole)
}

/// The first block at or after `lo` (and below `hi`) of `object` that a
/// leaf page doesn't map, read from the page without decoding it: `hi`
/// when it maps all of `[lo, hi)`, or the end of what it holds.
pub fn covered(
    page: &[u8],
    groups: u16,
    object: u64,
    lo: u64,
    hi: u64,
    pno: u64,
) -> Result<u64, EngineError> {
    let bad = || EngineError::Corrupt(format!("index leaf {pno}: entries overrun the page"));
    let u32_at = |at: usize| -> Result<u32, EngineError> {
        Ok(u32::from_le_bytes(
            page.get(at..at + 4).ok_or_else(bad)?.try_into().unwrap(),
        ))
    };
    let mut cur = lo;
    let mut at = HEADER;
    for _ in 0..groups {
        let obj = u64::from_le_bytes(page.get(at..at + 8).ok_or_else(bad)?.try_into().unwrap());
        let n = u16::from_le_bytes(
            page.get(at + 8..at + 10)
                .ok_or_else(bad)?
                .try_into()
                .unwrap(),
        );
        at += 10;
        if obj > object {
            break;
        }
        for _ in 0..n {
            let first = u32_at(at)? as u64;
            let ct = u32_at(at + 4)?;
            let (tag, count) = (ct >> 30, (ct & ((1 << 30) - 1)) as u64);
            at += match tag {
                TAG_RANGE => 16,
                TAG_ZEROS => 8,
                TAG_PACKED => 16 + 8 * count as usize,
                _ => {
                    return Err(EngineError::Corrupt(format!(
                        "index leaf {pno}: unknown entry tag {tag}"
                    )));
                }
            };
            if obj != object || first + count <= cur {
                continue;
            }
            if first > cur || tag == TAG_ZEROS {
                return Ok(cur);
            }
            cur = first + count;
            if cur >= hi {
                return Ok(hi);
            }
        }
        if obj == object {
            break;
        }
    }
    Ok(cur)
}

/// The items of a leaf page whose header says `groups` groups. Packed
/// entries come back as one item per run, with their checksums.
pub fn read(page: &[u8], groups: u16, pno: u64) -> Result<Vec<Item>, EngineError> {
    let bad = || EngineError::Corrupt(format!("index leaf {pno}: entries overrun the page"));
    let mut at = HEADER;
    let take = |at: &mut usize, n: usize| -> Result<&[u8], EngineError> {
        let s = page.get(*at..*at + n).ok_or_else(bad)?;
        *at += n;
        Ok(s)
    };
    let u32_at = |at: &mut usize| -> Result<u32, EngineError> {
        Ok(u32::from_le_bytes(take(at, 4)?.try_into().unwrap()))
    };
    let u64_at = |at: &mut usize| -> Result<u64, EngineError> {
        Ok(u64::from_le_bytes(take(at, 8)?.try_into().unwrap()))
    };
    let mut items: Vec<Item> = Vec::new();
    for _ in 0..groups {
        let object = u64_at(&mut at)?;
        let n = u16::from_le_bytes(take(&mut at, 2)?.try_into().unwrap());
        for _ in 0..n {
            let block = u32_at(&mut at)? as u64;
            let ct = u32_at(&mut at)?;
            let (tag, count) = (ct >> 30, (ct & ((1 << 30) - 1)) as u64);
            match tag {
                TAG_RANGE => {
                    let physical = u64_at(&mut at)?;
                    items.push(Item {
                        object,
                        block,
                        count,
                        what: What::Mapped {
                            physical,
                            crcs: None,
                        },
                    });
                }
                TAG_ZEROS => items.push(Item {
                    object,
                    block,
                    count,
                    what: What::Zeros,
                }),
                TAG_PACKED => {
                    let base = u64_at(&mut at)?;
                    for k in 0..count {
                        let off = u32_at(&mut at)? as u64;
                        let c = u32_at(&mut at)?;
                        items.push(Item {
                            object,
                            block: block + k,
                            count: 1,
                            what: What::Mapped {
                                physical: base + off,
                                crcs: Some(Crcs::One(c)),
                            },
                        });
                    }
                }
                _ => {
                    return Err(EngineError::Corrupt(format!(
                        "index leaf {pno}: unknown entry tag {tag}"
                    )));
                }
            }
        }
    }
    if items
        .windows(2)
        .any(|w| (w[0].object, w[0].end()) > (w[1].object, w[1].block))
    {
        return Err(EngineError::Corrupt(format!(
            "index leaf {pno}: entries out of order"
        )));
    }
    merge(&mut items);
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::super::page::{check, seal};
    use super::*;

    fn mapped(object: u64, block: u64, count: u64, physical: u64) -> Item {
        Item {
            object,
            block,
            count,
            what: What::Mapped {
                physical,
                crcs: None,
            },
        }
    }

    fn round_trip(items: &[Item]) -> Vec<Item> {
        let mut p = vec![0u8; PAGE];
        let mut table = |pb: u64| Ok(pb as u32 ^ 0xdead);
        write(&mut p, 3, items, &mut table).unwrap();
        seal(&mut p, 12, 7);
        let h = check(&p, 12, 7).unwrap();
        assert_eq!(h.kind, Kind::MapLeaf);
        read(&p, h.count, 12).unwrap()
    }

    #[test]
    fn ranges_zeros_and_objects_round_trip() {
        let mut items = vec![
            mapped(1, 0, 1024, 5000),
            Item {
                object: 1,
                block: 2000,
                count: 8,
                what: What::Zeros,
            },
            mapped(2, 7, 3, 900),
        ];
        merge(&mut items);
        assert_eq!(round_trip(&items), items);
        assert_eq!(size(&items), 10 + 16 + 8 + 10 + 16);
    }

    #[test]
    fn a_fragmented_stretch_is_packed_with_its_checksums() {
        // 40 single blocks scattered: 40 ranges would take 640 bytes,
        // packed 16 + 320.
        let items: Vec<Item> = (0..40).map(|i| mapped(9, i, 1, 10_000 + 37 * i)).collect();
        assert_eq!(size(&items), 10 + 16 + 8 * 40);
        let back = round_trip(&items);
        assert_eq!(back.len(), 40);
        for (a, b) in items.iter().zip(&back) {
            let What::Mapped { physical, crcs } = &b.what else {
                panic!()
            };
            assert_eq!(
                *physical,
                match a.what {
                    What::Mapped { physical, .. } => physical,
                    _ => unreachable!(),
                }
            );
            // The checksum came from the table into the packed entry.
            assert_eq!(crcs.as_deref(), Some(&[*physical as u32 ^ 0xdead][..]));
        }
    }

    #[test]
    fn a_full_leaf_fits_and_one_more_entry_does_not() {
        let per = (PAYLOAD - 10) / 16;
        let items: Vec<Item> = (0..per as u64)
            .map(|i| mapped(1, 10 * i, 2, 100 * i))
            .collect();
        assert!(fits(&items));
        assert_eq!(round_trip(&items), items);
        let mut more = items.clone();
        more.push(mapped(1, 10 * per as u64, 2, 100 * per as u64));
        assert!(!fits(&more));
    }
}
