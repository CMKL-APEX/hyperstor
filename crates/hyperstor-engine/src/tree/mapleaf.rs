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
//! | range with checksums | as a range, then a CRC32C u32 per block (16 + 4 a block, at most [`MAX_INLINE_RANGE`] blocks) |
//! | packed | block u32, count and tag u32, base u64, then per block an offset u32 from the base and its CRC32C u32 (16 + 8 a block) |
//! | zeros | block u32, count and tag u32 (8) |
//! | reference | block u32, count, offset and tag u32, domain u64, content id (32), then a CRC32C u32 per block (48 + 4 a block, at most [`UNIT_BLOCKS`]) |
//!
//! The tag is the count's top two bits. A reference (format 7, dedup,
//! 34-dedup.md §37.10.2) is a zeros entry with [`REF_BIT`] set: its count
//! in the low 5 bits, the first block's place in the content's unit in
//! the next 4. Zeros entries count fewer than [`REF_BIT`] blocks. A stretch of logically adjacent
//! runs goes packed when that is smaller than a range each, as on a VM
//! disk after random overwrites. In a tree that keeps its checksums in
//! its leaves (format 5, D449, D450) a mapped range is a range with
//! checksums; in a format-4 tree, ranges' checksums are in the shard's
//! checksum table, by physical block (D434), and only packed entries
//! carry theirs.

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
const TAG_RANGE_CRCS: u32 = 3;
/// In a zeros entry's count word: the entry is a reference.
pub const REF_BIT: u32 = 1 << 29;
/// An entry's kind once [`REF_BIT`] is read: past the four tags.
const KIND_REF: u32 = 4;
/// Blocks in a dedup unit: 64 KiB (D496).
pub const UNIT_BLOCKS: u64 = 16;

/// Blocks a range with checksums holds at most (D450): two always fit a
/// leaf with their groups' headers.
pub const MAX_INLINE_RANGE: u64 = 496;

/// The longest item a tree keeps: one entry's worth, so that any item
/// fits a leaf.
pub fn item_cap(inline: bool) -> u64 {
    if inline { MAX_INLINE_RANGE } else { MAX_COUNT }
}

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
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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

/// Blocks read from a content object of a dedup domain instead of
/// blocks of their own (34-dedup.md §37.10.2, D494): its unit's blocks
/// `[offset, offset + count)`, with their checksums.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Reference {
    pub domain: u64,
    /// Keyed BLAKE3 of the unit (D496).
    pub content: [u8; 32],
    /// The first block's place in the unit.
    pub offset: u8,
    /// One per block of the run.
    pub crcs: Crcs,
}

impl Reference {
    /// The part of the run from its block `from`, `n` blocks.
    pub fn slice(&self, from: u64, n: u64) -> Reference {
        Reference {
            domain: self.domain,
            content: self.content,
            offset: self.offset + from as u8,
            crcs: Crcs::from_slice(&self.crcs[from as usize..(from + n) as usize]),
        }
    }

    /// Whether it names a part of one unit: 1 to [`UNIT_BLOCKS`] blocks
    /// within it.
    pub fn is_valid(&self) -> bool {
        !self.crcs.is_empty() && self.offset as u64 + self.crcs.len() as u64 <= UNIT_BLOCKS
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
    /// Reads from a content object (format 7). Owns no physical blocks.
    Ref(Box<Reference>),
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
            What::Ref(r) => What::Ref(Box::new(r.slice(off, n))),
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
            (What::Ref(a), What::Ref(b)) => {
                a.domain == b.domain
                    && a.content == b.content
                    && a.offset as u64 + self.count == b.offset as u64
            }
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

/// Merges runs that follow each other on both sides, in place, up to
/// `cap` blocks an item ([`item_cap`]).
pub fn merge(items: &mut Vec<Item>, cap: u64) {
    let mut out: Vec<Item> = Vec::with_capacity(items.len());
    for it in items.drain(..) {
        if let Some(last) = out.last_mut()
            && last.joins(&it)
            && last.count + it.count <= cap
        {
            last.count += it.count;
            match (&mut last.what, it.what) {
                (What::Mapped { crcs: Some(a), .. }, What::Mapped { crcs: Some(b), .. }) => {
                    a.extend(&b)
                }
                (What::Ref(a), What::Ref(b)) => a.crcs.extend(&b.crcs),
                _ => {}
            }
            continue;
        }
        out.push(it);
    }
    *items = out;
}

/// [`merge`] of `items` (merged but for the `n` items inserted at `i`):
/// only those and their neighbours can join.
pub fn merge_around(items: &mut Vec<Item>, i: usize, n: usize, cap: u64) {
    let lo = i.saturating_sub(1);
    let hi = (i + n + 1).min(items.len());
    let mut part: Vec<Item> = items.drain(lo..hi).collect();
    merge(&mut part, cap);
    items.splice(lo..lo, part);
}

/// How `items` (sorted, merged) are coded: for each maximal stretch of
/// one object's logically adjacent mapped runs, ranges or packed
/// entries, whichever is smaller. Returns the entries as
/// (first item, items) groups with a flag for packed.
fn plan(items: &[Item], inline: bool) -> Vec<(usize, usize, bool)> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < items.len() {
        if !matches!(items[i].what, What::Mapped { .. }) {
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
        let ranges: u64 = items[i..j]
            .iter()
            .map(|x| range_bytes(x.count, inline))
            .sum();
        let packed = 16 * blocks.div_ceil(MAX_PACKED as u64) + 8 * blocks;
        // Offsets from a base are 32-bit: a stretch spread wider stays
        // ranges.
        let phys = |x: &Item| match x.what {
            What::Mapped { physical, .. } => (physical, physical + x.count),
            _ => unreachable!("a stretch is mapped"),
        };
        let lo = items[i..j].iter().map(|x| phys(x).0).min().unwrap();
        let hi = items[i..j].iter().map(|x| phys(x).1).max().unwrap();
        if packed < ranges && hi - lo <= u32::MAX as u64 {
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

/// The bytes a mapped run of `count` blocks takes coded as ranges: one
/// entry, or with checksums one per [`MAX_INLINE_RANGE`] blocks.
fn range_bytes(count: u64, inline: bool) -> u64 {
    if inline {
        16 * count.div_ceil(MAX_INLINE_RANGE) + 4 * count
    } else {
        16
    }
}

/// The bytes a reference entry of `count` blocks takes.
fn ref_bytes(count: usize) -> usize {
    48 + 4 * count
}

/// An entry's kind (a tag, or [`KIND_REF`]), its block count and its
/// bytes on the page, from its count-and-tag word.
fn entry(ct: u32) -> (u32, u64, usize) {
    let (tag, count) = (ct >> 30, (ct & ((1 << 30) - 1)) as u64);
    match tag {
        TAG_ZEROS if ct & REF_BIT != 0 => {
            let n = (ct & 0x1f) as u64;
            (KIND_REF, n, ref_bytes(n as usize))
        }
        TAG_RANGE => (tag, count, 16),
        TAG_ZEROS => (tag, count, 8),
        TAG_PACKED => (tag, count, 16 + 8 * count as usize),
        _ => (tag, count, 16 + 4 * count as usize),
    }
}

/// The bytes `items` (sorted, merged) take in a leaf's payload, coded
/// with checksums in the leaf if `inline`.
pub fn size(items: &[Item], inline: bool) -> usize {
    planned_size(items, &plan(items, inline), inline)
}

fn planned_size(items: &[Item], plan: &[(usize, usize, bool)], inline: bool) -> usize {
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
        } else if let What::Ref(r) = &items[first].what {
            ref_bytes(r.crcs.len())
        } else {
            range_bytes(items[first].count, inline) as usize
        };
    }
    n
}

/// Whether `items` fit one leaf.
pub fn fits(items: &[Item], inline: bool) -> bool {
    size(items, inline) <= PAYLOAD
}

/// Writes a leaf holding `items` (sorted, merged, fitting) into `page`,
/// with every mapped block's checksum in it if `inline` (format 5).
/// `crc` gives a mapped block's checksum where an item doesn't carry it
/// and the leaf does.
pub fn write(
    page: &mut [u8],
    generation: u32,
    items: &[Item],
    inline: bool,
    crc: &mut dyn FnMut(u64) -> Result<u32, EngineError>,
) -> Result<(), EngineError> {
    write_planned(page, generation, items, &plan(items, inline), inline, crc)
}

/// [`write()`], if `items` (sorted, merged) fit a leaf: `false`, and the
/// page untouched, where they don't. Plans the coding once for both.
pub fn write_if_fits(
    page: &mut [u8],
    generation: u32,
    items: &[Item],
    inline: bool,
    crc: &mut dyn FnMut(u64) -> Result<u32, EngineError>,
) -> Result<bool, EngineError> {
    let p = plan(items, inline);
    if planned_size(items, &p, inline) > PAYLOAD {
        return Ok(false);
    }
    write_planned(page, generation, items, &p, inline, crc)?;
    Ok(true)
}

fn write_planned(
    page: &mut [u8],
    generation: u32,
    items: &[Item],
    plan: &[(usize, usize, bool)],
    inline: bool,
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
            match &it.what {
                What::Mapped { physical, crcs } if inline => {
                    let mut lb = it.block;
                    let mut pb = *physical;
                    let mut k = 0usize;
                    while lb < it.end() {
                        let n = (it.end() - lb).min(MAX_INLINE_RANGE);
                        put32(page, &mut at, lb as u32);
                        put32(page, &mut at, n as u32 | (TAG_RANGE_CRCS << 30));
                        put64(page, &mut at, pb);
                        for i in 0..n {
                            let c = match crcs {
                                Some(c) => c[k],
                                None => crc(pb + i)?,
                            };
                            put32(page, &mut at, c);
                            k += 1;
                        }
                        lb += n;
                        pb += n;
                        entries += 1;
                    }
                }
                What::Mapped { physical, .. } => {
                    put32(page, &mut at, it.block as u32);
                    put32(page, &mut at, it.count as u32 | (TAG_RANGE << 30));
                    put64(page, &mut at, *physical);
                    entries += 1;
                }
                What::Zeros => {
                    assert!(
                        it.count < REF_BIT as u64,
                        "a zeros run that long reads as a reference"
                    );
                    put32(page, &mut at, it.block as u32);
                    put32(page, &mut at, it.count as u32 | (TAG_ZEROS << 30));
                    entries += 1;
                }
                What::Ref(r) => {
                    assert!(r.is_valid() && r.crcs.len() as u64 == it.count);
                    put32(page, &mut at, it.block as u32);
                    put32(
                        page,
                        &mut at,
                        it.count as u32 | (r.offset as u32) << 5 | REF_BIT | (TAG_ZEROS << 30),
                    );
                    put64(page, &mut at, r.domain);
                    page[at..at + 32].copy_from_slice(&r.content);
                    at += 32;
                    for &c in r.crcs.iter() {
                        put32(page, &mut at, c);
                    }
                    entries += 1;
                }
            }
        }
        page[count_at..count_at + 2].copy_from_slice(&entries.to_le_bytes());
    }
    assert!(at <= PAGE, "the leaf overflowed: {at} bytes");
    Header::new(Kind::MapLeaf, 0, groups, generation).put(page);
    Ok(())
}

/// What a leaf says of one block, read from the page without decoding it
/// ([`read`] builds every item; a lookup needs one entry).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    Hole,
    Zeros,
    /// In a reference: the block's own part of it.
    Ref(Box<Reference>),
    /// In a range entry of `count` blocks whose first physical block is
    /// at `phys_at` on the page. Its checksum is at `crc_at` on the page
    /// in a range with checksums (format 5), else in the table.
    Range {
        physical: u64,
        count: u64,
        phys_at: usize,
        crc: Option<u32>,
        crc_at: Option<usize>,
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
            let (tag, count, len) = entry(u32_at(at + 4)?);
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
                            crc: None,
                            crc_at: None,
                        },
                        TAG_RANGE_CRCS => {
                            let c = at + 16 + 4 * k as usize;
                            Found::Range {
                                physical: u64_at(at + 8)? + k,
                                count,
                                phys_at: at + 8,
                                crc: Some(u32_at(c)?),
                                crc_at: Some(c),
                            }
                        }
                        TAG_ZEROS => Found::Zeros,
                        KIND_REF => {
                            let ct = u32_at(at + 4)?;
                            let content: [u8; 32] = page
                                .get(at + 16..at + 48)
                                .ok_or_else(bad)?
                                .try_into()
                                .unwrap();
                            Found::Ref(Box::new(Reference {
                                domain: u64_at(at + 8)?,
                                content,
                                offset: ((ct >> 5) & 0xf) as u8 + k as u8,
                                crcs: Crcs::One(u32_at(at + 48 + 4 * k as usize)?),
                            }))
                        }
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
            let (tag, count, len) = entry(u32_at(at + 4)?);
            at += len;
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
pub fn read(page: &[u8], groups: u16, pno: u64, cap: u64) -> Result<Vec<Item>, EngineError> {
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
            let (tag, count, _) = entry(ct);
            match tag {
                KIND_REF => {
                    let domain = u64_at(&mut at)?;
                    let content: [u8; 32] = take(&mut at, 32)?.try_into().unwrap();
                    let raw = take(&mut at, 4 * count as usize)?;
                    let c: Vec<u32> = raw
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|b| u32::from_le_bytes(*b))
                        .collect();
                    let r = Reference {
                        domain,
                        content,
                        offset: ((ct >> 5) & 0xf) as u8,
                        crcs: Crcs::from_slice(&c),
                    };
                    if !r.is_valid() {
                        return Err(EngineError::Corrupt(format!(
                            "index leaf {pno}: a reference past its unit"
                        )));
                    }
                    items.push(Item {
                        object,
                        block,
                        count,
                        what: What::Ref(Box::new(r)),
                    });
                }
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
                TAG_RANGE_CRCS => {
                    let physical = u64_at(&mut at)?;
                    let raw = take(&mut at, 4 * count as usize)?;
                    let c: Vec<u32> = raw
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|b| u32::from_le_bytes(*b))
                        .collect();
                    items.push(Item {
                        object,
                        block,
                        count,
                        what: What::Mapped {
                            physical,
                            crcs: Some(Crcs::from_slice(&c)),
                        },
                    });
                }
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
    merge(&mut items, cap);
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
        coded(items, false)
    }

    fn coded(items: &[Item], inline: bool) -> Vec<Item> {
        let mut p = vec![0u8; PAGE];
        let mut table = |pb: u64| Ok(pb as u32 ^ 0xdead);
        write(&mut p, 3, items, inline, &mut table).unwrap();
        seal(&mut p, 12, 7);
        let h = check(&p, 12, 7).unwrap();
        assert_eq!(h.kind, Kind::MapLeaf);
        read(&p, h.count, 12, item_cap(inline)).unwrap()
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
        merge(&mut items, MAX_COUNT);
        assert_eq!(round_trip(&items), items);
        assert_eq!(size(&items, false), 10 + 16 + 8 + 10 + 16);
    }

    /// Format 7: a reference between ranges and zeros comes back whole,
    /// and adjacent parts of one unit merge into one entry of 48 bytes
    /// and a checksum a block.
    #[test]
    fn references_round_trip_and_merge_within_their_unit() {
        let r = |offset: u8, crcs: &[u32]| Item {
            object: 1,
            block: 100 + offset as u64,
            count: crcs.len() as u64,
            what: What::Ref(Box::new(Reference {
                domain: 0xfeed,
                content: [7; 32],
                offset,
                crcs: Crcs::from_slice(crcs),
            })),
        };
        let mut items = vec![
            mapped(1, 0, 64, 5000),
            r(0, &[1, 2, 3]),
            r(3, &[4]),
            r(4, &[5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            Item {
                object: 1,
                block: 200,
                count: 8,
                what: What::Zeros,
            },
        ];
        merge(&mut items, item_cap(true));
        assert_eq!(items.len(), 3, "one reference for the whole unit");
        assert_eq!(items[1].count, 16);
        assert_eq!(coded(&items, false), items);
        // Inline, the range gets its checksums from the table.
        assert_eq!(coded(&items, true)[1..], items[1..]);
        assert_eq!(size(&items, false), 10 + 16 + (48 + 4 * 16) + 8);
        // Found block by block, with its place in the unit.
        let mut p = vec![0u8; PAGE];
        write(&mut p, 1, &items, true, &mut |_| Ok(0)).unwrap();
        seal(&mut p, 12, 7);
        let h = check(&p, 12, 7).unwrap();
        match find(&p, h.count, 1, 105, 12).unwrap() {
            Found::Ref(f) => {
                assert_eq!((f.offset, &f.crcs[..]), (5, &[6][..]));
            }
            other => panic!("{other:?}"),
        }
        // Held, as mapped blocks are; zeros aren't.
        assert_eq!(covered(&p, h.count, 1, 100, 116, 12).unwrap(), 116);
        assert_eq!(covered(&p, h.count, 1, 60, 300, 12).unwrap(), 64);
        assert_eq!(covered(&p, h.count, 1, 104, 300, 12).unwrap(), 116);
    }

    #[test]
    fn a_fragmented_stretch_is_packed_with_its_checksums() {
        // 40 single blocks scattered: 40 ranges would take 640 bytes,
        // packed 16 + 320.
        let items: Vec<Item> = (0..40).map(|i| mapped(9, i, 1, 10_000 + 37 * i)).collect();
        assert_eq!(size(&items, false), 10 + 16 + 8 * 40);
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
        assert!(fits(&items, false));
        assert_eq!(round_trip(&items), items);
        let mut more = items.clone();
        more.push(mapped(1, 10 * per as u64, 2, 100 * per as u64));
        assert!(!fits(&more, false));
    }

    fn with_crcs(object: u64, block: u64, count: u64, physical: u64) -> Item {
        let c: Vec<u32> = (0..count).map(|k| (physical + k) as u32 ^ 0xbeef).collect();
        Item {
            object,
            block,
            count,
            what: What::Mapped {
                physical,
                crcs: Some(Crcs::from_slice(&c)),
            },
        }
    }

    #[test]
    fn ranges_carry_their_checksums_in_format_5() {
        // A run longer than one entry, a zeros run and a short range: the
        // checksums come back with each, none from the table.
        let mut items = vec![
            with_crcs(1, 0, 600, 5000),
            Item {
                object: 1,
                block: 2000,
                count: 8,
                what: What::Zeros,
            },
            with_crcs(2, 7, 3, 900),
        ];
        merge(&mut items, MAX_COUNT);
        let n = |c: u64| 16 * c.div_ceil(MAX_INLINE_RANGE) as usize + 4 * c as usize;
        assert_eq!(size(&items, true), 10 + n(600) + 8 + 10 + n(3));
        let back = coded(&items, true);
        // Read back as one item per entry (496 blocks at most).
        let mut whole = back.clone();
        merge(&mut whole, MAX_COUNT);
        assert_eq!(whole, items);
        assert!(back.iter().all(|x| x.count <= MAX_INLINE_RANGE));
        // A lookup finds the checksum on the page.
        let mut p = vec![0u8; PAGE];
        write(&mut p, 3, &items, true, &mut |_| unreachable!("no table")).unwrap();
        seal(&mut p, 12, 7);
        let h = check(&p, 12, 7).unwrap();
        for b in [0u64, 495, 496, 599] {
            match find(&p, h.count, 1, b, 12).unwrap() {
                Found::Range {
                    physical,
                    crc,
                    crc_at: Some(at),
                    ..
                } => {
                    assert_eq!(physical, 5000 + b);
                    assert_eq!(crc, Some((5000 + b) as u32 ^ 0xbeef));
                    assert_eq!(&p[at..at + 4], &crc.unwrap().to_le_bytes());
                }
                f => panic!("block {b}: {f:?}"),
            }
        }
        assert_eq!(covered(&p, h.count, 1, 0, 600, 12).unwrap(), 600);
        // A format-4 range's checksum comes from the table instead.
        let ranges = vec![mapped(1, 0, 4, 70)];
        let back = coded(&ranges, true);
        let What::Mapped { crcs, .. } = &back[0].what else {
            panic!()
        };
        assert_eq!(
            crcs.as_deref(),
            Some(&[70 ^ 0xdead, 71 ^ 0xdead, 72 ^ 0xdead, 73 ^ 0xdead][..])
        );
    }

    #[test]
    fn two_longest_ranges_with_checksums_fit_a_leaf() {
        let items = vec![
            with_crcs(1, 0, MAX_INLINE_RANGE, 10),
            with_crcs(2, 0, MAX_INLINE_RANGE, 10_000),
        ];
        assert!(fits(&items, true));
        assert_eq!(coded(&items, true), items);
    }

    #[test]
    fn fragmented_stretches_stay_packed_in_format_5() {
        // Single scattered blocks: packed (8 a block) beats ranges with
        // checksums (20 a block); runs of 8 the other way.
        let singles: Vec<Item> = (0..40)
            .map(|i| with_crcs(9, i, 1, 10_000 + 37 * i))
            .collect();
        assert_eq!(size(&singles, true), 10 + 16 + 8 * 40);
        let eights: Vec<Item> = (0..10)
            .map(|i| with_crcs(9, 8 * i, 8, 10_000 + 100 * i))
            .collect();
        assert_eq!(size(&eights, true), 10 + 10 * (16 + 32));
        assert_eq!(coded(&eights, true), eights);
    }
}
