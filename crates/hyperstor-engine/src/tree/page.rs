//! Pages of the on-device index (08-engine.md §7.6, D419; HS22 X0): 4 KiB,
//! a 16-byte header, and a checksum that names the page's place.
//!
//! Header, little-endian:
//!
//! | Bytes | Field |
//! |---|---|
//! | 0–1 | magic `HX` |
//! | 2 | kind ([`Kind`]) |
//! | 3 | level: 0 for leaves and pages that aren't nodes |
//! | 4 | format version ([`VERSION`]) |
//! | 5 | flags ([`flags`]); a page with a flag this build doesn't know is refused |
//! | 6–7 | count of entries |
//! | 8–11 | checksum: CRC32C seeded with the shard's salt (D266), over the page number and then the page with these four bytes zero |
//! | 12–15 | generation: the checkpoint that wrote the page |
//!
//! Seeding the checksum with the page number makes a page written to the
//! wrong place, or an old copy read from where a newer page now lives
//! under another salt, fail like damage. The salt is the checksum's
//! seed, named `seed` here: a CRC32C seed, not a cryptographic salt.

use crate::EngineError;
use hyperstor_codec::crc32c_append;

/// Bytes in a page: one device block.
pub const PAGE: usize = 4096;
/// Bytes of header.
pub const HEADER: usize = 16;
/// Bytes after the header.
pub const PAYLOAD: usize = PAGE - HEADER;
/// The format version this build writes and reads.
pub const VERSION: u8 = 1;

const MAGIC: [u8; 2] = *b"HX";
const CHECKSUM: std::ops::Range<usize> = 8..12;

/// What a page holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// A leaf of a block-map tree: range and packed entries (D408; X1).
    MapLeaf = 1,
    /// An inner node with fixed 16-byte keys: block-map trees
    /// ([`super::inner`]).
    Inner = 2,
    /// An inner node with slotted, variable-length keys and room for a
    /// message buffer: metadata trees (D419; X3).
    SlottedInner = 3,
    /// A page of checksums for range entries (D409): [`CRCS_PER_PAGE`].
    Crcs = 4,
    /// A page of the free-space bitmap (D412): [`BITS_PER_PAGE`] blocks.
    Bitmap = 5,
    /// A leaf of a metadata tree (X3).
    MetaLeaf = 6,
    /// A page of child page numbers above checksum or bitmap pages: the
    /// array by physical block (D434, [`super::radix`]).
    Radix = 7,
    /// A page of a large value of a metadata tree, chained to the next
    /// (D441).
    Overflow = 8,
}

impl Kind {
    fn from_u8(v: u8) -> Option<Kind> {
        Some(match v {
            1 => Kind::MapLeaf,
            2 => Kind::Inner,
            3 => Kind::SlottedInner,
            4 => Kind::Crcs,
            5 => Kind::Bitmap,
            6 => Kind::MetaLeaf,
            7 => Kind::Radix,
            8 => Kind::Overflow,
            _ => return None,
        })
    }
}

/// Header flags.
pub mod flags {
    /// The inner node buffers messages for its children (the Bε-tree,
    /// D416, D419). No build reads it yet, so every build refuses it.
    pub const BUFFERED: u8 = 1;
    /// The flags this build reads.
    pub const KNOWN: u8 = 0;
}

/// Checksums in a page of them: the payload's 4,080 bytes, 4 each.
pub const CRCS_PER_PAGE: usize = PAYLOAD / 4;
/// Blocks a bitmap page covers.
pub const BITS_PER_PAGE: usize = PAYLOAD * 8;

/// A page's header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub kind: Kind,
    pub level: u8,
    pub flags: u8,
    pub count: u16,
    pub generation: u32,
}

impl Header {
    pub fn new(kind: Kind, level: u8, count: u16, generation: u32) -> Self {
        Self {
            kind,
            level,
            flags: 0,
            count,
            generation,
        }
    }

    /// Writes the header into the first [`HEADER`] bytes of `page`,
    /// leaving the checksum to [`seal`].
    pub fn put(&self, page: &mut [u8]) {
        page[0..2].copy_from_slice(&MAGIC);
        page[2] = self.kind as u8;
        page[3] = self.level;
        page[4] = VERSION;
        page[5] = self.flags;
        page[6..8].copy_from_slice(&self.count.to_le_bytes());
        page[CHECKSUM].fill(0);
        page[12..16].copy_from_slice(&self.generation.to_le_bytes());
    }
}

fn checksum(page: &[u8], pno: u64, seed: u32) -> u32 {
    let c = crc32c_append(seed, &pno.to_le_bytes());
    let c = crc32c_append(c, &page[..CHECKSUM.start]);
    let c = crc32c_append(c, &[0; 4]);
    crc32c_append(c, &page[CHECKSUM.end..PAGE])
}

/// Sets the checksum of `page`, to be written as page `pno` of a tree
/// whose checksums are seeded with `seed`, and returns it: what a parent
/// with child checksums records (D452).
pub fn seal(page: &mut [u8], pno: u64, seed: u32) -> u32 {
    let c = checksum(page, pno, seed);
    page[CHECKSUM].copy_from_slice(&c.to_le_bytes());
    c
}

/// The checksum a page was sealed with, as stored in it.
pub fn sealed_with(page: &[u8]) -> u32 {
    u32::from_le_bytes(page[CHECKSUM].try_into().unwrap())
}

/// Checks `page`, read from page `pno`, and returns its header: refused
/// as corrupt when its checksum fails (damage, or a page written
/// elsewhere or by another tree), and as unsupported when it is of a
/// newer version or has flags this build doesn't read.
pub fn check(page: &[u8], pno: u64, seed: u32) -> Result<Header, EngineError> {
    let corrupt = |what: &str| EngineError::Corrupt(format!("index page {pno}: {what}"));
    if page.len() != PAGE {
        return Err(corrupt("not a whole page"));
    }
    let stored = u32::from_le_bytes(page[CHECKSUM].try_into().unwrap());
    if page[0..2] != MAGIC || checksum(page, pno, seed) != stored {
        return Err(corrupt("checksum"));
    }
    if page[4] > VERSION {
        return Err(EngineError::NewerFormat(page[4] as u32));
    }
    if page[5] & !flags::KNOWN != 0 {
        return Err(EngineError::UnsupportedFeatures {
            ro_compat: 0,
            incompat: (page[5] & !flags::KNOWN) as u64,
        });
    }
    parse(page, pno)
}

/// The header of `page` (page `pno`, for messages), without checking its
/// checksum: for a page in memory, sealed only when written.
pub fn parse(page: &[u8], pno: u64) -> Result<Header, EngineError> {
    let kind = Kind::from_u8(page[2])
        .ok_or_else(|| EngineError::Corrupt(format!("index page {pno}: unknown kind")))?;
    Ok(Header {
        kind,
        level: page[3],
        flags: page[5],
        count: u16::from_le_bytes([page[6], page[7]]),
        generation: u32::from_le_bytes(page[12..16].try_into().unwrap()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sealed(pno: u64, seed: u32) -> Vec<u8> {
        let mut p = vec![0u8; PAGE];
        Header::new(Kind::Inner, 2, 7, 41).put(&mut p);
        p[HEADER..]
            .iter_mut()
            .enumerate()
            .for_each(|(i, b)| *b = i as u8);
        seal(&mut p, pno, seed);
        p
    }

    #[test]
    fn a_sealed_page_checks_and_gives_its_header_back() {
        let p = sealed(9, 0xabc);
        let h = check(&p, 9, 0xabc).unwrap();
        assert_eq!(h, Header::new(Kind::Inner, 2, 7, 41));
    }

    #[test]
    fn damage_a_wrong_place_or_another_tree_fail() {
        let p = sealed(9, 0xabc);
        let mut bad = p.clone();
        bad[1000] ^= 1;
        assert!(matches!(
            check(&bad, 9, 0xabc),
            Err(EngineError::Corrupt(_))
        ));
        assert!(matches!(check(&p, 10, 0xabc), Err(EngineError::Corrupt(_))));
        assert!(matches!(check(&p, 9, 0xabd), Err(EngineError::Corrupt(_))));
        assert!(matches!(
            check(&vec![0u8; PAGE], 0, 0),
            Err(EngineError::Corrupt(_))
        ));
    }

    #[test]
    fn a_buffered_node_or_a_newer_version_is_refused() {
        let mut p = sealed(3, 1);
        p[5] = flags::BUFFERED;
        seal(&mut p, 3, 1);
        assert!(matches!(
            check(&p, 3, 1),
            Err(EngineError::UnsupportedFeatures { incompat: 1, .. })
        ));
        let mut p = sealed(3, 1);
        p[4] = VERSION + 1;
        seal(&mut p, 3, 1);
        assert!(matches!(check(&p, 3, 1), Err(EngineError::NewerFormat(2))));
    }
}
