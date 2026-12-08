//! Where things are in a filesystem's table (00-filesystem.md F2). The
//! table is the filesystem's, so its rows needn't name it.
//!
//! | Row | Column | Value |
//! |---|---|---|
//! | `i` inode | `a` | the inode's [`Attr`](crate::Attr) |
//! | `i` inode | `x` name | an extended attribute |
//! | `d` parent hash name | `e` | the child's inode and kind |
//! | `n` | `n` | the next block of inode numbers (F3) |
//! | `o` inode | `o` | a file without links, kept until reclaimed (F11) |

use hyperstor_codec::crc32c;

pub const ATTR: &[u8] = b"a";
pub const ENTRY: &[u8] = b"e";
pub const COUNTER: &[u8] = b"n";
pub const ORPHAN: &[u8] = b"o";
/// Extended attributes' columns begin with this.
pub const XATTR: u8 = b'x';

pub fn inode(ino: u64) -> Vec<u8> {
    let mut k = vec![b'i'];
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// Entries of `parent` begin with this.
pub fn entries(parent: u64) -> Vec<u8> {
    let mut k = vec![b'd'];
    k.extend_from_slice(&parent.to_be_bytes());
    k
}

/// The hash before an entry's name: it spreads a directory's entries
/// over the ranges its span covers (F2). Stable: it orders `readdir`.
pub fn hash(name: &[u8]) -> u32 {
    crc32c(name)
}

pub fn entry(parent: u64, name: &[u8]) -> Vec<u8> {
    let mut k = entries(parent);
    k.extend_from_slice(&hash(name).to_be_bytes());
    k.extend_from_slice(name);
    k
}

/// An entry's name, from its row.
pub fn entry_name(row: &[u8]) -> &[u8] {
    &row[13..]
}

pub fn orphan(ino: u64) -> Vec<u8> {
    let mut k = vec![b'o'];
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub fn orphan_ino(row: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(row.get(1..9)?.try_into().ok()?))
}

pub fn xattr(name: &[u8]) -> Vec<u8> {
    let mut k = vec![XATTR];
    k.extend_from_slice(name);
    k
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_stay_under_their_parent() {
        let e = entry(7, b"name");
        assert!(e.starts_with(&entries(7)));
        assert!(!e.starts_with(&entries(8)));
        assert_eq!(entry_name(&e), b"name");
        // A parent's entries sort apart from every other's and from inodes.
        assert!(entry(7, &[0xff; 255]) < entries(8));
        assert!(entry(u64::MAX, &[0xff; 255]) < inode(0));
        assert_eq!(orphan_ino(&orphan(42)), Some(42));
    }
}
