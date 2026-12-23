//! Where things are in a filesystem's table (00-filesystem.md F2). The
//! table is the filesystem's, so its rows needn't name it.
//!
//! | Row | Column | Value |
//! |---|---|---|
//! | `i` inode | `a` | the inode's [`Attr`](crate::Attr) |
//! | `i` inode | `x` name | an extended attribute |
//! | `d` parent hash name | `e` | the child's inode and kind |
//! | `n` | `n` | the next block of inode numbers (F3) |
//! | `U` | `U` | its inodes are counted in the table's counts (D557) |
//! | `c` inode | `c` | a truncate whose fences aren't all answered (D483) |
//! | `o` inode | `o` | a file without links, kept until reclaimed (F11) |
//! | `s` session | `a` | a client's session (F7) |
//! | `p` inode session | `p` | the session has the file open (F11) |
//! | `q` session inode | `p` | the same, found by session |
//! | `l` inode | `l` | the file's advisory locks (F7, [`crate::lock`]) |
//! | `m` session inode | `l` | the session holds locks of the file |

use hyperstor_codec::crc32c;

pub const ATTR: &[u8] = b"a";
pub const ENTRY: &[u8] = b"e";
pub const COUNTER: &[u8] = b"n";
/// The row (and column) that says the filesystem's inodes are counted in
/// its table's counts (25-kv-ranges.md §28.9, D557): made by a build that
/// counts, from its first inode. A filesystem made before has none, and
/// its files aren't known.
pub const COUNTED: &[u8] = b"U";
pub const CUT: &[u8] = b"c";
pub const ORPHAN: &[u8] = b"o";
pub const SESSIONS: &[u8] = b"s";
pub const OPEN: &[u8] = b"p";
pub const LOCKS: &[u8] = b"l";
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

pub fn cut(ino: u64) -> Vec<u8> {
    let mut k = CUT.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub fn orphan(ino: u64) -> Vec<u8> {
    let mut k = vec![b'o'];
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub fn orphan_ino(row: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(row.get(1..9)?.try_into().ok()?))
}

pub fn session(id: u64) -> Vec<u8> {
    let mut k = SESSIONS.to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

pub fn session_id(row: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(row.get(1..9)?.try_into().ok()?))
}

/// The sessions that have `ino` open begin with this.
pub fn opens_of(ino: u64) -> Vec<u8> {
    let mut k = OPEN.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

pub fn open(ino: u64, session: u64) -> Vec<u8> {
    let mut k = opens_of(ino);
    k.extend_from_slice(&session.to_be_bytes());
    k
}

/// The files `session` has open begin with this.
pub fn opened_by(session: u64) -> Vec<u8> {
    let mut k = vec![b'q'];
    k.extend_from_slice(&session.to_be_bytes());
    k
}

pub fn opened(session: u64, ino: u64) -> Vec<u8> {
    let mut k = opened_by(session);
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// The second number of a `p` or `q` row: the session of an open, or
/// the inode a session has open.
pub fn second(row: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(row.get(9..17)?.try_into().ok()?))
}

pub fn locks(ino: u64) -> Vec<u8> {
    let mut k = LOCKS.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

/// The files `session` holds locks of begin with this.
pub fn locked_by(session: u64) -> Vec<u8> {
    let mut k = vec![b'm'];
    k.extend_from_slice(&session.to_be_bytes());
    k
}

pub fn locked(session: u64, ino: u64) -> Vec<u8> {
    let mut k = locked_by(session);
    k.extend_from_slice(&ino.to_be_bytes());
    k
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
        assert_eq!(orphan_ino(&cut(42)), Some(42));
        assert!(cut(u64::MAX) < entries(0));
        assert_eq!(session_id(&session(5)), Some(5));
        assert!(open(7, 5).starts_with(&opens_of(7)));
        assert_eq!(second(&open(7, 5)), Some(5));
        assert_eq!(second(&opened(5, 7)), Some(7));
        // Sessions and opens sort apart from everything else.
        assert!(orphan(u64::MAX) < opens_of(0));
        assert!(open(u64::MAX, u64::MAX) < opened_by(0));
        assert!(opened(u64::MAX, u64::MAX) < session(0));
        // Locks, by file and by session, apart from the rest.
        assert!(inode(u64::MAX) < locks(0));
        assert!(locks(u64::MAX) < locked_by(0));
        assert!(locked(u64::MAX, u64::MAX) < COUNTER.to_vec());
        assert_eq!(second(&locked(5, 7)), Some(7));
    }
}
