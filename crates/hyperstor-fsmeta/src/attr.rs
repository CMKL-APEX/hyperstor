//! An inode's record (00-filesystem.md F2): its kind, owner, mode, link
//! count, size, times, data version and, for a file, its layout.

use crate::errno::{Result, corrupt};
use hyperstor_codec::{Dec, Enc};
use std::time::{SystemTime, UNIX_EPOCH};

const V1: u8 = 1;
/// An inode a rollback holds (D523): its last field, [`Attr::rolled`], set.
const V2: u8 = 2;

/// Mode bits beyond the permissions.
pub const S_ISUID: u16 = 0o4000;
pub const S_ISGID: u16 = 0o2000;
pub const S_ISVTX: u16 = 0o1000;
/// The bits a mode keeps: permissions, setuid, setgid and sticky.
pub const MODE_BITS: u16 = 0o7777;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Kind {
    File = 1,
    Dir = 2,
    Symlink = 3,
    Fifo = 4,
    Socket = 5,
    Char = 6,
    Block = 7,
}

impl Kind {
    pub fn decode(b: u8) -> Option<Kind> {
        Some(match b {
            1 => Kind::File,
            2 => Kind::Dir,
            3 => Kind::Symlink,
            4 => Kind::Fifo,
            5 => Kind::Socket,
            6 => Kind::Char,
            7 => Kind::Block,
            _ => return None,
        })
    }

    /// The file type bits of `st_mode`.
    pub fn mode_bits(self) -> u32 {
        match self {
            Kind::File => 0o100000,
            Kind::Dir => 0o040000,
            Kind::Symlink => 0o120000,
            Kind::Fifo => 0o010000,
            Kind::Socket => 0o140000,
            Kind::Char => 0o020000,
            Kind::Block => 0o060000,
        }
    }
}

/// A time: seconds and nanoseconds since the epoch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Time {
    pub sec: i64,
    pub nsec: u32,
}

impl Time {
    pub fn now() -> Time {
        let d = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Time {
            sec: d.as_secs() as i64,
            nsec: d.subsec_nanos(),
        }
    }
}

/// Where a file's data goes (F4, D130): fixed when the file is made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    pub pool: u32,
    /// Bytes per chunk.
    pub chunk: u32,
    /// Placement groups per stripe group (D130).
    pub stripe: u32,
}

impl Layout {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1).u32(self.pool).u32(self.chunk).u32(self.stripe);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Layout> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(corrupt("a layout of an unknown version"));
        }
        Ok(Layout {
            pool: d.u32()?,
            chunk: d.u32()?,
            stripe: d.u32()?,
        })
    }
}

/// An inode's attributes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attr {
    pub kind: Kind,
    /// Permission, setuid, setgid and sticky bits.
    pub perm: u16,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: u64,
    pub atime: Time,
    pub mtime: Time,
    pub ctime: Time,
    /// A device's number.
    pub rdev: u64,
    /// A directory's parent: `..`, and the walk a rename makes to refuse
    /// a cycle (D425). The root is its own parent.
    pub parent: u64,
    /// Bumped by each change to a file's data, so caches know theirs is
    /// stale (§32.5).
    pub data_version: u64,
    /// A file's layout.
    pub layout: Option<Layout>,
    /// A symlink's target.
    pub target: Vec<u8>,
    /// A file's high-water mark (D483): the end, in bytes, of the last
    /// 64 GiB segment a client may have written. A client raises it before
    /// it first writes past it; a truncate fences the segments below it.
    pub mark: u64,
    /// A truncate's or a punched hole's cut whose fences haven't all been
    /// answered: the data version it made and the byte it cuts from
    /// (D483). Another truncate or punch waits for it.
    pub cut: Option<(u64, u64)>,
    /// Where that cut ends: [`CUT_TO_END`] for a truncate's or a
    /// reclaim's, the hole's end for a punch's.
    pub cut_end: u64,
    /// The filesystem's head epoch when the inode was made (D508): no
    /// chunk of it is under an older epoch, so its cuts need no masks.
    pub born: u64,
    /// Ranges where chunk versions under older epochs are hidden: cut
    /// after a snapshot (D508), they stay for the snapshot and read as
    /// zeros here. To the byte: a block a mask's edge splits is read once
    /// for each side and put together.
    pub hidden: Vec<Hidden>,
    /// The head epoch the pending cut was made under (D508): its fences
    /// cut chunk versions from it on, those before it being snapshots'.
    pub cut_epoch: u64,
    /// The head epoch of the rollback that restored it (D523): until
    /// that rollback ends, operations on the inode wait (`EBUSY`). 0 for
    /// none. Written as version 2, which servers from before refuse, so
    /// none of them changes an inode a rollback holds.
    pub rolled: u64,
}

/// [`Attr::cut_end`] for a cut to the file's end.
pub const CUT_TO_END: u64 = hyperstor_proto::FENCE_TO_END;

/// The most masks an inode keeps ([`Attr::hidden`]); a cut that would
/// need more is refused (`ENOSPC`).
pub const HIDDEN_MAX: usize = 1024;

/// Chunk versions under epochs before `epoch` read as zeros in
/// `[from, end)` (D508).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hidden {
    pub epoch: u64,
    pub from: u64,
    pub end: u64,
}

impl Hidden {
    /// Whether it hides at least what `o` does.
    fn covers(&self, o: &Hidden) -> bool {
        self.epoch >= o.epoch && self.from <= o.from && self.end >= o.end
    }
}

/// Adds `h` to `hidden`, dropping the masks it covers and merging it with
/// one of the same epoch it touches. False if `hidden` would grow past
/// [`HIDDEN_MAX`].
pub fn hide(hidden: &mut Vec<Hidden>, mut h: Hidden) -> bool {
    if h.from >= h.end || hidden.iter().any(|o| o.covers(&h)) {
        return true;
    }
    loop {
        let before = hidden.len();
        hidden.retain(|o| {
            if h.covers(o) {
                return false;
            }
            if o.epoch == h.epoch && o.from <= h.end && h.from <= o.end {
                h.from = h.from.min(o.from);
                h.end = h.end.max(o.end);
                return false;
            }
            true
        });
        if hidden.len() == before {
            break;
        }
    }
    if hidden.len() >= HIDDEN_MAX {
        return false;
    }
    hidden.push(h);
    hidden.sort_by_key(|o| (o.from, o.epoch));
    true
}

/// `[from, to)` cut where masks begin and end, each part with the oldest
/// epoch whose versions it may be read from: the newest mask's over it,
/// else 0. Neighbours with the same epoch are one part.
pub fn shown(hidden: &[Hidden], from: u64, to: u64) -> Vec<(u64, u64, u64)> {
    let mut edges = vec![from, to];
    for h in hidden {
        for e in [h.from, h.end] {
            if from < e && e < to {
                edges.push(e);
            }
        }
    }
    edges.sort_unstable();
    edges.dedup();
    let mut out: Vec<(u64, u64, u64)> = Vec::new();
    for w in edges.windows(2) {
        let oldest = hidden
            .iter()
            .filter(|h| h.from <= w[0] && w[1] <= h.end)
            .map(|h| h.epoch)
            .max()
            .unwrap_or(0);
        match out.last_mut() {
            Some(last) if last.2 == oldest => last.1 = w[1],
            _ => out.push((w[0], w[1], oldest)),
        }
    }
    out
}

impl Attr {
    /// A new inode of `kind`, its times all `at`.
    pub fn new(kind: Kind, perm: u16, uid: u32, gid: u32, at: Time) -> Attr {
        Attr {
            kind,
            perm: perm & MODE_BITS,
            uid,
            gid,
            nlink: 1,
            size: 0,
            atime: at,
            mtime: at,
            ctime: at,
            rdev: 0,
            parent: 0,
            data_version: 0,
            layout: None,
            target: Vec::new(),
            mark: 0,
            cut: None,
            cut_end: CUT_TO_END,
            born: 0,
            hidden: Vec::new(),
            cut_epoch: 0,
            rolled: 0,
        }
    }

    /// `st_mode`: type and mode bits.
    pub fn mode(&self) -> u32 {
        self.kind.mode_bits() | u32::from(self.perm)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(if self.rolled == 0 { V1 } else { V2 })
            .u8(self.kind as u8)
            .u16(self.perm)
            .u32(self.uid)
            .u32(self.gid)
            .u32(self.nlink)
            .u64(self.size);
        for t in [self.atime, self.mtime, self.ctime] {
            e.u64(t.sec as u64).u32(t.nsec);
        }
        e.u64(self.rdev).u64(self.parent).u64(self.data_version);
        match &self.layout {
            Some(l) => e.bool(true).u32(l.pool).u32(l.chunk).u32(l.stripe),
            None => e.bool(false),
        };
        e.bytes(&self.target);
        e.u64(self.mark);
        // A punch's cut goes after, where a server from before punches
        // doesn't look: one reading it in the truncate's place would cut
        // everything past the hole.
        let (truncate, punch) = match self.cut {
            Some(c) if self.cut_end == CUT_TO_END => (Some(c), None),
            Some(c) => (None, Some(c)),
            None => (None, None),
        };
        match truncate {
            Some((version, from)) => e.bool(true).u64(version).u64(from),
            None => e.bool(false),
        };
        match punch {
            Some((version, from)) => e.bool(true).u64(version).u64(from).u64(self.cut_end),
            None => e.bool(false),
        };
        // H3 (D508): written always, so later fields can follow.
        e.u64(self.born).u32(self.hidden.len() as u32);
        for h in &self.hidden {
            e.u64(h.epoch).u64(h.from).u64(h.end);
        }
        e.u64(self.cut_epoch);
        e.u64(self.rolled);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Attr> {
        let mut d = Dec::new(b);
        if !matches!(d.u8()?, V1 | V2) {
            return Err(corrupt("an inode of an unknown version"));
        }
        let kind = Kind::decode(d.u8()?).ok_or_else(|| corrupt("an inode of no known kind"))?;
        let perm = d.u16()?;
        let uid = d.u32()?;
        let gid = d.u32()?;
        let nlink = d.u32()?;
        let size = d.u64()?;
        let mut times = [Time::default(); 3];
        for t in &mut times {
            t.sec = d.u64()? as i64;
            t.nsec = d.u32()?;
        }
        let rdev = d.u64()?;
        let parent = d.u64()?;
        let data_version = d.u64()?;
        let layout = match d.bool()? {
            true => Some(Layout {
                pool: d.u32()?,
                chunk: d.u32()?,
                stripe: d.u32()?,
            }),
            false => None,
        };
        let target = d.bytes()?.to_vec();
        // Inodes written before D483 end here: no mark, no cut.
        let (mark, mut cut) = if d.remaining() == 0 {
            (0, None)
        } else {
            let mark = d.u64()?;
            let cut = match d.bool()? {
                true => Some((d.u64()?, d.u64()?)),
                false => None,
            };
            (mark, cut)
        };
        // A punched hole's cut, written only where there is no truncate's.
        let mut cut_end = CUT_TO_END;
        if d.remaining() > 0 && d.bool()? {
            let punch = (d.u64()?, d.u64()?);
            let end = d.u64()?;
            if cut.is_none() {
                cut = Some(punch);
                cut_end = end;
            }
        }
        // Inodes written before H3 end here: born at epoch 0, no masks.
        let (born, mut hidden) = (if d.remaining() > 0 { d.u64()? } else { 0 }, Vec::new());
        if d.remaining() > 0 {
            for _ in 0..d.u32()? {
                hidden.push(Hidden {
                    epoch: d.u64()?,
                    from: d.u64()?,
                    end: d.u64()?,
                });
            }
        }
        let cut_epoch = if d.remaining() > 0 { d.u64()? } else { 0 };
        let rolled = if d.remaining() > 0 { d.u64()? } else { 0 };
        // Later fields are appended; a reader ignores those it doesn't know.
        Ok(Attr {
            kind,
            perm,
            uid,
            gid,
            nlink,
            size,
            atime: times[0],
            mtime: times[1],
            ctime: times[2],
            rdev,
            parent,
            data_version,
            layout,
            target,
            mark,
            cut,
            cut_end,
            born,
            hidden,
            cut_epoch,
            rolled,
        })
    }
}

/// A directory entry's value: the child and its kind.
pub fn encode_entry(ino: u64, kind: Kind) -> Vec<u8> {
    let mut v = ino.to_be_bytes().to_vec();
    v.push(kind as u8);
    v
}

pub fn decode_entry(v: &[u8]) -> Result<(u64, Kind)> {
    let bad = || corrupt("a bad directory entry");
    if v.len() < 9 {
        return Err(bad());
    }
    let ino = u64::from_be_bytes(v[..8].try_into().expect("8 bytes"));
    Ok((ino, Kind::decode(v[8]).ok_or_else(bad)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let mut a = Attr::new(Kind::File, 0o4755, 10, 20, Time { sec: -5, nsec: 7 });
        a.size = 1 << 40;
        a.data_version = 3;
        a.layout = Some(Layout {
            pool: 4,
            chunk: 4 << 20,
            stripe: 8,
        });
        assert_eq!(Attr::decode(&a.encode()).unwrap(), a);
        // The mark and a pending cut (D483); an inode written before them
        // has neither.
        let mut cut = a.clone();
        cut.mark = 2 << 36;
        cut.cut = Some((4, 12345));
        assert_eq!(Attr::decode(&cut.encode()).unwrap(), cut);
        // H3's born epoch, masks, cut epoch and rollback tag (28 bytes
        // with no masks) end every inode.
        let before = a.encode();
        let h2 = before.len() - 28;
        assert_eq!(Attr::decode(&before[..h2 - 10]).unwrap(), a);
        assert_eq!(Attr::decode(&before[..h2 - 1]).unwrap(), a);
        assert_eq!(Attr::decode(&before[..h2]).unwrap(), a);
        // A punch's cut is where a server from before punches doesn't see
        // it: in the truncate's place, it reads none.
        let mut punch = cut.clone();
        punch.cut_end = 1 << 20;
        let b = punch.encode();
        assert_eq!(Attr::decode(&b).unwrap(), punch);
        assert_eq!(Attr::decode(&b[..b.len() - 28 - 25]).unwrap().cut, None);
        assert_eq!(b.len(), before.len() + 24);
        // A truncate's cut, then what H3 adds: the punch's empty slot is
        // read past, not taken for the next field.
        let mut snap = cut.clone();
        snap.born = 7;
        snap.cut_epoch = 9;

        snap.hidden = vec![
            Hidden {
                epoch: 3,
                from: 4096,
                end: CUT_TO_END,
            },
            Hidden {
                epoch: 5,
                from: 0,
                end: 8192,
            },
        ];
        assert_eq!(Attr::decode(&snap.encode()).unwrap(), snap);
        let mut snap_punch = punch.clone();
        snap_punch.born = 2;
        assert_eq!(Attr::decode(&snap_punch.encode()).unwrap(), snap_punch);
        let mut l = Attr::new(Kind::Symlink, 0o777, 0, 0, Time::now());
        l.target = b"../there".to_vec();
        assert_eq!(Attr::decode(&l.encode()).unwrap(), l);
        assert_eq!(l.mode(), 0o120777);
        // A rollback's tag (D523) makes it version 2, which servers from
        // before refuse; with none it is version 1, as before.
        let mut rolled = snap.clone();
        rolled.rolled = 12;
        let b = rolled.encode();
        assert_eq!((b[0], snap.encode()[0]), (V2, V1));
        assert_eq!(Attr::decode(&b).unwrap(), rolled);
        assert_eq!(
            Attr::decode(&snap.encode()[..snap.encode().len() - 8]).unwrap(),
            snap
        );
        // Fields appended later are ignored.
        let mut longer = a.encode();
        longer.extend_from_slice(b"later");
        assert_eq!(Attr::decode(&longer).unwrap(), a);
        assert!(Attr::decode(&a.encode()[..10]).is_err());
        assert_eq!(
            decode_entry(&encode_entry(9, Kind::Dir)).unwrap(),
            (9, Kind::Dir)
        );
        let lay = a.layout.unwrap();
        assert_eq!(Layout::decode(&lay.encode()).unwrap(), lay);
    }

    /// Masks (D508): one that hides as much as another replaces it, one
    /// of the same epoch it touches merges with it, and each byte reads
    /// from the newest mask over it on.
    #[test]
    fn masks_merge_and_show_the_newest() {
        let m = |epoch, from, end| Hidden { epoch, from, end };
        let mut h = Vec::new();
        assert!(hide(&mut h, m(2, 8192, CUT_TO_END)));
        assert!(hide(&mut h, m(2, 4096, 8192)));
        assert_eq!(h, vec![m(2, 4096, CUT_TO_END)]);
        // Covered: nothing changes.
        assert!(hide(&mut h, m(1, 12288, 16384)));
        assert_eq!(h, vec![m(2, 4096, CUT_TO_END)]);
        // A newer, smaller one stays beside it; a newer, larger one
        // replaces both.
        assert!(hide(&mut h, m(5, 20480, 24576)));
        assert_eq!(h.len(), 2);
        assert_eq!(shown(&h, 0, 4096), vec![(0, 4096, 0)]);
        assert_eq!(
            shown(&h, 4000, 8192),
            vec![(4000, 4096, 0), (4096, 8192, 2)]
        );
        assert_eq!(
            shown(&h, 16384, 30000),
            vec![(16384, 20480, 2), (20480, 24576, 5), (24576, 30000, 2)]
        );
        assert!(hide(&mut h, m(6, 0, CUT_TO_END)));
        assert_eq!(h, vec![m(6, 0, CUT_TO_END)]);
        // An empty range hides nothing; too many are refused.
        assert!(hide(&mut h, m(9, 5, 5)));
        let mut many: Vec<Hidden> = (0..HIDDEN_MAX as u64)
            .map(|i| m(i + 1, i * 8192, i * 8192 + 4096))
            .collect();
        many.sort_by_key(|o| (o.from, o.epoch));
        assert!(!hide(&mut many, m(10_000, 1 << 40, 1 << 41)));
        assert_eq!(many.len(), HIDDEN_MAX);
    }
}
