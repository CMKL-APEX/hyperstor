//! The ids of a mount whose VM a user owns (04-decisions.md D590–D592;
//! 29-hsfs.md §32.13): guest ids mapped into the owner's ranges of stored
//! ids, as a Linux user namespace maps its own.

use crate::SetAttr;
use crate::attr::Attr;
use crate::errno::Errno;
use hyperstor_codec::{Dec, DecodeError, Enc};

/// What an id outside the map shows as: Linux's overflow id.
pub const NOBODY: u32 = 65534;
/// The most extents an owner has, and groups a mount shares: a mount's
/// session carries them.
pub const EXTENTS_MAX: usize = 64;

/// `len` ids from `guest` in the VM, stored from `stored`: uids and gids
/// alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub guest: u32,
    pub stored: u32,
    pub len: u32,
}

/// A group shared with the mount: the gid its VM sees, and the one
/// stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedGroup {
    pub guest: u32,
    pub stored: u32,
}

/// A mount's map: its owner's extents and the groups shared with it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdMap {
    /// Who the ids belong to, as the registry names them (D591).
    pub owner: String,
    pub extents: Vec<Extent>,
    pub groups: Vec<SharedGroup>,
}

/// Whether `[a, a + n)` and `[b, b + m)` share an id.
fn overlap(a: u32, n: u32, b: u32, m: u32) -> bool {
    let (a, n, b, m) = (u64::from(a), u64::from(n), u64::from(b), u64::from(m));
    a < b + m && b < a + n
}

/// `id` moved from the range at `from` to the one at `to`.
fn moved(id: u32, from: u32, to: u32, len: u32) -> Option<u32> {
    let off = id.checked_sub(from)?;
    if off < len { to.checked_add(off) } else { None }
}

impl IdMap {
    /// Why this isn't a map, if it isn't: each id must have one meaning
    /// both ways, `u32::MAX` (no id, to `chown`) none, and the VM's root
    /// must have one, as its kernel makes calls of its own.
    pub fn check(&self) -> Result<(), &'static str> {
        if self.extents.is_empty() {
            return Err("no extent");
        }
        if self.extents.len() > EXTENTS_MAX || self.groups.len() > EXTENTS_MAX {
            return Err("too many extents or groups");
        }
        for (i, e) in self.extents.iter().enumerate() {
            if e.len == 0 {
                return Err("an empty extent");
            }
            if e.guest.checked_add(e.len).is_none() || e.stored.checked_add(e.len).is_none() {
                return Err("an extent past the last id");
            }
            if e.stored == 0 {
                return Err("an extent over the stored root");
            }
            for o in &self.extents[..i] {
                if overlap(e.guest, e.len, o.guest, o.len)
                    || overlap(e.stored, e.len, o.stored, o.len)
                {
                    return Err("extents that overlap");
                }
            }
        }
        if self.uid_in(0).is_none() {
            return Err("no extent holds the VM's root");
        }
        for (i, g) in self.groups.iter().enumerate() {
            if g.stored == 0 || g.stored == u32::MAX || g.guest == u32::MAX {
                return Err("a shared group that is root's or no group");
            }
            if self.uid_in(g.guest).is_some() || self.uid_out(g.stored).is_some() {
                return Err("a shared group inside an extent");
            }
            if self.groups[..i]
                .iter()
                .any(|o| o.guest == g.guest || o.stored == g.stored)
            {
                return Err("a group shared twice");
            }
        }
        Ok(())
    }

    /// The stored uid of the VM's `uid`.
    pub fn uid_in(&self, uid: u32) -> Option<u32> {
        self.extents
            .iter()
            .find_map(|e| moved(uid, e.guest, e.stored, e.len))
    }

    /// The stored gid of the VM's `gid`: a shared group's too.
    pub fn gid_in(&self, gid: u32) -> Option<u32> {
        self.uid_in(gid).or_else(|| {
            let g = self.groups.iter().find(|g| g.guest == gid)?;
            Some(g.stored)
        })
    }

    /// The VM's uid for stored `uid`; none if it isn't the owner's.
    pub fn uid_out(&self, uid: u32) -> Option<u32> {
        self.extents
            .iter()
            .find_map(|e| moved(uid, e.stored, e.guest, e.len))
    }

    /// The VM's gid for stored `gid`; none if it is neither the owner's
    /// nor shared.
    pub fn gid_out(&self, gid: u32) -> Option<u32> {
        self.uid_out(gid).or_else(|| {
            let g = self.groups.iter().find(|g| g.stored == gid)?;
            Some(g.guest)
        })
    }

    /// `a` as the VM sees it (D592): ids the map has none for are
    /// [`NOBODY`]'s.
    pub fn show(&self, a: &mut Attr) {
        a.uid = self.uid_out(a.uid).unwrap_or(NOBODY);
        a.gid = self.gid_out(a.gid).unwrap_or(NOBODY);
    }

    /// The new owner and group `set` asks for, as stored: `EINVAL` for one
    /// the map has none for.
    pub fn take(&self, set: &mut SetAttr) -> Result<(), Errno> {
        if let Some(u) = &mut set.uid {
            *u = self.uid_in(*u).ok_or(Errno::Inval)?;
        }
        if let Some(g) = &mut set.gid {
            *g = self.gid_in(*g).ok_or(Errno::Inval)?;
        }
        Ok(())
    }

    pub fn encode(&self, e: &mut Enc) {
        e.str(&self.owner)
            .seq(&self.extents, |e, x| {
                e.u32(x.guest).u32(x.stored).u32(x.len);
            })
            .seq(&self.groups, |e, g| {
                e.u32(g.guest).u32(g.stored);
            });
    }

    pub fn decode(d: &mut Dec) -> Result<IdMap, DecodeError> {
        Ok(IdMap {
            owner: d.str()?.to_string(),
            extents: d.seq(12, |d| {
                Ok(Extent {
                    guest: d.u32()?,
                    stored: d.u32()?,
                    len: d.u32()?,
                })
            })?,
            groups: d.seq(8, |d| {
                Ok(SharedGroup {
                    guest: d.u32()?,
                    stored: d.u32()?,
                })
            })?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map() -> IdMap {
        IdMap {
            owner: "alice".into(),
            extents: vec![
                Extent {
                    guest: 0,
                    stored: 1_000_000,
                    len: 65536,
                },
                Extent {
                    guest: 100_000,
                    stored: 1_065_536,
                    len: 65536,
                },
            ],
            groups: vec![SharedGroup {
                guest: 70_000,
                stored: 500,
            }],
        }
    }

    #[test]
    fn ids_map_both_ways_and_others_have_none() {
        let m = map();
        assert_eq!(m.check(), Ok(()));
        for (guest, stored) in [
            (0, 1_000_000),
            (65_535, 1_065_535),
            (100_000, 1_065_536),
            (165_535, 1_131_071),
        ] {
            assert_eq!(m.uid_in(guest), Some(stored));
            assert_eq!(m.uid_out(stored), Some(guest));
            assert_eq!(m.gid_in(guest), Some(stored));
            assert_eq!(m.gid_out(stored), Some(guest));
        }
        for guest in [65_536, 99_999, 165_536, u32::MAX] {
            assert_eq!(m.uid_in(guest), None);
            assert_eq!(m.gid_in(guest), None);
        }
        for stored in [0, 500, 999_999, 1_131_072, u32::MAX] {
            assert_eq!(m.uid_out(stored), None);
        }
        // A shared group is a gid only.
        assert_eq!(
            (m.gid_in(70_000), m.gid_out(500)),
            (Some(500), Some(70_000))
        );
        assert_eq!(m.uid_in(70_000), None);
    }

    #[test]
    fn maps_with_two_meanings_or_none_are_refused() {
        let bad = |f: &dyn Fn(&mut IdMap)| {
            let mut m = map();
            f(&mut m);
            assert!(m.check().is_err(), "{m:?}");
        };
        bad(&|m| m.extents.clear());
        bad(&|m| m.extents[1].len = 0);
        bad(&|m| m.extents[1].guest = 65_535);
        bad(&|m| m.extents[1].stored = 1_065_535);
        bad(&|m| m.extents[1].len = u32::MAX);
        bad(&|m| m.extents[0].stored = 0);
        bad(&|m| m.extents[0].guest = 1);
        bad(&|m| m.groups[0].stored = 0);
        bad(&|m| m.groups[0].stored = 1_000_001);
        bad(&|m| m.groups[0].guest = 7);
        bad(&|m| m.groups.push(m.groups[0]));
        bad(&|m| m.extents = vec![m.extents[0]; EXTENTS_MAX + 1]);
    }

    #[test]
    fn maps_round_trip() {
        let mut e = Enc::new();
        map().encode(&mut e);
        let b = e.into_vec();
        let mut d = Dec::new(&b);
        assert_eq!(IdMap::decode(&mut d).unwrap(), map());
        assert_eq!(d.remaining(), 0);
    }
}
