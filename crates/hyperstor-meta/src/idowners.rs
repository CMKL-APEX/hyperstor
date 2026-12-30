//! Owners of ids: users whose VMs mount filesystems with their ids mapped
//! into ranges of their own (04-decisions.md D590, D591; 29-hsfs.md
//! §32.13). Rows of the replicated store's settings table, as the sealing
//! keys are, so a member from before them still applies every entry:
//!
//! - `idowner/<seq>`: an owner's name, its extents, when and by whom it
//!   was made, and when it was deleted if it was. `<seq>` is 10 digits.
//!
//! A deleted owner's row stays: its stored ids are never given out again,
//! as files may still have them. Its name may be: the new owner gets ids
//! of its own.
//!
//! Writes go through the leader. A metadata server asks the leader too
//! (`Msg::FsOwner`), so an owner just deleted mounts nothing more.

use crate::store::{self, Db, Origin, Table};
use crate::tokens::TokenError as Error;
use glidex_raftstore::store::{StoreError, definition};
use hyperstor_codec::{Dec, DecodeError, Enc};
use redb::ReadableTable as _;

const KEY: &str = "idowner/";

/// Where stored ids that hyperstor picks start: above what directories
/// and systemd's containers use by default.
pub const FIRST: u32 = 1 << 31;
/// How many ids an extent has unless asked otherwise.
pub const LEN: u32 = 65536;
/// The most extents an owner has: a mount's session carries them.
pub const EXTENTS_MAX: usize = 64;

/// `len` ids from `guest` in the owner's VMs, stored from `stored`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub guest: u32,
    pub stored: u32,
    pub len: u32,
}

/// An extent asked for: where it is stored is picked unless given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ask {
    pub guest: u32,
    pub stored: Option<u32>,
    pub len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    pub seq: u32,
    pub name: String,
    pub extents: Vec<Extent>,
    pub created_unix: u64,
    pub created_by: String,
    /// 0 while it isn't deleted.
    pub deleted_unix: u64,
}

impl Owner {
    fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.str(&self.name)
            .seq(&self.extents, |e, x| {
                e.u32(x.guest).u32(x.stored).u32(x.len);
            })
            .u64(self.created_unix)
            .str(&self.created_by)
            .u64(self.deleted_unix);
        e.into_vec()
    }

    fn decode(seq: u32, b: &[u8]) -> Result<Owner, DecodeError> {
        let mut d = Dec::new(b);
        let o = Owner {
            seq,
            name: d.str()?.to_string(),
            extents: d.seq(12, |d| {
                Ok(Extent {
                    guest: d.u32()?,
                    stored: d.u32()?,
                    len: d.u32()?,
                })
            })?,
            created_unix: d.u64()?,
            created_by: d.str()?.to_string(),
            deleted_unix: d.u64()?,
        };
        d.finish()?;
        Ok(o)
    }

    fn holds(&self, stored: u32) -> bool {
        self.extents
            .iter()
            .any(|e| stored >= e.stored && stored - e.stored < e.len)
    }
}

fn refused<T>(reason: &'static str, why: impl Into<String>) -> Result<T, Error> {
    Err(Error::Refused {
        reason,
        why: why.into(),
    })
}

fn bad(row: &str, e: impl std::fmt::Display) -> Error {
    Error::Store(format!("{row}: {e}"))
}

/// An owner's name: 1 to 64 letters, digits, `.`, `_`, `-` and `@`, as a
/// directory's user names are, starting with a letter or digit.
pub fn valid_name(n: &str) -> bool {
    n.len() <= 64
        && n.starts_with(|c: char| c.is_ascii_alphanumeric())
        && n.chars()
            .all(|c| c.is_ascii_alphanumeric() || "._-@".contains(c))
}

fn row(seq: u32) -> String {
    format!("{KEY}{seq:010}")
}

/// The owners among settings rows from [`KEY`] on.
fn read<'a, E: std::fmt::Display>(
    rows: impl Iterator<
        Item = Result<
            (
                redb::AccessGuard<'a, &'static str>,
                redb::AccessGuard<'a, &'static [u8]>,
            ),
            E,
        >,
    >,
) -> Result<Vec<Owner>, Error> {
    let mut out = Vec::new();
    for r in rows {
        let (k, v) = r.map_err(|e| Error::Store(e.to_string()))?;
        let Some(seq) = k.value().strip_prefix(KEY) else {
            break;
        };
        let n: u32 = seq.parse().map_err(|e| bad(k.value(), e))?;
        out.push(Owner::decode(n, v.value()).map_err(|e| bad(k.value(), e))?);
    }
    Ok(out)
}

/// Every owner ever made, in that order, from this member's copy: those
/// deleted too.
pub fn all(db: &Db) -> Result<Vec<Owner>, Error> {
    let txn = db.begin_read().map_err(|e| Error::Store(e.to_string()))?;
    match txn.open_table(definition::<store::MapSchema>(Table::Settings)) {
        Ok(t) => read(t.range(KEY..).map_err(|e| Error::Store(e.to_string()))?),
        Err(_) => Ok(Vec::new()),
    }
}

/// Owner `name`'s extents for a mount that shares stored gids `groups`
/// with it: refused for no such owner, and for a group that is root's or
/// any owner's, even a deleted one's.
pub fn mount(db: &Db, name: &str, groups: &[u32]) -> Result<Vec<Extent>, Error> {
    let owners = all(db)?;
    let Some(o) = owners
        .iter()
        .find(|o| o.deleted_unix == 0 && o.name == name)
    else {
        return refused("not_found", format!("no owner {name:?}"));
    };
    for g in groups {
        if *g == 0 || owners.iter().any(|o| o.holds(*g)) {
            return refused("invalid_argument", format!("group {g} can't be shared"));
        }
    }
    Ok(o.extents.clone())
}

fn overlap(a: u32, n: u32, b: u32, m: u32) -> bool {
    u64::from(a) < u64::from(b) + u64::from(m) && u64::from(b) < u64::from(a) + u64::from(n)
}

/// `have` with `asks` added, none overlapping another in the VM or, as
/// stored, any of `owners`'.
fn place(owners: &[Owner], have: &[Extent], asks: &[Ask]) -> Result<Vec<Extent>, Error> {
    let mut out = have.to_vec();
    for a in asks {
        if a.len == 0 || a.guest.checked_add(a.len).is_none() {
            return refused(
                "invalid_argument",
                "an extent is empty, or passes the last id",
            );
        }
        if out.iter().any(|e| overlap(e.guest, e.len, a.guest, a.len)) {
            return refused("invalid_argument", "extents overlap in the VM");
        }
        let taken = || owners.iter().flat_map(|o| &o.extents).chain(&out);
        let stored = match a.stored {
            Some(s) => s,
            // After the last ever given from there on, on a multiple of
            // the default length.
            None => {
                let end = taken()
                    .map(|e| u64::from(e.stored) + u64::from(e.len))
                    .fold(u64::from(FIRST), u64::max)
                    .next_multiple_of(u64::from(LEN));
                match u32::try_from(end) {
                    Ok(s) => s,
                    Err(_) => return refused("exhausted", "no stored ids are left to pick"),
                }
            }
        };
        // Never the stored root, nor the last id, which means none.
        if stored == 0 || stored.checked_add(a.len).is_none() {
            return match a.stored {
                Some(_) => refused(
                    "invalid_argument",
                    "stored ids start after 0 and end before the last id",
                ),
                None => refused("exhausted", "no stored ids are left to pick"),
            };
        }
        if taken().any(|e| overlap(e.stored, e.len, stored, a.len)) {
            return refused(
                "id_range_taken",
                format!(
                    "stored ids {stored} to {} are an owner's, or were",
                    stored + a.len - 1
                ),
            );
        }
        out.push(Extent {
            guest: a.guest,
            stored,
            len: a.len,
        });
    }
    if out.len() > EXTENTS_MAX {
        return refused(
            "invalid_argument",
            format!("an owner has at most {EXTENTS_MAX} extents"),
        );
    }
    if !out.iter().any(|e| e.guest == 0) {
        return refused("invalid_argument", "one extent must start at the VM's id 0");
    }
    Ok(out)
}

/// Runs `f` on the owners as stored and writes the one it gives. Only the
/// leader.
fn change(db: &Db, f: impl FnOnce(&[Owner]) -> Result<Owner, Error>) -> Result<Owner, Error> {
    db.write(Origin::Leader, |tx| -> Result<Owner, Error> {
        let mut t = tx
            .open_table(definition::<store::MapSchema>(Table::Settings))
            .map_err(StoreError::from)?;
        let o = f(&read(t.range(KEY..).map_err(StoreError::from)?)?)?;
        t.insert(row(o.seq).as_str(), o.encode().as_slice())
            .map_err(StoreError::from)?;
        Ok(o)
    })
}

fn live(owners: &[Owner], name: &str) -> Result<Owner, Error> {
    owners
        .iter()
        .find(|o| o.deleted_unix == 0 && o.name == name)
        .cloned()
        .ok_or(Error::NotFound)
}

/// Makes owner `name` with the extents asked for.
pub fn create(db: &Db, name: &str, asks: &[Ask], now: u64, by: &str) -> Result<Owner, Error> {
    if !valid_name(name) {
        return refused(
            "invalid_argument",
            "an owner's name is 1 to 64 letters, digits, '.', '_', '-' and '@', \
             starting with a letter or digit",
        );
    }
    change(db, |owners| {
        if live(owners, name).is_ok() {
            return refused("already_exists", format!("owner {name:?} exists"));
        }
        Ok(Owner {
            seq: owners.last().map_or(1, |o| o.seq + 1),
            name: name.to_string(),
            extents: place(owners, &[], asks)?,
            created_unix: now,
            created_by: by.to_string(),
            deleted_unix: 0,
        })
    })
}

/// Adds extents to owner `name`: its next mounts have them.
pub fn extend(db: &Db, name: &str, asks: &[Ask]) -> Result<Owner, Error> {
    change(db, |owners| {
        let mut o = live(owners, name)?;
        // Its own are among `owners`' already.
        o.extents = place(owners, &o.extents, asks)?;
        Ok(o)
    })
}

/// Deletes owner `name`: it mounts nothing more, and its stored ids are
/// never given out again.
pub fn delete(db: &Db, name: &str, now: u64) -> Result<Owner, Error> {
    change(db, |owners| {
        let mut o = live(owners, name)?;
        o.deleted_unix = now.max(1);
        Ok(o)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> (tempfile::TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::create(dir.path().join("map.redb")).unwrap();
        (dir, db)
    }

    fn ask(guest: u32, stored: Option<u32>, len: u32) -> Ask {
        Ask { guest, stored, len }
    }

    fn reason(r: Result<Owner, Error>) -> &'static str {
        match r {
            Err(Error::Refused { reason, .. }) => reason,
            r => panic!("{r:?}"),
        }
    }

    #[test]
    fn ranges_are_picked_apart_and_never_given_out_again() {
        let (_d, db) = db();
        let one = [ask(0, None, LEN)];
        let a = create(&db, "alice", &one, 5, "op").unwrap();
        let b = create(&db, "bob", &one, 5, "op").unwrap();
        assert_eq!(a.extents[0].stored, FIRST);
        assert_eq!(b.extents[0].stored, FIRST + LEN);
        assert_eq!(all(&db).unwrap(), vec![a.clone(), b.clone()]);
        assert_eq!(
            reason(create(&db, "alice", &one, 5, "op")),
            "already_exists"
        );
        // Deleted: gone for mounts, and its ids stay out of use even for
        // a new owner of the name.
        assert_eq!(mount(&db, "bob", &[]).unwrap(), b.extents);
        delete(&db, "bob", 9).unwrap();
        assert!(mount(&db, "bob", &[]).is_err());
        assert!(matches!(delete(&db, "bob", 9), Err(Error::NotFound)));
        let taken = [ask(0, Some(b.extents[0].stored + 5), 10)];
        assert_eq!(
            reason(create(&db, "carol", &taken, 9, "op")),
            "id_range_taken"
        );
        let b2 = create(&db, "bob", &one, 9, "op").unwrap();
        assert_eq!(b2.extents[0].stored, FIRST + 2 * LEN);
    }

    #[test]
    fn owners_get_more_extents_and_no_two_overlap() {
        let (_d, db) = db();
        create(&db, "alice", &[ask(0, Some(1_000_000), LEN)], 1, "op").unwrap();
        let a = extend(&db, "alice", &[ask(100_000, None, LEN)]).unwrap();
        assert_eq!(a.extents[0].stored, 1_000_000);
        assert_eq!(a.extents[1].stored, FIRST);
        assert_eq!(mount(&db, "alice", &[]).unwrap(), a.extents);
        for (more, why) in [
            (ask(165_535, None, 1), "invalid_argument"),
            (ask(200_000, None, 0), "invalid_argument"),
            (ask(u32::MAX, None, 1), "invalid_argument"),
            (ask(200_000, Some(0), 1), "invalid_argument"),
            (ask(200_000, Some(u32::MAX), 1), "invalid_argument"),
            (ask(200_000, Some(1_000_001), 1), "id_range_taken"),
            (ask(200_000, Some(FIRST - 1), 2), "id_range_taken"),
        ] {
            assert_eq!(reason(extend(&db, "alice", &[more])), why, "{more:?}");
        }
        // Without the VM's root, and too many.
        let r = create(&db, "bob", &[ask(1, None, 5)], 1, "op");
        assert_eq!(reason(r), "invalid_argument");
        let many: Vec<Ask> = (0..=EXTENTS_MAX as u32).map(|i| ask(i, None, 1)).collect();
        assert_eq!(
            reason(create(&db, "bob", &many, 1, "op")),
            "invalid_argument"
        );
        assert!(matches!(extend(&db, "bob", &[]), Err(Error::NotFound)));
        // The end of the ids.
        let last = u32::MAX - 100;
        create(&db, "end", &[ask(0, Some(last), 100)], 1, "op").unwrap();
        assert_eq!(
            reason(create(&db, "bob", &[ask(0, None, 1)], 1, "op")),
            "exhausted"
        );
    }

    #[test]
    fn owners_ids_are_not_shared_as_groups() {
        let (_d, db) = db();
        let one = [ask(0, None, LEN)];
        create(&db, "alice", &one, 1, "op").unwrap();
        create(&db, "bob", &one, 1, "op").unwrap();
        delete(&db, "bob", 2).unwrap();
        assert!(mount(&db, "alice", &[500, 501]).is_ok());
        for g in [0, FIRST + 7, FIRST + LEN] {
            assert!(mount(&db, "alice", &[500, g]).is_err(), "{g}");
        }
    }

    #[test]
    fn names_are_checked() {
        for n in [
            "a",
            "alice",
            "alice@example.org",
            "u-1.x_y",
            &"a".repeat(64),
        ] {
            assert!(valid_name(n), "{n}");
        }
        for n in ["", "-a", "@a", "a b", "a/b", "é", &"a".repeat(65)] {
            assert!(!valid_name(n), "{n}");
        }
    }
}
