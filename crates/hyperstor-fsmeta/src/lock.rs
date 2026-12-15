//! Advisory locks (00-filesystem.md F7; 04-decisions.md D493–D496): POSIX
//! byte-range locks (`fcntl`) and whole-file `flock` locks, held by an
//! owner in a session. One inode's locks are one value, read and written
//! by each lock call in a transaction, so two calls on a file are
//! serialized by their conflict on it.
//!
//! As Linux has them:
//! - `fcntl` and `flock` locks don't see each other.
//! - An owner's `fcntl` locks merge and split: a lock over part of its own
//!   lock of the other type replaces that part, and its adjacent or
//!   overlapping locks of one type become one.
//! - An owner's `flock` lock is one, replaced by its next.
//! - Two owners' locks conflict where they overlap and one is a write
//!   lock.

use crate::Fs;
use crate::errno::{Errno, Result, corrupt};
use crate::keys::{ATTR, LOCKS, inode, locked, locked_by, locks, second};
use crate::session::now_ms;
use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::Scan;
use hyperstor_kv::txn::Txn;

const V1: u8 = 1;
/// The last byte a lock can cover: to the end of the file, and past it.
pub const EOF: u64 = u64::MAX;

/// Whose lock: a client's session and, inside it, the owner its kernel
/// names (a process's open-file table for `fcntl`, an open file for
/// `flock`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Owner {
    pub session: u64,
    pub owner: u64,
}

/// A lock held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lock {
    pub owner: Owner,
    /// A `flock` lock; else `fcntl`'s.
    pub flock: bool,
    /// Exclusive; else shared.
    pub write: bool,
    /// Its first and last bytes, both in it.
    pub start: u64,
    pub end: u64,
    /// The holder's process, as its kernel gave it: answered by a test
    /// for a lock only to its own session.
    pub pid: u32,
}

/// What a lock call asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    Read,
    Write,
    Unlock,
}

/// One lock call: an owner's lock or unlock of `start..=end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    pub owner: Owner,
    pub flock: bool,
    pub want: Want,
    pub start: u64,
    pub end: u64,
    pub pid: u32,
}

impl Lock {
    fn overlaps(&self, start: u64, end: u64) -> bool {
        self.start <= end && start <= self.end
    }
}

/// The lock of another owner that `r` conflicts with, if any. An unlock
/// conflicts with nothing.
pub fn conflict(locks: &[Lock], r: &Request) -> Option<Lock> {
    if r.want == Want::Unlock {
        return None;
    }
    locks
        .iter()
        .find(|l| {
            l.flock == r.flock
                && l.owner != r.owner
                && l.overlaps(r.start, r.end)
                && (l.write || r.want == Want::Write)
        })
        .copied()
}

/// `locks` with `r` applied, as if nothing conflicts: kept sorted by
/// kind, owner and start, an owner's `fcntl` locks merged.
pub fn apply(locks: &[Lock], r: &Request) -> Vec<Lock> {
    let mut out: Vec<Lock> = Vec::with_capacity(locks.len() + 2);
    for l in locks {
        let mine = l.owner == r.owner && l.flock == r.flock;
        if !mine || (!r.flock && !l.overlaps(r.start, r.end)) {
            out.push(*l);
            continue;
        }
        if r.flock {
            // One `flock` lock an owner: the request replaces it.
            continue;
        }
        // The parts of `l` outside the request stay.
        if l.start < r.start {
            out.push(Lock {
                end: r.start - 1,
                ..*l
            });
        }
        if l.end > r.end {
            out.push(Lock {
                start: r.end + 1,
                ..*l
            });
        }
    }
    if r.want != Want::Unlock {
        out.push(Lock {
            owner: r.owner,
            flock: r.flock,
            write: r.want == Want::Write,
            start: r.start,
            end: r.end,
            pid: r.pid,
        });
    }
    normalize(out)
}

/// Sorted, and each owner's adjacent or overlapping `fcntl` locks of one
/// type merged, so equal sets are equal values.
fn normalize(mut locks: Vec<Lock>) -> Vec<Lock> {
    locks.sort_by_key(|l| (l.flock, l.owner, l.start, l.end, l.write));
    let mut out: Vec<Lock> = Vec::with_capacity(locks.len());
    for l in locks {
        if let Some(p) = out.last_mut()
            && !l.flock
            && !p.flock
            && p.owner == l.owner
            && p.write == l.write
            && l.start <= p.end.saturating_add(1)
        {
            p.end = p.end.max(l.end);
            p.pid = l.pid;
            continue;
        }
        out.push(l);
    }
    out
}

/// Drops every lock of `owner` of the kind `flock` says.
pub fn drop_owner(locks: &[Lock], owner: Owner, flock: bool) -> Vec<Lock> {
    locks
        .iter()
        .filter(|l| !(l.owner == owner && l.flock == flock))
        .copied()
        .collect()
}

/// Drops every lock of session `session`.
pub fn drop_session(locks: &[Lock], session: u64) -> Vec<Lock> {
    locks
        .iter()
        .filter(|l| l.owner.session != session)
        .copied()
        .collect()
}

pub fn encode(locks: &[Lock]) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(V1).seq(locks, |e, l| {
        e.u64(l.owner.session)
            .u64(l.owner.owner)
            .bool(l.flock)
            .bool(l.write)
            .u64(l.start)
            .u64(l.end)
            .u32(l.pid);
    });
    e.into_vec()
}

pub fn decode(b: &[u8]) -> Result<Vec<Lock>> {
    let mut d = Dec::new(b);
    if d.u8().map_err(|_| corrupt("a bad lock record"))? != V1 {
        return Err(corrupt("a lock record of an unknown version"));
    }
    d.seq(38, |d| {
        Ok(Lock {
            owner: Owner {
                session: d.u64()?,
                owner: d.u64()?,
            },
            flock: d.bool()?,
            write: d.bool()?,
            start: d.u64()?,
            end: d.u64()?,
            pid: d.u32()?,
        })
    })
    .map_err(|_| corrupt("a bad lock record"))
}

/// How many files' locks of a session one transaction lets go.
const DROP_BATCH: usize = 64;

impl<'s> Fs<'s> {
    async fn locks_in(&self, x: &Txn<'_>, ino: u64) -> Result<Vec<Lock>> {
        match x.get(&self.table, &locks(ino), LOCKS).await? {
            Some(v) => decode(&v),
            None => Ok(Vec::new()),
        }
    }

    /// Writes `ino`'s locks, and whether `sid` holds any of them.
    fn put_locks(&self, x: &mut Txn<'_>, sid: u64, ino: u64, l: &[Lock]) -> Result<()> {
        if l.is_empty() {
            x.delete(&self.table, &locks(ino), LOCKS)?;
        } else {
            x.put(&self.table, &locks(ino), LOCKS, &encode(l))?;
        }
        if l.iter().any(|l| l.owner.session == sid) {
            x.put(&self.table, &locked(sid, ino), LOCKS, &[])?;
        } else {
            x.delete(&self.table, &locked(sid, ino), LOCKS)?;
        }
        Ok(())
    }

    /// The lock `r` would conflict with on `ino`, if any (`F_GETLK`). Its
    /// process is told only to its own session: another host's is no
    /// process here.
    pub async fn test_lock(&self, sid: u64, ino: u64, r: &Request) -> Result<Option<Lock>> {
        let x = self.store.begin().await?;
        self.live_session(&x, sid, now_ms()).await?;
        let c = conflict(&self.locks_in(&x, ino).await?, r);
        Ok(c.map(|l| Lock {
            pid: if l.owner.session == sid { l.pid } else { 0 },
            ..l
        }))
    }

    /// Takes or lets go of a lock on `ino` for session `sid` (`F_SETLK`,
    /// `flock`): `EAGAIN` if another owner's conflicts. The file must
    /// exist; a lock outlives nothing but its file, its owner's unlock and
    /// its session.
    pub async fn set_lock(&self, sid: u64, ino: u64, r: &Request) -> Result<()> {
        if r.owner.session != sid || r.start > r.end {
            return Err(Errno::Inval.into());
        }
        self.run(async |x| {
            self.live_session(x, sid, now_ms()).await?;
            if x.get(&self.table, &inode(ino), ATTR).await?.is_none() {
                return Err(Errno::NoEnt.into());
            }
            let held = self.locks_in(x, ino).await?;
            if conflict(&held, r).is_some() {
                return Err(Errno::Again.into());
            }
            let now = apply(&held, r);
            if now != held {
                self.put_locks(x, sid, ino, &now)?;
            }
            Ok(())
        })
        .await
    }

    /// Lets go of every lock of `owner` on `ino` of the kind `flock` says:
    /// a process's `fcntl` locks at its close of the file, an open's
    /// `flock` lock at its release.
    pub async fn unlock_owner(&self, ino: u64, owner: Owner, flock: bool) -> Result<()> {
        self.run(async |x| {
            let held = self.locks_in(x, ino).await?;
            let now = drop_owner(&held, owner, flock);
            if now != held {
                self.put_locks(x, owner.session, ino, &now)?;
            }
            Ok(())
        })
        .await
    }

    /// The locks session `sid` holds, by file.
    pub async fn held_locks(&self, sid: u64) -> Result<Vec<(u64, Lock)>> {
        let x = self.store.begin().await?;
        let prefix = locked_by(sid);
        let mut from = prefix.clone();
        let mut out = Vec::new();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: &prefix,
                limit: 256,
            };
            let page = x.scan(&self.table, &scan).await?;
            for r in &page.rows {
                let ino = second(&r.row).ok_or_else(|| corrupt("a bad lock row"))?;
                for l in self.locks_in(&x, ino).await? {
                    if l.owner.session == sid {
                        out.push((ino, l));
                    }
                }
            }
            match page.more {
                Some(m) => from = m,
                None => return Ok(out),
            }
        }
    }

    /// Lets go of every lock of session `sid`, a batch of files per
    /// transaction: part of dropping an ended session.
    pub(crate) async fn drop_session_locks(&self, sid: u64) -> Result<()> {
        loop {
            let more = self
                .run(async |x| {
                    let prefix = locked_by(sid);
                    let scan = Scan {
                        from: &prefix,
                        to: None,
                        prefix: &prefix,
                        limit: DROP_BATCH,
                    };
                    let page = x.scan(&self.table, &scan).await?;
                    for r in &page.rows {
                        let ino = second(&r.row).ok_or_else(|| corrupt("a bad lock row"))?;
                        let held = self.locks_in(x, ino).await?;
                        self.put_locks(x, sid, ino, &drop_session(&held, sid))?;
                    }
                    Ok(!page.rows.is_empty())
                })
                .await?;
            if !more {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const S: u64 = 7;

    fn req(owner: u64, flock: bool, want: Want, start: u64, end: u64) -> Request {
        Request {
            owner: Owner {
                session: S + owner % 2,
                owner,
            },
            flock,
            want,
            start,
            end,
            pid: owner as u32,
        }
    }

    #[test]
    fn an_owners_locks_merge_and_split() {
        let a = |want, s, e| req(1, false, want, s, e);
        let l = apply(&[], &a(Want::Read, 0, 9));
        let l = apply(&l, &a(Want::Read, 10, 19));
        assert_eq!(l.len(), 1, "adjacent: one lock");
        assert_eq!((l[0].start, l[0].end), (0, 19));
        let l = apply(&l, &a(Want::Write, 5, 7));
        let spans: Vec<_> = l.iter().map(|l| (l.start, l.end, l.write)).collect();
        assert_eq!(spans, [(0, 4, false), (5, 7, true), (8, 19, false)]);
        let l = apply(&l, &a(Want::Unlock, 0, EOF));
        assert!(l.is_empty());
        // flock and fcntl don't see each other.
        let l = apply(&[], &req(1, true, Want::Write, 0, EOF));
        assert_eq!(conflict(&l, &req(2, false, Want::Write, 0, EOF)), None);
        assert!(conflict(&l, &req(2, true, Want::Read, 0, EOF)).is_some());
        assert_eq!(conflict(&l, &req(1, true, Want::Write, 0, EOF)), None);
        assert_eq!(decode(&encode(&l)).unwrap(), l);
    }

    /// The model: for each kind and byte (0..N, and N standing for all
    /// past it), the owners holding it and how.
    type Model = BTreeMap<(bool, u64), BTreeMap<Owner, bool>>;
    const N: u64 = 24;

    fn cell(b: u64) -> u64 {
        b.min(N)
    }

    fn model_conflict(m: &Model, r: &Request) -> bool {
        if r.want == Want::Unlock {
            return false;
        }
        (cell(r.start)..=cell(r.end)).any(|b| {
            m.get(&(r.flock, b)).is_some_and(|h| {
                h.iter()
                    .any(|(o, w)| *o != r.owner && (*w || r.want == Want::Write))
            })
        })
    }

    fn model_apply(m: &mut Model, r: &Request) {
        if r.flock {
            for h in m.iter_mut().filter(|((f, _), _)| *f).map(|(_, h)| h) {
                h.remove(&r.owner);
            }
        }
        for b in cell(r.start)..=cell(r.end) {
            let h = m.entry((r.flock, b)).or_default();
            match r.want {
                Want::Unlock => {
                    h.remove(&r.owner);
                }
                w => {
                    h.insert(r.owner, w == Want::Write);
                }
            }
        }
    }

    fn model_of(locks: &[Lock]) -> Model {
        let mut m = Model::new();
        for l in locks {
            for b in cell(l.start)..=cell(l.end) {
                let prev = m.entry((l.flock, b)).or_default().insert(l.owner, l.write);
                assert!(prev.is_none(), "an owner's locks overlap: {locks:?}");
            }
        }
        m.retain(|_, h| !h.is_empty());
        m
    }

    /// Random calls by three owners in two sessions against the model:
    /// the same conflicts, the same locks held, and each value normal.
    #[test]
    fn locks_match_a_model() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut rand = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for _ in 0..300 {
            let (mut locks, mut model) = (Vec::new(), Model::new());
            for _ in 0..60 {
                let flock = rand(4) == 0;
                let (start, end) = if flock {
                    (0, EOF)
                } else {
                    let s = rand(N);
                    let e = if rand(5) == 0 { EOF } else { s + rand(N - s) };
                    (s, e)
                };
                let want = [Want::Read, Want::Write, Want::Unlock][rand(3) as usize];
                let r = req(rand(3), flock, want, start, end);
                if rand(25) == 0 {
                    let s = rand(2) + S;
                    locks = drop_session(&locks, s);
                    for h in model.values_mut() {
                        h.retain(|o, _| o.session != s);
                    }
                    model.retain(|_, h| !h.is_empty());
                    continue;
                }
                let c = conflict(&locks, &r);
                assert_eq!(
                    c.is_some(),
                    model_conflict(&model, &r),
                    "{r:?} on {locks:?}"
                );
                if c.is_none() {
                    locks = apply(&locks, &r);
                    model_apply(&mut model, &r);
                    model.retain(|_, h| !h.is_empty());
                }
                assert_eq!(model_of(&locks), model, "after {r:?}");
                assert_eq!(normalize(locks.clone()), locks);
                assert_eq!(decode(&encode(&locks)).unwrap(), locks);
            }
        }
    }
}
