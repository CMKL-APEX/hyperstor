//! Flattening a clone (H3; 29-hsfs.md §32.7; D532–D535).
//!
//! A clone reads its files' data through its own branch, then its
//! parents' up to the epochs it was cloned at (D529). Flattening makes it
//! stand alone, live, in steps a metadata server takes, each safe to
//! repeat, recorded in the clone's table ([`FLATTENING`]):
//!
//! 1. **Copy.** For each file of the origin's snapshot, what its chunks
//!    show through the chain alone, as the snapshot's masks show it, is
//!    written into the clone's own branch under the epoch it was cloned
//!    at ([`Flattening::epoch`]), below every epoch the clone writes
//!    under: its own writes stay newer, and its masks hide the copies as
//!    they hid its parents' versions. The snapshot's masks are those of
//!    every view of the clone at or below that epoch, since a mask made
//!    since is newer. Nothing a mount does waits for it.
//! 2. **Drop the chain.** The clone's record loses its chain; mounts ask
//!    for it at each renewal and read their own branch alone from then.
//! 3. **Free.** The cut floor goes down past the copies, so a cut from
//!    then on reaches those no snapshot keeps; then the copies no reader
//!    shows (a file deleted or cut since) are dropped, and the others
//!    merged where every reader reads the newer version first, as a
//!    deleted snapshot's window would be ([`crate::snapdel`]).
//! 4. **Forget.** Once every mount had a renewal's time to learn the
//!    chain is gone, its origin forgets it: the snapshot it was made from,
//!    and the origin, may then be deleted.
//!
//! A clone with clones of its own isn't flattened: they read through its
//! parents too, so those must stay (D534).

use hyperstor_client::Client;
use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::Scan;
use hyperstor_kv::txn::Txn;
use std::rc::Rc;

use crate::attr::Attr;
use crate::data::FileData;
use crate::errno::{self, Errno, FsError, Result};
use crate::info::table_name;
use crate::session::now_ms;
use crate::{Fs, keys};

/// The row (and its column) of a flatten under way.
pub const FLATTENING: &[u8] = b"F";

/// Inodes read per page of the origin's snapshot.
const INODES_PER_PAGE: usize = 64;
/// Chunks copied at once.
const CHUNKS_AT_ONCE: usize = 32;

const V1: u8 = 1;

/// Where a flatten is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Copy,
    Free,
    Wait,
}

/// A flatten under way, as its row has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Flattening {
    /// The epoch the clone was made at: its parent's snapshot's, which
    /// the copies are written under.
    pub epoch: u64,
    pub step: Step,
    /// While copying, the next inode to copy.
    pub next: u64,
    /// Bytes copied so far.
    pub copied: u64,
    /// When it was asked for (Unix ms).
    pub marked_ms: u64,
    /// When the chain was found dropped (Unix ms), 0 before: mounts have
    /// a renewal's time from then to learn it.
    pub dropped_ms: u64,
    /// The metadata server doing it (its client instance), 0 for none,
    /// and until when it holds it.
    pub owner: u64,
    pub until_ms: u64,
}

impl Flattening {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1)
            .u64(self.epoch)
            .u8(match self.step {
                Step::Copy => 0,
                Step::Free => 1,
                Step::Wait => 2,
            })
            .u64(self.next)
            .u64(self.copied)
            .u64(self.marked_ms)
            .u64(self.dropped_ms)
            .u64(self.owner)
            .u64(self.until_ms);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Flattening> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(errno::corrupt("a flatten of an unknown version"));
        }
        let epoch = d.u64()?;
        let step = match d.u8()? {
            0 => Step::Copy,
            1 => Step::Free,
            2 => Step::Wait,
            _ => return Err(errno::corrupt("a flatten's unknown step")),
        };
        Ok(Flattening {
            epoch,
            step,
            next: d.u64()?,
            copied: d.u64()?,
            marked_ms: d.u64()?,
            dropped_ms: d.u64()?,
            owner: d.u64()?,
            until_ms: d.u64()?,
        })
    }
}

/// What asking for a flatten did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begun {
    /// Marked (or marked already): a metadata server does it.
    Started(Flattening),
    /// Flattened already.
    Done,
}

impl<'s> Fs<'s> {
    pub(crate) async fn flattening_in(&self, x: &Txn<'_>) -> Result<Option<Flattening>> {
        match x.get(&self.table, FLATTENING, FLATTENING).await? {
            Some(v) => Ok(Some(Flattening::decode(&v)?)),
            None => Ok(None),
        }
    }

    /// Its flatten under way, if one is.
    pub async fn flattening(&self) -> Result<Option<Flattening>> {
        let x = self.begin().await?;
        self.flattening_in(&x).await
    }

    /// Asks for it to be flattened (D532): marked, done by a metadata
    /// server. Asked again, the same. `EINVAL` if it isn't a clone,
    /// `EAGAIN` while its copy, or a snapshot's deletion, isn't done,
    /// `EBUSY` while it rolls back or has clones of its own (D534).
    pub async fn begin_flatten(&self) -> Result<Begun> {
        let Some(c) = &self.info.clone else {
            return Err(Errno::Inval.into());
        };
        if c.chain.is_empty() {
            return Ok(Begun::Done);
        }
        let epoch = c.chain[0].1;
        let now = now_ms();
        self.run(async |x| {
            let t = &self.table;
            if let Some(f) = self.flattening_in(x).await? {
                return Ok(Begun::Started(f));
            }
            if x.get(t, crate::clone::COPYING, crate::clone::COPYING)
                .await?
                .is_some()
                || self.deleting_in(x).await?.is_some()
            {
                return Err(Errno::Again.into());
            }
            if self.rolling_in(x).await?.is_some() || !self.clones_in(x).await?.is_empty() {
                return Err(Errno::Busy.into());
            }
            let f = Flattening {
                epoch,
                step: Step::Copy,
                next: 0,
                copied: 0,
                marked_ms: now,
                dropped_ms: 0,
                owner: 0,
                until_ms: 0,
            };
            x.put(t, FLATTENING, FLATTENING, &f.encode())?;
            Ok(Begun::Started(f))
        })
        .await
    }

    /// Takes its flatten for server `owner` until `until_ms`, unless
    /// another holds it past `now_ms`: what that server is to do, or None.
    pub async fn claim_flatten(
        &self,
        owner: u64,
        now_ms: u64,
        until_ms: u64,
    ) -> Result<Option<Flattening>> {
        self.run(async |x| {
            let Some(mut f) = self.flattening_in(x).await? else {
                return Ok(None);
            };
            if f.owner != owner && f.owner != 0 && f.until_ms > now_ms {
                return Ok(None);
            }
            f.owner = owner;
            f.until_ms = until_ms;
            x.put(&self.table, FLATTENING, FLATTENING, &f.encode())?;
            Ok(Some(f))
        })
        .await
    }

    /// Records `f` and holds it for `owner` for `hold_ms` more: false if
    /// another server took it over, or it ended.
    async fn note_flatten(&self, f: &mut Flattening, owner: u64, hold_ms: u64) -> Result<bool> {
        let now = now_ms();
        f.owner = owner;
        f.until_ms = now + hold_ms;
        self.run(async |x| {
            let Some(cur) = self.flattening_in(x).await? else {
                return Ok(false);
            };
            if cur.owner != owner && cur.until_ms > now {
                return Ok(false);
            }
            x.put(&self.table, FLATTENING, FLATTENING, &f.encode())?;
            Ok(true)
        })
        .await
    }

    /// Does its flatten's next steps through `c`, for server `owner`,
    /// holding it `hold_ms` at a time, and `renew` asked before each file
    /// (for the server's own capabilities, D520). Mounts are given
    /// `wait_ms`, a renewal's time, to learn the chain is gone before its
    /// origin forgets it. Whether it ended; false if another server holds
    /// it, or it waits for that time, or for a rollback's skipped
    /// versions to go: asked again later, it goes on.
    pub async fn flatten(
        &self,
        c: &Rc<Client>,
        owner: u64,
        hold_ms: u64,
        wait_ms: u64,
        who: &str,
        mut renew: impl AsyncFnMut(),
    ) -> Result<bool> {
        let now = now_ms();
        let Some(mut f) = self.claim_flatten(owner, now, now + hold_ms).await? else {
            return Ok(false);
        };
        let Some(co) = self.info.clone.clone() else {
            return Err(Errno::Inval.into());
        };
        // Kept while it records the clone: a clone keeps its snapshot.
        let Some(origin) = Fs::open(self.store, co.origin).await? else {
            return Err(Errno::NoEnt.into());
        };
        let Some(snap) = origin.snapshot(&co.snapshot).await? else {
            return Err(Errno::NoEnt.into());
        };
        let listed = origin.at_snapshot(&snap);
        if f.step == Step::Copy {
            if !self
                .copy_all(c, &listed, &mut f, owner, hold_ms, &mut renew)
                .await?
            {
                return Ok(false);
            }
            f.step = Step::Free;
            if !self.note_flatten(&mut f, owner, hold_ms).await? {
                return Ok(false);
            }
        }
        if f.step == Step::Free {
            // Its record without the chain: as stored, not as this
            // server's copy of it may still have it.
            let name = table_name(self.info.id);
            let Some(t) = self.store.table(&name).await? else {
                return Err(Errno::NoEnt.into());
            };
            let mut info = crate::FsInfo::decode(&t.info)?;
            if !info.flattened() {
                let was = info.encode();
                if let Some(c) = info.clone.as_mut() {
                    c.chain.clear();
                }
                self.store
                    .set_table_info(&name, &was, &info.encode())
                    .await?;
                f.dropped_ms = 0;
            }
            if f.dropped_ms == 0 {
                f.dropped_ms = now_ms();
                if !self.note_flatten(&mut f, owner, hold_ms).await? {
                    return Ok(false);
                }
            }
            // Cuts from now on reach the copies no snapshot keeps, so a
            // file cut or deleted while they are freed leaves none.
            self.lower_cut_floor().await?;
            // Not while versions a rollback skips are left (D523): a
            // merge could go into one about to be dropped.
            if self.skipped_left().await? {
                return Ok(false);
            }
            let go_on = async || {
                renew().await;
                let mut g = f.clone();
                self.note_flatten(&mut g, owner, hold_ms).await
            };
            if !crate::snapdel::free_listed(self, &listed, c, f.epoch, None, who, go_on).await? {
                return Ok(false);
            }
            f.step = Step::Wait;
            if !self.note_flatten(&mut f, owner, hold_ms).await? {
                return Ok(false);
            }
        }
        if now_ms() < f.dropped_ms + wait_ms {
            return Ok(false);
        }
        origin.forget_clone(self.info.id).await?;
        self.run(async |x| {
            if self.flattening_in(x).await?.is_some() {
                x.delete(&self.table, FLATTENING, FLATTENING)?;
            }
            Ok(())
        })
        .await?;
        Ok(true)
    }

    /// Step 1: copies each file of the origin's snapshot `listed` from
    /// `f.next` on, noting how far it got after each page. False if
    /// another server took it over.
    async fn copy_all(
        &self,
        c: &Rc<Client>,
        listed: &Fs<'_>,
        f: &mut Flattening,
        owner: u64,
        hold_ms: u64,
        renew: &mut impl AsyncFnMut(),
    ) -> Result<bool> {
        let x = listed.begin().await?;
        loop {
            let from = keys::inode(f.next);
            let scan = Scan {
                from: &from,
                to: None,
                prefix: b"i",
                limit: INODES_PER_PAGE,
            };
            let page = x.scan(&listed.table, &scan).await?;
            let mut last = None;
            for r in &page.rows {
                let Some(ino) = r
                    .row
                    .get(1..9)
                    .map(|b| u64::from_be_bytes(b.try_into().unwrap()))
                else {
                    continue;
                };
                last = Some(ino);
                let Some((_, v)) = r.columns.iter().find(|(c, _)| c == keys::ATTR) else {
                    continue;
                };
                let a = Attr::decode(v)?;
                if a.layout.is_none() || a.mark == 0 {
                    continue;
                }
                renew().await;
                f.copied += self.copy_file(c, ino, &a, f.epoch).await?;
            }
            match (page.more, last) {
                (Some(_), Some(ino)) => f.next = ino + 1,
                _ => return Ok(true),
            }
            if !self.note_flatten(f, owner, hold_ms).await? {
                return Ok(false);
            }
        }
    }

    /// Copies file `ino`, `a` its attributes in the origin's snapshot,
    /// into the clone's own branch under `epoch`. Bytes written.
    async fn copy_file(&self, c: &Rc<Client>, ino: u64, a: &Attr, epoch: u64) -> Result<u64> {
        let Some(layout) = a.layout else {
            return Ok(0);
        };
        let Some(data) = FileData::of(&self.info, ino, &layout) else {
            return Ok(0);
        };
        let hidden: Rc<[crate::attr::Hidden]> = a.hidden.clone().into();
        let chunks = a.mark.div_ceil(data.chunk_size());
        let mut copied = 0;
        let mut next = 0;
        while next < chunks {
            let batch: Vec<_> = (next..(next + CHUNKS_AT_ONCE as u64).min(chunks))
                .map(|chunk| {
                    let (c, hidden) = (c.clone(), hidden.clone());
                    hyperstor_reactor::spawn(async move {
                        data.copy_through(&c, chunk, &hidden, epoch).await
                    })
                })
                .collect();
            for b in batch {
                copied += b.await.map_err(|e| {
                    eprintln!("hyperstor-fsmeta: flattening: copying file {ino}: {e}");
                    FsError::from(Errno::Io)
                })?;
            }
            next += CHUNKS_AT_ONCE as u64;
        }
        Ok(copied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let mut f = Flattening {
            epoch: 7,
            step: Step::Copy,
            next: 12,
            copied: 1 << 30,
            marked_ms: 5,
            dropped_ms: 0,
            owner: 9,
            until_ms: 11,
        };
        for s in [Step::Copy, Step::Free, Step::Wait] {
            f.step = s;
            assert_eq!(Flattening::decode(&f.encode()).unwrap(), f);
        }
        let mut b = f.encode();
        b[9] = 3;
        assert!(Flattening::decode(&b).is_err());
    }
}
