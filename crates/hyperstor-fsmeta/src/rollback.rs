//! Rolling a filesystem back to its newest snapshot, live (H3; 29-hsfs.md
//! §32.7; D511, D523–D526).
//!
//! Mounts stay. A rollback is marked first ([`Fs::begin_rollback`]); a
//! metadata server's task then takes it in steps, each safe to repeat by
//! another server that takes the work over:
//!
//! 1. A new head epoch, one past the head, becomes the lineage's write
//!    floor in the map, held by every storage node: writes under older
//!    epochs are refused from then on, and so are reads that carry an
//!    older head (D526). Mounts refused ask for the head, and wait
//!    (`EBUSY`) while the rollback runs.
//! 2. One transaction moves the head to that epoch and records the
//!    epochs written since the snapshot as skipped ([`SKIPPED`]): reads
//!    leave them out from then on, as a volume's do after a reset (D106).
//! 3. Every inode, in order, is rewritten to its state at the snapshot's
//!    timestamp in a transaction of its own, then its directory's entries
//!    page by page. A restored inode carries the rollback's tag
//!    ([`crate::Attr::rolled`]): every operation reads the attributes of
//!    each inode it changes in its own transaction, so one that read them
//!    before conflicts with the rewrite, and one that reads them after
//!    waits for the rollback to end (D524). Inodes made since the
//!    snapshot go. Passes repeat until one finds no inode left untagged:
//!    one made meanwhile, under a directory not yet rewritten.
//! 4. The mark goes: tagged inodes are free again, and the head is
//!    answered.
//!
//! Then the chunk versions under the skipped epochs are dropped, for
//! every file that had data when it was rewritten ([`GONE`] rows), and
//! the skipped epochs are forgotten.
//!
//! Sessions, open files, locks, snapshots and the inode counter are not
//! rolled back: inode numbers are never handed out twice, so an open file
//! whose inode is gone answers `ESTALE`, and none is made again.

use hyperstor_client::{Client, ClientError};
use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::Scan;
use hyperstor_kv::txn::Txn;
use std::rc::Rc;

use crate::Fs;
use crate::attr::{Attr, Layout};
use crate::data::FileData;
use crate::errno::{self, Errno, Result};
use crate::keys::{self, ATTR, CUT, ORPHAN};
use crate::session::now_ms;
use crate::snapshot::{CUT_FLOOR, HEAD, HEAD_COPIES, HEAD_COPY, Snapshot, head_copy, snapshot_row};

/// The row (and its column) of the rollback running, if one is.
pub const ROLLING: &[u8] = b"R";
/// The row (and its column) of the epochs reads skip: written since the
/// snapshot a rollback went back to, until their versions are dropped.
pub const SKIPPED: &[u8] = b"J";
/// Rows of files whose versions under skipped epochs are still to drop:
/// `g` and the inode; the column is the same byte.
pub const GONE: &[u8] = b"g";

/// Inodes (and entries) read at a time.
const PAGE: usize = 64;
/// File chunks freed at once.
const CHUNKS_AT_ONCE: usize = 32;

const V1: u8 = 1;

/// A rollback: the snapshot it goes back to, the head epoch it leaves and
/// the one it makes (its tag), when it was asked for (Unix ms), the server
/// doing it and until when, how far it got, and where its rewrite is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rolling {
    pub snapshot: Snapshot,
    pub from: u64,
    pub head: u64,
    pub marked_ms: u64,
    pub owner: u64,
    pub until_ms: u64,
    /// [`MARKED`], [`REWRITING`] or [`SWEEPING`].
    pub phase: u8,
    /// The next inode the first pass rewrites.
    pub cursor: u64,
}

/// Marked: the floor may not be held yet, the head not moved.
pub const MARKED: u8 = 0;
/// The head moved; the first pass rewrites inodes from the cursor on.
pub const REWRITING: u8 = 1;
/// Every inode rewritten once; passes look for those made meanwhile.
pub const SWEEPING: u8 = 2;

impl Rolling {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1)
            .bytes(&self.snapshot.encode())
            .u64(self.from)
            .u64(self.head)
            .u64(self.marked_ms)
            .u64(self.owner)
            .u64(self.until_ms)
            .u8(self.phase)
            .u64(self.cursor);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Rolling> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(errno::corrupt("a rollback of an unknown version"));
        }
        Ok(Rolling {
            snapshot: Snapshot::decode(d.bytes()?)?,
            from: d.u64()?,
            head: d.u64()?,
            marked_ms: d.u64()?,
            owner: d.u64()?,
            until_ms: d.u64()?,
            phase: d.u8()?,
            cursor: d.u64()?,
        })
    }
}

/// Skipped epochs: ranges, both ends included, sorted and apart.
pub fn encode_skipped(s: &[(u64, u64)]) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(V1).u32(s.len() as u32);
    for (lo, hi) in s {
        e.u64(*lo).u64(*hi);
    }
    e.into_vec()
}

pub fn decode_skipped(b: &[u8]) -> Result<Vec<(u64, u64)>> {
    let mut d = Dec::new(b);
    if d.u8()? != V1 {
        return Err(errno::corrupt("skipped epochs of an unknown version"));
    }
    let n = d.u32()?;
    let mut out = Vec::with_capacity(n.min(1024) as usize);
    for _ in 0..n {
        out.push((d.u64()?, d.u64()?));
    }
    Ok(out)
}

/// `s` with `(lo, hi)` added: sorted, and ranges that meet or overlap
/// made one.
pub fn add_skipped(s: &[(u64, u64)], lo: u64, hi: u64) -> Vec<(u64, u64)> {
    let mut all: Vec<(u64, u64)> = s.to_vec();
    if lo <= hi {
        all.push((lo, hi));
    }
    all.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(all.len());
    for (lo, hi) in all {
        match out.last_mut() {
            Some(last) if lo <= last.1.saturating_add(1) => last.1 = last.1.max(hi),
            _ => out.push((lo, hi)),
        }
    }
    out
}

/// The layers a read of one branch's epochs `[oldest, upto]` goes
/// through, newest first, `skipped` left out (D106).
pub fn layers(branch: u32, oldest: u64, upto: u64, skipped: &[(u64, u64)]) -> Vec<(u32, u64, u64)> {
    let mut out = Vec::new();
    let mut hi = Some(upto);
    for &(lo, top) in skipped.iter().rev() {
        let Some(h) = hi else { break };
        if top < h {
            let from = (top + 1).max(oldest);
            if from <= h {
                out.push((branch, from, h));
            }
        }
        if lo <= h {
            hi = lo.checked_sub(1);
        }
    }
    if let Some(h) = hi
        && h >= oldest
    {
        out.push((branch, oldest, h));
    }
    out
}

/// A file whose versions under skipped epochs are to drop: its layout
/// and high-water mark when it was rewritten.
fn encode_gone(l: &Layout, mark: u64) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(V1).u32(l.pool).u32(l.chunk).u32(l.stripe).u64(mark);
    e.into_vec()
}

fn decode_gone(b: &[u8]) -> Result<(Layout, u64)> {
    let mut d = Dec::new(b);
    if d.u8()? != V1 {
        return Err(errno::corrupt("a file to free of an unknown version"));
    }
    Ok((
        Layout {
            pool: d.u32()?,
            chunk: d.u32()?,
            stripe: d.u32()?,
        },
        d.u64()?,
    ))
}

fn gone_row(ino: u64) -> Vec<u8> {
    let mut k = GONE.to_vec();
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

fn ino_of(row: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(row.get(1..9)?.try_into().ok()?))
}

/// The data version a restored inode takes (D524): newer than any its
/// files' fences hold, since data versions grow by one per cut from 0, or
/// from an earlier rollback's, and the head only grows.
pub fn restored_version(head: u64) -> u64 {
    head << 32
}

/// What [`Fs::begin_rollback`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begun {
    /// Marked (or already running): mounts pause until it ends.
    Started(Rolling),
    /// The snapshot isn't the newest: these are newer, to delete first.
    Newer(Vec<Vec<u8>>),
}

fn lost(what: &str) -> impl Fn(ClientError) -> crate::FsError + '_ {
    move |e| {
        eprintln!("hyperstor-fsmeta: rolling back: {what}: {e}");
        Errno::Io.into()
    }
}

impl<'s> Fs<'s> {
    pub(crate) async fn rolling_in(&self, x: &Txn<'_>) -> Result<Option<Rolling>> {
        match x.get(&self.table, ROLLING, ROLLING).await? {
            Some(v) => Ok(Some(Rolling::decode(&v)?)),
            None => Ok(None),
        }
    }

    /// The rollback running, if one is.
    pub async fn rolling(&self) -> Result<Option<Rolling>> {
        let x = self.begin().await?;
        self.rolling_in(&x).await
    }

    /// `EBUSY` while the rollback tagged `tag` runs; otherwise kept as
    /// ended, so later inodes it tagged are free without a look.
    pub(crate) async fn rollback_ended(&self, x: &Txn<'_>, tag: u64) -> Result<()> {
        if tag <= self.rolled.get() {
            return Ok(());
        }
        if self.rolling_in(x).await?.is_some_and(|r| r.head == tag) {
            return Err(Errno::Busy.into());
        }
        self.rolled.set(self.rolled.get().max(tag));
        Ok(())
    }

    pub(crate) async fn skipped_in(&self, x: &Txn<'_>) -> Result<Vec<(u64, u64)>> {
        match x.get(&self.table, SKIPPED, SKIPPED).await? {
            Some(v) => decode_skipped(&v),
            None => Ok(Vec::new()),
        }
    }

    /// The epochs reads skip (D106): written since a snapshot a rollback
    /// went back to, their versions not all dropped yet.
    pub async fn skipped(&self) -> Result<Vec<(u64, u64)>> {
        let x = self.begin().await?;
        self.skipped_in(&x).await
    }

    /// Rolls the filesystem back to snapshot `name` (D511): marked, and
    /// mounts pause once a metadata server takes it, until it ends
    /// ([`Self::rolling`] none). The same rollback running already is
    /// answered again (a retry). `ENOENT` for no snapshot of that name,
    /// `EAGAIN` while another rollback runs, a snapshot is pending or one
    /// is being deleted; [`Begun::Newer`] if it isn't the newest.
    pub async fn begin_rollback(&self, name: &[u8]) -> Result<Begun> {
        let now_ms = now_ms();
        self.run(async |x| {
            let t = &self.table;
            if let Some(r) = self.rolling_in(x).await? {
                if r.snapshot.name == name {
                    return Ok(Begun::Started(r));
                }
                return Err(Errno::Again.into());
            }
            let Some(v) = x
                .get(t, &snapshot_row(name), crate::snapshot::SNAPSHOT)
                .await?
            else {
                return Err(Errno::NoEnt.into());
            };
            let s = Snapshot::decode(&v)?;
            if let Some(d) = self.deleting_in(x).await? {
                if d.snapshot.epoch == s.epoch {
                    return Err(Errno::NoEnt.into());
                }
                return Err(Errno::Again.into());
            }
            let head = self.head_in(x).await?;
            if head.pending.is_some() {
                return Err(Errno::Again.into());
            }
            let newer: Vec<Vec<u8>> = self
                .snapshot_rows(x)
                .await?
                .into_iter()
                .filter(|o| o.epoch > s.epoch)
                .map(|o| o.name)
                .collect();
            if !newer.is_empty() {
                return Ok(Begun::Newer(newer));
            }
            let r = Rolling {
                snapshot: s,
                from: head.epoch,
                head: head.epoch + 1,
                marked_ms: now_ms,
                owner: 0,
                until_ms: 0,
                phase: MARKED,
                cursor: 0,
            };
            x.put(t, ROLLING, ROLLING, &r.encode())?;
            Ok(Begun::Started(r))
        })
        .await
    }

    /// Takes the rollback running for server `owner` until `until_ms`,
    /// unless another holds it past `now_ms`: what that server is to do,
    /// or None.
    pub async fn claim_rollback(
        &self,
        owner: u64,
        now_ms: u64,
        until_ms: u64,
    ) -> Result<Option<Rolling>> {
        self.run(async |x| {
            let Some(mut r) = self.rolling_in(x).await? else {
                return Ok(None);
            };
            if r.owner != owner && r.owner != 0 && r.until_ms > now_ms {
                return Ok(None);
            }
            r.owner = owner;
            r.until_ms = until_ms;
            x.put(&self.table, ROLLING, ROLLING, &r.encode())?;
            Ok(Some(r))
        })
        .await
    }

    /// Records how far rollback `r` got, and holds it for `owner` until
    /// `until_ms`: false if another server took it over (or it ended).
    async fn note_rollback(&self, r: &Rolling, owner: u64, until_ms: u64) -> Result<bool> {
        let now = now_ms();
        self.run(async |x| {
            let Some(mut cur) = self.rolling_in(x).await? else {
                return Ok(false);
            };
            if cur.head != r.head || (cur.owner != owner && cur.until_ms > now) {
                return Ok(false);
            }
            cur.owner = owner;
            cur.until_ms = until_ms;
            cur.phase = r.phase;
            cur.cursor = r.cursor;
            x.put(&self.table, ROLLING, ROLLING, &cur.encode())?;
            Ok(true)
        })
        .await
    }

    /// Does rollback `r`, claimed for server `owner`, from where it got
    /// to, through `c` for the floor; `hold_ms` is how long each step
    /// holds the claim. Whether it ended: false if another server took it
    /// over.
    pub async fn roll_back(
        &self,
        c: &Client,
        r: Rolling,
        owner: u64,
        hold_ms: u64,
    ) -> Result<bool> {
        let mut r = r;
        if r.phase == MARKED {
            self.floor(c, r.head).await?;
            r = self.move_head(&r).await?;
        }
        let snap = self.store.begin_at(r.snapshot.ts);
        while r.phase == REWRITING {
            let (inos, next) = self.next_inodes(&snap, r.cursor).await?;
            for ino in inos {
                self.restore(&r, &snap, ino).await?;
            }
            match next {
                Some(n) => r.cursor = n,
                None => r.phase = SWEEPING,
            }
            if !self.note_rollback(&r, owner, now_ms() + hold_ms).await? {
                return Ok(false);
            }
        }
        // Inodes made meanwhile under directories not yet rewritten:
        // gone, until a pass finds none.
        loop {
            let mut found = 0;
            let mut from = keys::inode(0);
            loop {
                let x = self.begin().await?;
                let page = x
                    .scan(
                        &self.table,
                        &Scan {
                            from: &from,
                            to: None,
                            prefix: b"i",
                            limit: PAGE,
                        },
                    )
                    .await?;
                for row in &page.rows {
                    let (Some(ino), Some((_, v))) = (
                        ino_of(&row.row),
                        row.columns.iter().find(|(c, _)| c == ATTR),
                    ) else {
                        continue;
                    };
                    if Attr::decode(v)?.rolled != r.head {
                        self.restore(&r, &snap, ino).await?;
                        found += 1;
                    }
                }
                if !self.note_rollback(&r, owner, now_ms() + hold_ms).await? {
                    return Ok(false);
                }
                match page.more {
                    Some(m) => from = m,
                    None => break,
                }
            }
            if found == 0 {
                break;
            }
        }
        self.end_rollback(&r).await?;
        Ok(true)
    }

    /// Step 2: the head moves to `r`'s epoch, in the head and every copy,
    /// and the epochs since the snapshot are skipped; the cut floor, set
    /// under the old head, goes.
    async fn move_head(&self, r: &Rolling) -> Result<Rolling> {
        self.run(async |x| {
            let t = &self.table;
            let Some(mut cur) = self.rolling_in(x).await? else {
                return Err(errno::corrupt("a rollback that vanished"));
            };
            if cur.head != r.head || cur.phase != MARKED {
                return Ok(cur);
            }
            let mut head = self.head_in(x).await?;
            if head.epoch != cur.from || head.pending.is_some() {
                return Err(errno::corrupt("a head that moved under a rollback"));
            }
            head.epoch = cur.head;
            x.put(t, HEAD, HEAD, &head.encode())?;
            for k in 0..HEAD_COPIES {
                x.put(t, &head_copy(k), HEAD_COPY, &head.epoch.to_be_bytes())?;
            }
            if x.get(t, CUT_FLOOR, CUT_FLOOR).await?.is_some() {
                x.delete(t, CUT_FLOOR, CUT_FLOOR)?;
            }
            let skipped = add_skipped(&self.skipped_in(x).await?, cur.snapshot.epoch + 1, cur.from);
            x.put(t, SKIPPED, SKIPPED, &encode_skipped(&skipped))?;
            cur.phase = REWRITING;
            cur.cursor = 0;
            x.put(t, ROLLING, ROLLING, &cur.encode())?;
            Ok(cur)
        })
        .await
    }

    /// The next inodes from `cursor` that are now or were at the snapshot
    /// (read through `snap`), in order, and where the next page starts.
    async fn next_inodes(&self, snap: &Txn<'_>, cursor: u64) -> Result<(Vec<u64>, Option<u64>)> {
        let from = keys::inode(cursor);
        let scan = Scan {
            from: &from,
            to: None,
            prefix: b"i",
            limit: PAGE,
        };
        let x = self.begin().await?;
        let now = x.scan(&self.table, &scan).await?;
        let then = snap.scan(&self.table, &scan).await?;
        let inos = |p: &hyperstor_kv::Page| -> Vec<u64> {
            p.rows.iter().filter_map(|r| ino_of(&r.row)).collect()
        };
        let (a, b) = (inos(&now), inos(&then));
        // Each side is complete up to its last row, if it has more.
        let bound = [(&now, &a), (&then, &b)]
            .iter()
            .filter(|(p, _)| p.more.is_some())
            .filter_map(|(_, v)| v.last().copied())
            .min();
        let mut all: Vec<u64> = a
            .into_iter()
            .chain(b)
            .filter(|i| bound.is_none_or(|b| *i <= b))
            .collect();
        all.sort_unstable();
        all.dedup();
        Ok((all, bound.map(|b| b + 1)))
    }

    /// Rewrites inode `ino` as snapshot `snap` has it, tagged with `r`:
    /// its attributes, extended attributes, pending cut and orphan rows,
    /// then its entries if a directory; or removes it, made since. A file
    /// that had data is noted to free. Done already, it does the entries
    /// only.
    async fn restore(&self, r: &Rolling, snap: &Txn<'_>, ino: u64) -> Result<()> {
        let t = &self.table;
        let row = keys::inode(ino);
        let then = snap.row(t, &row).await?;
        let then_attr = match then.iter().find(|(c, _)| c == ATTR) {
            Some((_, v)) => Some(Attr::decode(v)?),
            None => None,
        };
        let then_cut = snap.get(t, &keys::cut(ino), CUT).await?;
        let then_orphan = snap.get(t, &keys::orphan(ino), ORPHAN).await?;
        self.run(async |x| {
            let now = x.row(t, &row).await?;
            let now_attr = match now.iter().find(|(c, _)| c == ATTR) {
                Some((_, v)) => Some(Attr::decode(v)?),
                None => None,
            };
            if now_attr.as_ref().is_some_and(|a| a.rolled == r.head) {
                return Ok(());
            }
            if let Some(a) = &now_attr
                && let Some(l) = &a.layout
                && a.mark > 0
            {
                let g = gone_row(ino);
                let mark = match x.get(t, &g, GONE).await? {
                    Some(v) => decode_gone(&v)?.1.max(a.mark),
                    None => a.mark,
                };
                x.put(t, &g, GONE, &encode_gone(l, mark))?;
            }
            for (col, v) in &now {
                if col != ATTR && !then.iter().any(|(c, w)| c == col && w == v) {
                    x.delete(t, &row, col)?;
                }
            }
            if let Some(a) = &then_attr {
                let mut a = a.clone();
                a.data_version = restored_version(r.head);
                if let Some((_, from)) = a.cut {
                    a.cut = Some((a.data_version, from));
                }
                a.rolled = r.head;
                x.put(t, &row, ATTR, &a.encode())?;
                for (col, v) in &then {
                    if col != ATTR && !now.iter().any(|(c, w)| c == col && w == v) {
                        x.put(t, &row, col, v)?;
                    }
                }
            } else if now_attr.is_some() {
                x.delete(t, &row, ATTR)?;
            }
            // Back, or gone (D557).
            self.count_files(
                x,
                i64::from(then_attr.is_some()) - i64::from(now_attr.is_some()),
            )?;
            for (k, col, was) in [
                (keys::cut(ino), CUT, &then_cut),
                (keys::orphan(ino), ORPHAN, &then_orphan),
            ] {
                let is = x.get(t, &k, col).await?;
                match was {
                    Some(v) if is.as_ref() != Some(v) => x.put(t, &k, col, v)?,
                    None if is.is_some() => x.delete(t, &k, col)?,
                    _ => {}
                }
            }
            Ok(())
        })
        .await?;
        self.restore_entries(snap, ino).await
    }

    /// Rewrites directory `ino`'s entries as `snap` has them, a page at a
    /// time: its inode is tagged (or gone), so nothing else changes them.
    async fn restore_entries(&self, snap: &Txn<'_>, ino: u64) -> Result<()> {
        let t = &self.table;
        let prefix = keys::entries(ino);
        let mut from = prefix.clone();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: &prefix,
                limit: PAGE,
            };
            let then = snap.scan(t, &scan).await?;
            let next = self
                .run(async |x| {
                    let now = x.scan(t, &scan).await?;
                    let bound = [&now, &then]
                        .iter()
                        .filter(|p| p.more.is_some())
                        .filter_map(|p| p.rows.last().map(|r| r.row.clone()))
                        .min();
                    let within = |k: &Vec<u8>| bound.as_ref().is_none_or(|b| k <= b);
                    let entry = |p: &hyperstor_kv::Page, k: &Vec<u8>| {
                        p.rows
                            .iter()
                            .find(|r| &r.row == k)
                            .and_then(|r| r.columns.iter().find(|(c, _)| c == keys::ENTRY))
                            .map(|(_, v)| v.clone())
                    };
                    for r in now.rows.iter().filter(|r| within(&r.row)) {
                        if entry(&then, &r.row).is_none() {
                            for (c, _) in &r.columns {
                                x.delete(t, &r.row, c)?;
                            }
                        }
                    }
                    for r in then.rows.iter().filter(|r| within(&r.row)) {
                        let want = entry(&then, &r.row);
                        if let Some(v) = &want
                            && entry(&now, &r.row).as_ref() != Some(v)
                        {
                            x.put(t, &r.row, keys::ENTRY, v)?;
                        }
                    }
                    Ok(bound.map(|mut b| {
                        b.push(0);
                        b
                    }))
                })
                .await?;
            match next {
                Some(n) => from = n,
                None => return Ok(()),
            }
        }
    }

    /// Step 4: the mark goes, and with it the pause.
    async fn end_rollback(&self, r: &Rolling) -> Result<()> {
        self.run(async |x| {
            if self.rolling_in(x).await?.is_some_and(|c| c.head == r.head) {
                x.delete(&self.table, ROLLING, ROLLING)?;
            }
            Ok(())
        })
        .await?;
        self.rolled.set(self.rolled.get().max(r.head));
        Ok(())
    }

    /// Drops the versions under skipped epochs of every file noted, then
    /// forgets the skipped epochs once none is left and no rollback runs.
    /// Through `c`, shown a capability for the filesystem's chunks where
    /// pools require them. Whether the epochs were forgotten. Safe to run
    /// again, and side by side.
    pub async fn free_skipped(&self, c: &Rc<Client>) -> Result<bool> {
        let t = &self.table;
        let skipped = self.skipped().await?;
        if skipped.is_empty() {
            return Ok(true);
        }
        let mut from = GONE.to_vec();
        loop {
            let x = self.begin().await?;
            let page = x
                .scan(
                    t,
                    &Scan {
                        from: &from,
                        to: None,
                        prefix: GONE,
                        limit: PAGE,
                    },
                )
                .await?;
            for row in &page.rows {
                let (Some(ino), Some((_, v))) = (
                    ino_of(&row.row),
                    row.columns.iter().find(|(c, _)| c == GONE),
                ) else {
                    continue;
                };
                let (layout, mark) = decode_gone(v)?;
                if let Some(data) = FileData::of(&self.info, ino, &layout) {
                    self.drop_skipped(c, data, mark, &skipped).await?;
                }
                // Kept if a rollback since added epochs or raised its mark.
                self.run(async |x| {
                    if self.skipped_in(x).await? == skipped
                        && x.get(t, &row.row, GONE).await?.as_ref() == Some(v)
                    {
                        x.delete(t, &row.row, GONE)?;
                    }
                    Ok(())
                })
                .await?;
            }
            match page.more {
                Some(m) => from = m,
                None => break,
            }
        }
        self.run(async |x| {
            let left = x
                .scan(
                    t,
                    &Scan {
                        from: GONE,
                        to: None,
                        prefix: GONE,
                        limit: 1,
                    },
                )
                .await?;
            if !left.rows.is_empty() || self.rolling_in(x).await?.is_some() {
                return Ok(false);
            }
            if x.get(t, SKIPPED, SKIPPED).await?.is_some() {
                x.delete(t, SKIPPED, SKIPPED)?;
            }
            Ok(true)
        })
        .await
    }

    /// Drops file `data`'s versions under `skipped` in its chunks below
    /// `mark`.
    async fn drop_skipped(
        &self,
        c: &Rc<Client>,
        data: FileData,
        mark: u64,
        skipped: &[(u64, u64)],
    ) -> Result<()> {
        let chunks = mark.div_ceil(data.chunk_size());
        let skipped: Rc<[(u64, u64)]> = skipped.into();
        let mut next = 0;
        while next < chunks {
            let batch: Vec<_> = (next..(next + CHUNKS_AT_ONCE as u64).min(chunks))
                .map(|chunk| {
                    let (c, skipped) = (c.clone(), skipped.clone());
                    hyperstor_reactor::spawn(async move {
                        let name = data.chunk_name(chunk);
                        for (lo, hi) in skipped.iter() {
                            c.drop_file_versions(data.pool, &name, *lo, *hi)
                                .await
                                .map_err(lost("dropping versions"))?;
                        }
                        Ok::<_, crate::FsError>(())
                    })
                })
                .collect();
            for b in batch {
                b.await?;
            }
            next += CHUNKS_AT_ONCE as u64;
        }
        Ok(())
    }

    /// Whether any file's skipped versions are still to drop.
    pub async fn skipped_left(&self) -> Result<bool> {
        Ok(!self.skipped().await?.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let r = Rolling {
            snapshot: Snapshot {
                name: b"monday".to_vec(),
                epoch: 4,
                ts: 99,
                created_ms: 7,
            },
            from: 5,
            head: 6,
            marked_ms: 8,
            owner: 9,
            until_ms: 10,
            phase: REWRITING,
            cursor: 42,
        };
        assert_eq!(Rolling::decode(&r.encode()).unwrap(), r);
        let s = vec![(2, 3), (7, 7)];
        assert_eq!(decode_skipped(&encode_skipped(&s)).unwrap(), s);
        let l = Layout {
            pool: 3,
            chunk: 1 << 20,
            stripe: 4,
        };
        assert_eq!(
            decode_gone(&encode_gone(&l, 5 << 36)).unwrap(),
            (l, 5 << 36)
        );
        assert!(Rolling::decode(&[2]).is_err());
    }

    /// Skipped ranges stay sorted, and ranges that meet merge.
    #[test]
    fn skipped_epochs_merge() {
        assert_eq!(add_skipped(&[], 3, 4), vec![(3, 4)]);
        assert_eq!(add_skipped(&[(3, 4)], 5, 6), vec![(3, 6)]);
        assert_eq!(add_skipped(&[(3, 4)], 3, 7), vec![(3, 7)]);
        assert_eq!(add_skipped(&[(8, 9)], 3, 4), vec![(3, 4), (8, 9)]);
        assert_eq!(add_skipped(&[(3, 4), (8, 9)], 5, 7), vec![(3, 9)]);
        assert_eq!(add_skipped(&[(3, 4)], 6, 5), vec![(3, 4)]);
    }

    /// Reads leave skipped epochs out, newest layer first, and keep to
    /// `[oldest, upto]`.
    #[test]
    fn layers_leave_skipped_epochs_out() {
        assert_eq!(layers(0, 0, u64::MAX, &[]), vec![(0, 0, u64::MAX)]);
        assert_eq!(
            layers(0, 0, u64::MAX, &[(3, 4)]),
            vec![(0, 5, u64::MAX), (0, 0, 2)]
        );
        assert_eq!(
            layers(0, 2, u64::MAX, &[(3, 4), (7, 8)]),
            vec![(0, 9, u64::MAX), (0, 5, 6), (0, 2, 2)]
        );
        // The oldest shown is inside a skipped range, or past it.
        assert_eq!(layers(0, 4, u64::MAX, &[(3, 4)]), vec![(0, 5, u64::MAX)]);
        assert_eq!(layers(0, 6, u64::MAX, &[(3, 4)]), vec![(0, 6, u64::MAX)]);
        // A snapshot's read, up to its epoch.
        assert_eq!(layers(0, 0, 9, &[(3, 4)]), vec![(0, 5, 9), (0, 0, 2)]);
        assert_eq!(layers(0, 0, 2, &[(3, 4)]), vec![(0, 0, 2)]);
        assert_eq!(layers(0, 0, 3, &[(3, 4)]), vec![(0, 0, 2)]);
        // From epoch 0, a range from 0 leaves nothing below.
        assert_eq!(layers(0, 0, 9, &[(0, 4)]), vec![(0, 5, 9)]);
        // Every epoch shown is skipped: no layer.
        assert_eq!(layers(0, 3, 4, &[(3, 4)]), Vec::<(u32, u64, u64)>::new());
    }
}
