//! Filesystem snapshots (H3; 29-hsfs.md §32.7; D366, D508, D510).
//!
//! A snapshot is a kv timestamp for the metadata and an epoch for the
//! chunks. File chunks are written under the filesystem's head epoch
//! (D508); a snapshot is taken in three steps, each safe to repeat:
//!
//! 1. it is noted as pending in the head row, with the epoch it opens;
//! 2. that epoch becomes the lineage's write floor in the map, held by
//!    every storage node ([`Client::fs_floor`]): writes under older
//!    epochs are refused from then on;
//! 3. one transaction ends it: the snapshot's row with its timestamp and
//!    the closed epoch, and the new head epoch.
//!
//! A write refused by the floor asks the metadata server for the head
//! epoch ([`Fs::settle_snapshot`]), which finishes a pending snapshot
//! first, so one left by a server that stopped doesn't keep writers out.
//!
//! A filesystem and its children are snapshotted together (`-r`, D539;
//! [`Fs::take_snapshots`]): each is noted pending in one transaction,
//! with the group's ids; every floor is set; then one transaction ends
//! them all, so they share a timestamp. A writer refused by one floor
//! settles the whole group, so it waits until every floor holds: a write
//! acknowledged after the snapshot of one is in none of them.
//!
//! The head epoch is kept in [`HEAD_COPIES`] rows as well: a cut reads
//! and locks the one for its inode ([`Fs::cut_epoch`]), so it conflicts
//! with a snapshot ending (which writes them all) and not with other
//! cuts but one time in [`HEAD_COPIES`].
//!
//! A snapshot is deleted in steps too (D519–D522): marked first
//! ([`Fs::delete_snapshot`]), which hides it from lists and mounts at
//! once; then a metadata server's sweep frees the chunk versions only it
//! kept ([`crate::snapdel`]), removes its row, lowers the cut floor if it
//! was the newest, releases its hold, and removes the mark. A server
//! that stops part way leaves the mark for the next sweep.
//!
//! The cut floor ([`CUT_FLOOR`]) is the oldest epoch a cut may remove
//! versions from: the head epoch while the newest snapshot is kept, one
//! past the newest kept snapshot's epoch once a newer one is deleted, so
//! a truncate or a reclaim then removes data no snapshot keeps.

use hyperstor_client::Client;
use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::Scan;
use hyperstor_kv::txn::Txn;

use crate::Fs;
use crate::errno::{self, Errno, FsError, Result};
use crate::session::now_ms;

/// The head row (and its column): the head epoch and a pending snapshot.
pub const HEAD: &[u8] = b"E";
/// Copies of the head epoch, one row each: `h` and a byte.
pub const HEAD_COPY: &[u8] = b"h";
/// How many copies of the head epoch there are.
pub const HEAD_COPIES: u64 = 64;
/// Snapshots' rows begin with this, then the name; their column.
pub const SNAPSHOT: &[u8] = b"S";
/// The row (and its column) of the snapshot being deleted, if one is.
pub const DELETING: &[u8] = b"D";
/// The row (and its column) of the cut floor: the head epoch it was set
/// under and the floor, which holds only while that is still the head.
pub const CUT_FLOOR: &[u8] = b"K";
/// The longest snapshot name, in bytes.
pub const NAME_MAX: usize = 255;

const V1: u8 = 1;
/// With a group: written only for a snapshot taken with children.
const V2: u8 = 2;

/// A filesystem's head: the epoch its files are written under, and a
/// snapshot being taken, if one is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Head {
    pub epoch: u64,
    /// A snapshot's name and when it was asked for (Unix ms): it closes
    /// `epoch` and opens `epoch + 1`.
    pub pending: Option<(Vec<u8>, u64)>,
    /// The filesystems the pending snapshot is taken with (D539), this
    /// one among them, in order; empty for one taken alone.
    pub group: Vec<u128>,
}

impl Head {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        let grouped = self.pending.is_some() && !self.group.is_empty();
        e.u8(if grouped { V2 } else { V1 }).u64(self.epoch);
        match &self.pending {
            Some((name, at)) => e.bool(true).bytes(name).u64(*at),
            None => e.bool(false),
        };
        if grouped {
            e.seq(&self.group, |e, id| {
                e.u128(*id);
            });
        }
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Head> {
        let mut d = Dec::new(b);
        let v = d.u8()?;
        if v != V1 && v != V2 {
            return Err(errno::corrupt("a filesystem head of an unknown version"));
        }
        let epoch = d.u64()?;
        let pending = match d.bool()? {
            true => Some((d.bytes()?.to_vec(), d.u64()?)),
            false => None,
        };
        let group = match v {
            V2 => d.seq(16, |d| d.u128())?,
            _ => Vec::new(),
        };
        Ok(Head {
            epoch,
            pending,
            group,
        })
    }
}

/// A snapshot: its name, the epoch it closed (its chunks are the versions
/// up to it), the kv timestamp its metadata is read at, and when it was
/// taken (Unix ms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub name: Vec<u8>,
    pub epoch: u64,
    pub ts: u64,
    pub created_ms: u64,
}

impl Snapshot {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1)
            .bytes(&self.name)
            .u64(self.epoch)
            .u64(self.ts)
            .u64(self.created_ms);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Snapshot> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(errno::corrupt("a snapshot of an unknown version"));
        }
        Ok(Snapshot {
            name: d.bytes()?.to_vec(),
            epoch: d.u64()?,
            ts: d.u64()?,
            created_ms: d.u64()?,
        })
    }
}

/// A snapshot being deleted: its record, when it was deleted (Unix ms),
/// and the server freeing its data and until when, which another takes
/// over after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deleting {
    pub snapshot: Snapshot,
    pub marked_ms: u64,
    pub owner: u64,
    pub until_ms: u64,
}

impl Deleting {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1)
            .bytes(&self.snapshot.encode())
            .u64(self.marked_ms)
            .u64(self.owner)
            .u64(self.until_ms);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Deleting> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(errno::corrupt("a snapshot deletion of an unknown version"));
        }
        Ok(Deleting {
            snapshot: Snapshot::decode(d.bytes()?)?,
            marked_ms: d.u64()?,
            owner: d.u64()?,
            until_ms: d.u64()?,
        })
    }
}

/// The cut floor's value: the head epoch it holds under, then the floor.
fn encode_floor(head: u64, floor: u64) -> Vec<u8> {
    let mut v = head.to_be_bytes().to_vec();
    v.extend_from_slice(&floor.to_be_bytes());
    v
}

/// The cut floor `v` holds while the head epoch is `head`; none once the
/// head has moved on (a snapshot taken since keeps every epoch below).
fn floor_under(v: &[u8], head: u64) -> Result<Option<u64>> {
    let (h, f) = v
        .split_at_checked(8)
        .filter(|(_, f)| f.len() == 8)
        .ok_or_else(|| errno::corrupt("a bad cut floor"))?;
    let h = u64::from_be_bytes(h.try_into().expect("8 bytes"));
    let f = u64::from_be_bytes(f.try_into().expect("8 bytes"));
    Ok((h == head).then_some(f.min(head)))
}

/// Whether `name` may name a snapshot: 1 to [`NAME_MAX`] bytes, no `/`,
/// `@` or NUL, and not `.` or `..`.
pub fn valid_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name.len() <= NAME_MAX
        && !name.iter().any(|b| matches!(b, b'/' | b'@' | 0))
        && name != b"."
        && name != b".."
}

pub(crate) fn snapshot_row(name: &[u8]) -> Vec<u8> {
    let mut k = SNAPSHOT.to_vec();
    k.extend_from_slice(name);
    k
}

pub(crate) fn head_copy(ino: u64) -> Vec<u8> {
    let mut k = HEAD_COPY.to_vec();
    k.push((ino % HEAD_COPIES) as u8);
    k
}

fn epoch_of(v: Option<Vec<u8>>) -> Result<u64> {
    match v {
        None => Ok(0),
        Some(v) => Ok(u64::from_be_bytes(
            v.as_slice()
                .try_into()
                .map_err(|_| errno::corrupt("a bad head epoch"))?,
        )),
    }
}

impl<'s> Fs<'s> {
    pub(crate) async fn head_in(&self, x: &Txn<'_>) -> Result<Head> {
        match x.get(&self.table, HEAD, HEAD).await? {
            Some(v) => Head::decode(&v),
            None => Ok(Head::default()),
        }
    }

    /// The head: its epoch and a pending snapshot.
    pub async fn head(&self) -> Result<Head> {
        let x = self.begin().await?;
        self.head_in(&x).await
    }

    /// The epoch a cut of `ino` removes versions from as it commits
    /// (D508, D521): the head epoch, read from its copy and locked, so a
    /// snapshot that ends meanwhile conflicts with the cut, which then
    /// reads the new one; or the cut floor, lower, while it holds.
    pub(crate) async fn cut_epoch(&self, x: &mut Txn<'_>, ino: u64) -> Result<u64> {
        let row = head_copy(ino);
        let e = epoch_of(x.get(&self.table, &row, HEAD_COPY).await?)?;
        x.lock(&self.table, &row, HEAD_COPY)?;
        Ok(self.floor_in(x, e).await?.unwrap_or(e))
    }

    async fn floor_in(&self, x: &Txn<'_>, head: u64) -> Result<Option<u64>> {
        match x.get(&self.table, CUT_FLOOR, CUT_FLOOR).await? {
            Some(v) => floor_under(&v, head),
            None => Ok(None),
        }
    }

    /// The epoch a cut committing now would remove versions from: the
    /// head's, or the cut floor while it holds (D521). Only a snapshot's
    /// deletion lowers it, and one deletion runs at a time.
    pub async fn cut_floor(&self) -> Result<u64> {
        let x = self.begin().await?;
        let head = self.head_in(&x).await?.epoch;
        Ok(self.floor_in(&x, head).await?.unwrap_or(head))
    }

    pub(crate) async fn deleting_in(&self, x: &Txn<'_>) -> Result<Option<Deleting>> {
        match x.get(&self.table, DELETING, DELETING).await? {
            Some(v) => Ok(Some(Deleting::decode(&v)?)),
            None => Ok(None),
        }
    }

    /// The snapshot being deleted, if one is.
    pub async fn deleting(&self) -> Result<Option<Deleting>> {
        let x = self.begin().await?;
        self.deleting_in(&x).await
    }

    /// Deletes snapshot `name` (D519): marked, and gone from lists and
    /// mounts once this returns; a metadata server's sweep frees its data
    /// ([`crate::snapdel`]). The same name being deleted already is
    /// answered again (a retry). `ENOENT` for no snapshot of that name,
    /// `EAGAIN` while another is being deleted or the filesystem is being
    /// flattened (D532), `EBUSY` while a rollback
    /// runs or clones read through it ([`Self::clones`], D528).
    pub async fn delete_snapshot(&self, name: &[u8]) -> Result<Snapshot> {
        let now_ms = now_ms();
        self.run(async |x| {
            let t = &self.table;
            let deleting = self.deleting_in(x).await?;
            if let Some(d) = &deleting
                && d.snapshot.name == name
            {
                return Ok(d.snapshot.clone());
            }
            if self.rolling_in(x).await?.is_some() {
                return Err(Errno::Busy.into());
            }
            let Some(v) = x.get(t, &snapshot_row(name), SNAPSHOT).await? else {
                return Err(Errno::NoEnt.into());
            };
            // One at a time, and not while a flatten frees its copies
            // the same way (D532).
            if deleting.is_some() || self.flattening_in(x).await?.is_some() {
                return Err(Errno::Again.into());
            }
            // Read through by clones (D528): they go first.
            if self.clones_in(x).await?.iter().any(|c| c.snapshot == name) {
                return Err(Errno::Busy.into());
            }
            let s = Snapshot::decode(&v)?;
            let d = Deleting {
                snapshot: s.clone(),
                marked_ms: now_ms,
                owner: 0,
                until_ms: 0,
            };
            x.put(t, DELETING, DELETING, &d.encode())?;
            Ok(s)
        })
        .await
    }

    /// Takes the snapshot being deleted for server `owner` until
    /// `until_ms`, unless another holds it past `now_ms`: what that
    /// server is to finish, or None.
    pub async fn claim_deletion(
        &self,
        owner: u64,
        now_ms: u64,
        until_ms: u64,
    ) -> Result<Option<Deleting>> {
        self.run(async |x| {
            let Some(mut d) = self.deleting_in(x).await? else {
                return Ok(None);
            };
            if d.owner != owner && d.owner != 0 && d.until_ms > now_ms {
                return Ok(None);
            }
            d.owner = owner;
            d.until_ms = until_ms;
            x.put(&self.table, DELETING, DELETING, &d.encode())?;
            Ok(Some(d))
        })
        .await
    }

    /// Whether the row of snapshot `s` is still there: its data not yet
    /// all freed ([`Self::end_deletion`] removes it).
    pub async fn deletion_pending(&self, s: &Snapshot) -> Result<bool> {
        let x = self.begin().await?;
        Ok(
            match x.get(&self.table, &snapshot_row(&s.name), SNAPSHOT).await? {
                Some(v) => Snapshot::decode(&v)?.epoch == s.epoch,
                None => false,
            },
        )
    }

    /// Ends deleting snapshot `s`, once its data is freed (D520, D521):
    /// its row goes, the cut floor drops to one past the newest snapshot
    /// left if that is below the head, its hold is released, and the
    /// mark goes. Safe to repeat.
    pub async fn end_deletion(&self, s: &Snapshot) -> Result<()> {
        self.run(async |x| {
            let t = &self.table;
            let row = snapshot_row(&s.name);
            if let Some(v) = x.get(t, &row, SNAPSHOT).await?
                && Snapshot::decode(&v)?.epoch == s.epoch
            {
                x.delete(t, &row, SNAPSHOT)?;
            }
            let head = self.head_in(x).await?.epoch;
            let newest = self
                .snapshot_rows(x)
                .await?
                .into_iter()
                .filter(|o| o.epoch != s.epoch)
                .map(|o| o.epoch + 1)
                .max()
                .unwrap_or(0);
            // Every snapshot left is below `newest`: a floor there or
            // lower keeps them all.
            if newest < head {
                x.put(t, CUT_FLOOR, CUT_FLOOR, &encode_floor(head, newest))?;
            } else if x.get(t, CUT_FLOOR, CUT_FLOOR).await?.is_some() {
                x.delete(t, CUT_FLOOR, CUT_FLOOR)?;
            }
            Ok(())
        })
        .await?;
        self.release(s).await?;
        self.run(async |x| {
            if self
                .deleting_in(x)
                .await?
                .is_some_and(|d| d.snapshot.epoch == s.epoch)
            {
                x.delete(&self.table, DELETING, DELETING)?;
            }
            Ok(())
        })
        .await
    }

    /// Lowers the cut floor to one past its newest snapshot, or to 0
    /// with none, if that is below it: once a flattened clone's copies
    /// are freed (D532), a cut then reaches those no snapshot keeps.
    pub(crate) async fn lower_cut_floor(&self) -> Result<()> {
        self.run(async |x| {
            let t = &self.table;
            let head = self.head_in(x).await?.epoch;
            let now = self.floor_in(x, head).await?.unwrap_or(head);
            let newest = self
                .snapshot_rows(x)
                .await?
                .into_iter()
                .map(|o| o.epoch + 1)
                .max()
                .unwrap_or(0);
            if newest < now {
                x.put(t, CUT_FLOOR, CUT_FLOOR, &encode_floor(head, newest))?;
            }
            Ok(())
        })
        .await
    }

    /// The head epoch as `x` reads it from `ino`'s copy, unlocked: a new
    /// inode's [`crate::Attr::born`], which may be older than the head
    /// it commits under, never newer.
    pub(crate) async fn born_epoch(&self, x: &Txn<'_>, ino: u64) -> Result<u64> {
        epoch_of(x.get(&self.table, &head_copy(ino), HEAD_COPY).await?)
    }

    /// Step 1: notes snapshot `name` as pending; the epoch it opens, the
    /// write floor to set. The same name pending already is taken again
    /// (a retry); `EEXIST` for a snapshot of that name, `EAGAIN` while
    /// another is pending, `EINVAL` for a name [`valid_name`] refuses.
    pub async fn begin_snapshot(&self, name: &[u8]) -> Result<u64> {
        if !valid_name(name) {
            return Err(Errno::Inval.into());
        }
        let at = now_ms();
        self.run(async |x| {
            let t = &self.table;
            // Not while a rollback runs (D523): it moves the head itself.
            if self.rolling_in(x).await?.is_some() {
                return Err(Errno::Busy.into());
            }
            let mut head = self.head_in(x).await?;
            match &head.pending {
                Some((n, _)) if n == name => return Ok(head.epoch + 1),
                Some(_) => return Err(Errno::Again.into()),
                None => {}
            }
            if x.get(t, &snapshot_row(name), SNAPSHOT).await?.is_some() {
                return Err(Errno::Exist.into());
            }
            head.pending = Some((name.to_vec(), at));
            x.put(t, HEAD, HEAD, &head.encode())?;
            Ok(head.epoch + 1)
        })
        .await
    }

    /// Step 3: ends the pending snapshot, once its floor is held: its row,
    /// at this transaction's timestamp and the epoch it closed, and the
    /// new head epoch in the head and every copy. None if none is
    /// pending.
    pub async fn finish_snapshot(&self) -> Result<Option<Snapshot>> {
        self.run(async |x| self.finish_in(x, None).await).await
    }

    /// Ends the pending snapshot in `x`, if one is and, given `group`, it
    /// is that group's.
    async fn finish_in(&self, x: &mut Txn<'_>, group: Option<&[u128]>) -> Result<Option<Snapshot>> {
        let t = &self.table;
        let mut head = self.head_in(x).await?;
        if group.is_some_and(|g| g != head.group.as_slice()) {
            return Ok(None);
        }
        let Some((name, at)) = head.pending.take() else {
            return Ok(None);
        };
        head.group.clear();
        let s = Snapshot {
            name,
            epoch: head.epoch,
            ts: x.start(),
            created_ms: at,
        };
        // Held before the snapshot exists, so its metadata's versions
        // stay (D513); a retry moves the hold to its own start.
        self.hold(&s).await?;
        head.epoch += 1;
        x.put(t, &snapshot_row(&s.name), SNAPSHOT, &s.encode())?;
        x.put(t, HEAD, HEAD, &head.encode())?;
        for k in 0..HEAD_COPIES {
            x.put(t, &head_copy(k), HEAD_COPY, &head.epoch.to_be_bytes())?;
        }
        Ok(Some(s))
    }

    /// Takes snapshot `name` of every filesystem of `all` together (D539),
    /// at one timestamp and crash-consistent across them: noted pending
    /// in one transaction with the group's ids, every floor set, then
    /// ended in one transaction. Errors as [`Self::begin_snapshot`], for
    /// any of them; none is taken then. One alone is taken as
    /// [`Self::take_snapshot`].
    pub async fn take_snapshots(c: &Client, all: &[Fs<'s>], name: &[u8]) -> Result<Vec<Snapshot>> {
        let Some(first) = all.first() else {
            return Ok(Vec::new());
        };
        if all.len() == 1 {
            return Ok(vec![first.take_snapshot(c, name).await?]);
        }
        let epochs = Self::begin_snapshots(all, name).await?;
        for (fs, epoch) in all.iter().zip(epochs) {
            fs.floor(c, epoch).await?;
        }
        let group: Vec<u128> = all.iter().map(|f| f.info.id).collect();
        Self::finish_group(all, &group).await?;
        let mut out = Vec::new();
        for fs in all {
            // Another server may have ended them first (a writer asked).
            out.push(fs.snapshot(name).await?.ok_or(FsError::from(Errno::Io))?);
        }
        Ok(out)
    }

    /// Step 1 for a group (D539): notes snapshot `name` pending in each of
    /// `all`, with their ids, in one transaction; the epochs each opens.
    /// Taken again by a retry; errors as [`Self::begin_snapshot`] for any
    /// of them, and then none is noted.
    pub async fn begin_snapshots(all: &[Fs<'s>], name: &[u8]) -> Result<Vec<u64>> {
        let Some(first) = all.first() else {
            return Ok(Vec::new());
        };
        if !valid_name(name) {
            return Err(Errno::Inval.into());
        }
        let group: Vec<u128> = all.iter().map(|f| f.info.id).collect();
        let at = now_ms();
        first
            .run(async |x| {
                let mut epochs = Vec::new();
                for fs in all {
                    let t = &fs.table;
                    if fs.rolling_in(x).await?.is_some() {
                        return Err(Errno::Busy.into());
                    }
                    let mut head = fs.head_in(x).await?;
                    match &head.pending {
                        Some((n, _)) if n == name && head.group == group => {
                            epochs.push(head.epoch + 1);
                            continue;
                        }
                        Some(_) => return Err(Errno::Again.into()),
                        None => {}
                    }
                    if x.get(t, &snapshot_row(name), SNAPSHOT).await?.is_some() {
                        return Err(Errno::Exist.into());
                    }
                    head.pending = Some((name.to_vec(), at));
                    head.group = group.clone();
                    x.put(t, HEAD, HEAD, &head.encode())?;
                    epochs.push(head.epoch + 1);
                }
                Ok(epochs)
            })
            .await
    }

    /// Ends `group`'s pending snapshot in each of `all` that has it, in
    /// one transaction.
    async fn finish_group(all: &[Fs<'s>], group: &[u128]) -> Result<()> {
        let Some(first) = all.first() else {
            return Ok(());
        };
        first
            .run(async |x| {
                for fs in all {
                    fs.finish_in(x, Some(group)).await?;
                }
                Ok(())
            })
            .await
    }

    /// Takes snapshot `name` (D508): pending, its floor held by every
    /// storage node through `c`, then ended. Errors as
    /// [`Self::begin_snapshot`]; `EIO` if the floor can't be set.
    pub async fn take_snapshot(&self, c: &Client, name: &[u8]) -> Result<Snapshot> {
        let epoch = self.begin_snapshot(name).await?;
        self.floor(c, epoch).await?;
        if let Some(s) = self.finish_snapshot().await?
            && s.name == name
        {
            return Ok(s);
        }
        // Another server ended it first (a writer asked for the head).
        self.snapshot(name).await?.ok_or(Errno::Io.into())
    }

    /// The head, once a pending snapshot is ended: what a writer refused
    /// by the floor asks for. Ends one a server left part way. `EBUSY`
    /// while a rollback runs (D523): its writers wait for it.
    pub async fn settle_snapshot(&self, c: &Client) -> Result<Head> {
        if self.rolling().await?.is_some() {
            return Err(Errno::Busy.into());
        }
        let head = self.head().await?;
        if head.pending.is_none() {
            return Ok(head);
        }
        if head.group.is_empty() {
            self.floor(c, head.epoch + 1).await?;
            self.finish_snapshot().await?;
            return self.head().await;
        }
        // Taken with others (D539): ended with them, once every floor
        // holds, so a write refused here waits for the whole group.
        let mut all = Vec::new();
        for &id in &head.group {
            if let Some(fs) = Fs::open(self.store, id).await? {
                let h = fs.head().await?;
                if h.pending.is_some() && h.group == head.group {
                    fs.floor(c, h.epoch + 1).await?;
                }
                all.push(fs);
            }
        }
        Self::finish_group(&all, &head.group).await?;
        self.head().await
    }

    /// Holds snapshot `s`'s timestamp at the map service (D513), named by
    /// the filesystem and the epoch. A map service from before holds
    /// collects nothing: nothing to hold.
    async fn hold(&self, s: &Snapshot) -> Result<()> {
        self.set_hold(s, s.ts).await
    }

    /// Releases snapshot `s`'s hold (D520): its metadata's versions may
    /// be collected from then on.
    async fn release(&self, s: &Snapshot) -> Result<()> {
        self.set_hold(s, 0).await
    }

    async fn set_hold(&self, s: &Snapshot, ts: u64) -> Result<()> {
        let name = format!("fs/{:032x}/{}", self.info.id, s.epoch);
        match self.store.client().kv_hold(&name, ts).await {
            Ok(_) => Ok(()),
            Err(hyperstor_client::ClientError::Server {
                code: hyperstor_proto::Code::Invalid,
                ..
            }) => Ok(()),
            Err(e) => {
                eprintln!(
                    "hyperstor-fsmeta: filesystem {:032x}: hold for snapshot {}: {e}",
                    self.info.id, s.epoch
                );
                Err(Errno::Io.into())
            }
        }
    }

    pub(crate) async fn floor(&self, c: &Client, epoch: u64) -> Result<()> {
        c.fs_floor(self.info.lineage, self.info.branch(), epoch)
            .await
            .map_err(|e| {
                eprintln!(
                    "hyperstor-fsmeta: filesystem {:032x}: write floor {epoch}: {e}",
                    self.info.id
                );
                Errno::Io.into()
            })
    }

    /// Snapshot `name`, if there is one and it isn't being deleted.
    pub async fn snapshot(&self, name: &[u8]) -> Result<Option<Snapshot>> {
        let x = self.begin().await?;
        let Some(v) = x.get(&self.table, &snapshot_row(name), SNAPSHOT).await? else {
            return Ok(None);
        };
        let s = Snapshot::decode(&v)?;
        let gone = self
            .deleting_in(&x)
            .await?
            .is_some_and(|d| d.snapshot.epoch == s.epoch);
        Ok((!gone).then_some(s))
    }

    /// Snapshot `epoch`, by its epoch: what a request to a snapshot's view
    /// names (D510).
    pub async fn snapshot_at(&self, epoch: u64) -> Result<Option<Snapshot>> {
        Ok(self
            .snapshots()
            .await?
            .into_iter()
            .find(|s| s.epoch == epoch))
    }

    /// Every snapshot but one being deleted, oldest first.
    pub async fn snapshots(&self) -> Result<Vec<Snapshot>> {
        let x = self.begin().await?;
        let mut out = self.snapshot_rows(&x).await?;
        if let Some(d) = self.deleting_in(&x).await? {
            out.retain(|s| s.epoch != d.snapshot.epoch);
        }
        Ok(out)
    }

    /// Every snapshot's row, one being deleted too, oldest first.
    pub(crate) async fn snapshot_rows(&self, x: &Txn<'_>) -> Result<Vec<Snapshot>> {
        let mut out = Vec::new();
        let mut from = SNAPSHOT.to_vec();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: SNAPSHOT,
                limit: 256,
            };
            let page = x.scan(&self.table, &scan).await?;
            for r in &page.rows {
                if let Some((_, v)) = r.columns.iter().find(|(c, _)| c == SNAPSHOT) {
                    out.push(Snapshot::decode(v)?);
                }
            }
            match page.more {
                Some(m) => from = m,
                None => break,
            }
        }
        // Rows go by name; snapshots by epoch.
        out.sort_by_key(|s| s.epoch);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip_and_names_are_checked() {
        for h in [
            Head::default(),
            Head {
                epoch: 7,
                pending: Some((b"daily".to_vec(), 99)),
                group: Vec::new(),
            },
            Head {
                epoch: 8,
                pending: Some((b"daily".to_vec(), 99)),
                group: vec![1, 2, 3],
            },
        ] {
            assert_eq!(Head::decode(&h.encode()).unwrap(), h);
        }
        let s = Snapshot {
            name: b"before-upgrade".to_vec(),
            epoch: 3,
            ts: 1 << 50,
            created_ms: 1_700_000_000_000,
        };
        assert_eq!(Snapshot::decode(&s.encode()).unwrap(), s);
        let d = Deleting {
            snapshot: s.clone(),
            marked_ms: 5,
            owner: 0xabc,
            until_ms: 6,
        };
        assert_eq!(Deleting::decode(&d.encode()).unwrap(), d);
        // The floor holds only under the head it was set for, never above.
        let f = encode_floor(9, 4);
        assert_eq!(floor_under(&f, 9).unwrap(), Some(4));
        assert_eq!(floor_under(&f, 10).unwrap(), None);
        assert_eq!(floor_under(&encode_floor(3, 7), 3).unwrap(), Some(3));
        assert!(floor_under(&[0; 9], 0).is_err());
        assert!(Head::decode(&[2]).is_err());
        assert!(Head::decode(&[3]).is_err());
        // Alone, a pending snapshot is written as before.
        let alone = Head {
            epoch: 7,
            pending: Some((b"daily".to_vec(), 99)),
            group: Vec::new(),
        };
        assert_eq!(alone.encode()[0], V1);
        for ok in [&b"a"[..], b"2026-12-16.daily", &[b'x'; NAME_MAX]] {
            assert!(valid_name(ok));
        }
        for bad in [
            &b""[..],
            b".",
            b"..",
            b"a/b",
            b"fs@s",
            b"a\0b",
            &[b'x'; NAME_MAX + 1],
        ] {
            assert!(!valid_name(bad));
        }
        assert_eq!(head_copy(65), vec![b'h', 1]);
    }
}
