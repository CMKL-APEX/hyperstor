//! hsfs metadata (29-hsfs.md §32.4, 00-filesystem.md F1–F12): a
//! filesystem's inodes and directory entries in one transactional table
//! of `hyperstor-kv` (32-kv-transactions.md §35), and the POSIX
//! operations on them.
//!
//! Each operation is one transaction, retried from its start when it
//! conflicts with another. Every change to a directory's entries also
//! rewrites the directory's inode (its times, and its link count for
//! subdirectories; D471). Two transactions that change one directory so
//! conflict, which is what keeps `rmdir` from removing a directory that
//! another client is creating in, under snapshot isolation. A rename that
//! moves a directory locks every ancestor of its target it reads (D425),
//! so two renames can't make a cycle between them.
//!
//! Clients' sessions and the files they have open are rows of the same
//! table ([`session`](mod@session)); the metadata server (`hyperstor-fsmeta`, H2b)
//! renews and ends them, blocklists the clients of those that end, and
//! issues capabilities.

pub mod attr;
pub mod client;
pub mod clone;
pub mod data;
pub mod errno;
pub mod file;
pub mod flatten;
pub mod idmap;
pub mod info;
pub mod keys;
pub mod lock;
pub mod perm;
pub mod rollback;
pub mod server;
pub mod session;
pub mod snapdel;
pub mod snapshot;
pub mod wire;

pub use attr::{Attr, Kind, Layout, S_ISGID, S_ISUID, S_ISVTX, Time};
pub use errno::{Errno, FsError, Result};
pub use info::{FsInfo, table_id, table_name};
pub use perm::Creds;
pub use session::{Session, Written, now_ms};

use attr::{MODE_BITS, decode_entry, encode_entry};
use hyperstor_client::Client;
use hyperstor_kv::txn::{MAX_VALUE, StopAfter, Txn};
use hyperstor_kv::{KvError, Scan, Store, Table};
use hyperstor_reactor::time::sleep;
use keys::*;
use perm::{R, W, X, allowed, check, may_remove};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

/// The root directory's inode.
pub const ROOT: u64 = 1;
/// Inode numbers taken from the counter at a time (F3).
const BLOCK: u64 = 1024;
/// The longest name, in bytes.
pub const NAME_MAX: usize = 255;
/// The longest symlink target, in bytes.
pub const TARGET_MAX: usize = 4095;
pub const XATTR_NAME_MAX: usize = 255;
/// The largest extended attribute: a transactional value's limit (D429).
pub const XATTR_SIZE_MAX: usize = MAX_VALUE;
/// Attempts at an operation that keeps conflicting before giving up.
const ATTEMPTS: u32 = 500;
/// Steps up from a directory to the root before its parents are taken
/// for a loop, which a sound table never has.
const DEPTH_MAX: usize = 1 << 16;

/// How a rename treats its target.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RenameFlags {
    /// Fail with `EEXIST` if the target exists (`RENAME_NOREPLACE`).
    pub no_replace: bool,
    /// Swap source and target, which both exist (`RENAME_EXCHANGE`).
    pub exchange: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetTime {
    Now,
    At(Time),
}

/// What a `setattr` changes; `None` leaves it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetAttr {
    pub mode: Option<u16>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<SetTime>,
    pub mtime: Option<SetTime>,
}

/// How `setxattr` treats an attribute that exists, or doesn't.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XattrSet {
    Either,
    /// Fail with `EEXIST` if it exists.
    Create,
    /// Fail with `ENODATA` if it doesn't.
    Replace,
}

/// An entry `readdir` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub name: Vec<u8>,
    pub ino: u64,
    pub kind: Kind,
    /// Where the next read continues after this entry.
    pub cursor: Vec<u8>,
}

/// A filesystem: its table and its block of inode numbers.
pub struct Fs<'s> {
    store: &'s Store,
    table: Table,
    info: FsInfo,
    /// The next inode number to hand out, and the end of its block.
    ids: Cell<(u64, u64)>,
    /// Where the next commit stops short, for tests of D473.
    stop: Cell<Option<StopAfter>>,
    /// The commit timestamp it reads at, for a snapshot's view (D510):
    /// its transactions read only and refuse to write. `None` for the
    /// filesystem as it is.
    at: Option<u64>,
    /// The newest rollback this server knows has ended (D523): an inode
    /// tagged by it or an older one is free, a newer tag is looked up.
    rolled: Cell<u64>,
}

/// The inodes one attempt at an operation read and changed: each read
/// once, written at the end, so two names for one inode can't make two
/// versions of it.
#[derive(Default)]
struct Work {
    attrs: BTreeMap<u64, Option<Attr>>,
    dirty: BTreeSet<u64>,
    /// Whether each inode read was there when first read: one set
    /// without being read is new.
    was: BTreeMap<u64, bool>,
}

impl Work {
    async fn get(&mut self, fs: &Fs<'_>, x: &Txn<'_>, ino: u64) -> Result<Attr> {
        if let Some(a) = self.attrs.get(&ino) {
            return a.clone().ok_or(Errno::NoEnt.into());
        }
        let a = fs.attr_in(x, ino).await?;
        self.attrs.insert(ino, a.clone());
        self.was.insert(ino, a.is_some());
        a.ok_or(Errno::NoEnt.into())
    }

    async fn dir(&mut self, fs: &Fs<'_>, x: &Txn<'_>, ino: u64) -> Result<Attr> {
        let a = self.get(fs, x, ino).await?;
        match a.kind {
            Kind::Dir => Ok(a),
            _ => Err(Errno::NotDir.into()),
        }
    }

    fn set(&mut self, ino: u64, a: Attr) {
        self.attrs.insert(ino, Some(a));
        self.dirty.insert(ino);
    }

    async fn update(
        &mut self,
        fs: &Fs<'_>,
        x: &Txn<'_>,
        ino: u64,
        f: impl FnOnce(&mut Attr),
    ) -> Result<Attr> {
        let mut a = self.get(fs, x, ino).await?;
        f(&mut a);
        self.set(ino, a.clone());
        Ok(a)
    }

    /// Removes the inode, with its extended attributes.
    fn remove(&mut self, ino: u64) {
        self.attrs.insert(ino, None);
        self.dirty.insert(ino);
    }

    /// Writes the inodes changed, and counts those made and removed
    /// (D557).
    async fn flush(&self, fs: &Fs<'_>, x: &mut Txn<'_>) -> Result<()> {
        let t = &fs.table;
        let mut files = 0;
        for ino in &self.dirty {
            let row = inode(*ino);
            let was = self.was.get(ino).copied().unwrap_or(false);
            match &self.attrs[ino] {
                Some(a) => {
                    x.put(t, &row, ATTR, &a.encode())?;
                    files += i64::from(!was);
                }
                None => {
                    for (column, _) in x.row(t, &row).await? {
                        x.delete(t, &row, &column)?;
                    }
                    files -= i64::from(was);
                }
            }
        }
        fs.count_files(x, files)
    }
}

fn check_name(name: &[u8]) -> Result<()> {
    if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') || name.contains(&0)
    {
        return Err(Errno::Inval.into());
    }
    if name.len() > NAME_MAX {
        return Err(Errno::NameTooLong.into());
    }
    Ok(())
}

fn touch(at: Time) -> impl FnOnce(&mut Attr) {
    move |a| {
        a.mtime = at;
        a.ctime = at;
    }
}

impl<'s> Fs<'s> {
    fn with(store: &'s Store, table: Table, info: FsInfo) -> Fs<'s> {
        Fs {
            store,
            table,
            info,
            ids: Cell::new((0, 0)),
            stop: Cell::new(None),
            at: None,
            rolled: Cell::new(0),
        }
    }

    /// The filesystem as snapshot `s` holds it (D510): read only, its
    /// metadata as of the snapshot's timestamp.
    pub fn at_snapshot(&self, s: &snapshot::Snapshot) -> Fs<'s> {
        Fs {
            at: Some(s.ts),
            ..Fs::with(self.store, self.table.clone(), self.info.clone())
        }
    }

    /// A snapshot's view, not the filesystem as it is.
    pub fn is_snapshot(&self) -> bool {
        self.at.is_some()
    }

    /// A transaction: at the snapshot's timestamp for its view, read only.
    async fn begin(&self) -> std::result::Result<Txn<'s>, KvError> {
        match self.at {
            Some(at) => Ok(self.store.begin_at(at)),
            None => self.store.begin().await,
        }
    }

    /// Makes filesystem `info` (D472, D474): its table's ranges in
    /// `index_pool`, its root directory owned by `owner` with permissions
    /// `perm`. [`KvError::TableExists`] if its id is taken.
    pub async fn make(
        store: &'s Store,
        info: &FsInfo,
        index_pool: u32,
        owner: &Creds,
        perm: u16,
    ) -> Result<Fs<'s>> {
        let t = store
            .create_transactional_table(
                &table_name(info.id),
                index_pool,
                info.layout.pool,
                &info.encode(),
            )
            .await?;
        let fs = Fs::with(store, t, info.clone());
        let at = Time::now();
        fs.run(async |x| {
            let t = &fs.table;
            let mut root = Attr::new(Kind::Dir, perm & MODE_BITS, owner.uid, owner.gid, at);
            root.nlink = 2;
            root.parent = ROOT;
            x.put(t, &inode(ROOT), ATTR, &root.encode())?;
            x.put(t, COUNTER, COUNTER, &(ROOT + 1).to_be_bytes())?;
            x.put(t, COUNTED, COUNTED, &[])?;
            fs.count_files(x, 1)?;
            Ok(())
        })
        .await?;
        Ok(fs)
    }

    /// Adds `n` to its count of inodes (D557), in the transaction that
    /// makes or frees them.
    pub(crate) fn count_files(&self, x: &mut Txn<'_>, n: i64) -> Result<()> {
        if n != 0 {
            x.count(&self.table, &[n])?;
        }
        Ok(())
    }

    /// Its inodes, directories included, as `df -i` counts them (D557):
    /// none if it was made before inodes were counted. Inodes made or
    /// freed while it reads may or may not be in it.
    pub async fn files(&self) -> Result<Option<u64>> {
        let x = self.begin().await?;
        if x.get(&self.table, COUNTED, COUNTED).await?.is_none() {
            return Ok(None);
        }
        let c = self.store.counts(&self.table).await?;
        Ok(Some(c.first().copied().unwrap_or(0).max(0) as u64))
    }

    /// Filesystem `id`, if it exists.
    pub async fn open(store: &'s Store, id: u128) -> Result<Option<Fs<'s>>> {
        let Some(t) = store.table(&table_name(id)).await? else {
            return Ok(None);
        };
        let info = FsInfo::decode(&t.info)?;
        Ok(Some(Fs::with(store, t, info)))
    }

    /// Every filesystem in `store`, by id.
    pub async fn list(store: &Store) -> Result<Vec<FsInfo>> {
        let mut out = Vec::new();
        let mut from = info::TABLE_PREFIX.to_vec();
        loop {
            let page = store.tables(&from, 256).await?;
            let more = page.len() == 256;
            for t in &page {
                if !t.name.starts_with(info::TABLE_PREFIX) {
                    return Ok(out);
                }
                if table_id(&t.name).is_some() {
                    out.push(FsInfo::decode(&t.info)?);
                }
            }
            match page.last() {
                Some(t) if more => {
                    from = t.name.clone();
                    from.push(0);
                }
                _ => return Ok(out),
            }
        }
    }

    /// Whether it holds nothing but its root: no entries, no file kept
    /// for a session that has it open (F11), no session, and no snapshot,
    /// nor one still being deleted (D519): their data and holds would
    /// outlive it. Nor a flatten under way (D532): its copies would.
    pub async fn holds_nothing(&self) -> Result<bool> {
        let x = self.begin().await?;
        Ok(self.is_empty(&x, ROOT).await?
            && self.orphans(1).await?.is_empty()
            && self.sessions().await?.is_empty()
            && self.snapshots().await?.is_empty()
            && self.deleting().await?.is_none()
            && self.rolling().await?.is_none()
            && !self.skipped_left().await?
            && self.flattening().await?.is_none())
    }

    /// Deletes it if it holds nothing ([`Fs::holds_nothing`]), else
    /// `ENOTEMPTY`. Its data (H2c) has none to remove then.
    pub async fn destroy(self) -> Result<()> {
        if !self.holds_nothing().await? {
            return Err(Errno::NotEmpty.into());
        }
        self.store.delete_table(&self.table.name).await?;
        Ok(())
    }

    /// Stops the next commit short at `at`, as a server that lost the
    /// answer or its connection would see it (tests of D473).
    #[doc(hidden)]
    pub fn stop_next_commit(&self, at: StopAfter) {
        self.stop.set(Some(at));
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn info(&self) -> &FsInfo {
        &self.info
    }

    /// New files' layout.
    pub fn layout(&self) -> Layout {
        self.info.layout
    }

    /// Runs `f` in a transaction and commits it, from the start again
    /// while it conflicts. An error from `f` returns at once, with
    /// nothing written. A commit whose outcome is lost is settled before
    /// answering (D473): `f`'s answer if it committed, else `f` again.
    async fn run<T>(&self, mut f: impl AsyncFnMut(&mut Txn<'s>) -> Result<T>) -> Result<T> {
        for i in 0..ATTEMPTS {
            let mut x = self.begin().await?;
            let v = f(&mut x).await?;
            if let Some(at) = self.stop.take() {
                x.stop_after(at);
            }
            let start = x.start();
            let primary = x
                .primary()
                .map(|(t, row, column)| (t.clone(), row.to_vec(), column.to_vec()));
            match x.commit().await {
                Ok(_) => return Ok(v),
                Err(KvError::Conflict) => {
                    // A wait that grows, made different for each by its
                    // start, so those that conflicted don't meet again.
                    let cap = 1u64 << i.min(6);
                    sleep(Duration::from_millis(start % cap)).await;
                }
                // Nothing was written: too slow to commit.
                Err(KvError::TooLong) => {}
                Err(e) => {
                    let Some((t, row, column)) = primary else {
                        return Err(e.into());
                    };
                    if self
                        .store
                        .outcome(&t, &row, &column, start)
                        .await?
                        .is_some()
                    {
                        return Ok(v);
                    }
                }
            }
        }
        Err(KvError::Exhausted(ATTEMPTS as usize, "conflicts on every attempt".into()).into())
    }

    /// The attributes of `ino`, `EBUSY` while a rollback holds it
    /// (D523). Every operation reads the attributes of each inode it
    /// changes, through here, in the transaction that changes it: one
    /// that read them before the rollback rewrote them conflicts with it,
    /// one that reads them after waits for it to end.
    async fn attr_in(&self, x: &Txn<'_>, ino: u64) -> Result<Option<Attr>> {
        let Some(v) = x.get(&self.table, &inode(ino), ATTR).await? else {
            return Ok(None);
        };
        let mut a = Attr::decode(&v)?;
        if a.rolled != 0 {
            self.rollback_ended(x, a.rolled).await?;
            // Written back untagged, as version 1.
            a.rolled = 0;
        }
        Ok(Some(a))
    }

    /// The entry `name` of `parent`: its inode and kind.
    async fn child(&self, x: &Txn<'_>, parent: u64, name: &[u8]) -> Result<Option<(u64, Kind)>> {
        match x.get(&self.table, &entry(parent, name), ENTRY).await? {
            Some(v) => Ok(Some(decode_entry(&v)?)),
            None => Ok(None),
        }
    }

    async fn is_empty(&self, x: &Txn<'_>, dir: u64) -> Result<bool> {
        let prefix = entries(dir);
        let mut from = prefix.clone();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: &prefix,
                limit: 1,
            };
            let page = x.scan(&self.table, &scan).await?;
            if !page.rows.is_empty() {
                return Ok(false);
            }
            match page.more {
                // A page emptied by its own deletes: read on.
                Some(m) => from = m,
                None => return Ok(true),
            }
        }
    }

    /// The next inode number: from its block, or a new block from the
    /// counter (F3). Numbers of a block it doesn't use are lost.
    async fn next_ino(&self) -> Result<u64> {
        let (n, end) = self.ids.get();
        if n < end {
            self.ids.set((n + 1, end));
            return Ok(n);
        }
        let first = self
            .run(async |x| {
                let t = &self.table;
                let v = x
                    .get(t, COUNTER, COUNTER)
                    .await?
                    .ok_or_else(|| errno::corrupt("no inode counter"))?;
                let n = u64::from_be_bytes(
                    v.as_slice()
                        .try_into()
                        .map_err(|_| errno::corrupt("a bad inode counter"))?,
                );
                x.put(t, COUNTER, COUNTER, &(n + BLOCK).to_be_bytes())?;
                Ok(n)
            })
            .await?;
        self.ids.set((first + 1, first + BLOCK));
        Ok(first)
    }

    /// Removes one link to `ino`, a file or other non-directory whose
    /// entry the caller removes. A file without links is kept as an
    /// orphan until reclaimed (F11); anything else goes at once.
    async fn drop_link(&self, x: &mut Txn<'_>, w: &mut Work, ino: u64, at: Time) -> Result<()> {
        let mut a = w.get(self, x, ino).await?;
        a.nlink = a.nlink.saturating_sub(1);
        a.ctime = at;
        if a.nlink > 0 {
            w.set(ino, a);
        } else if a.kind == Kind::File {
            w.set(ino, a);
            x.put(&self.table, &orphan(ino), ORPHAN, &[])?;
        } else {
            w.remove(ino);
        }
        Ok(())
    }

    /// Refuses to move directory `moving` into `to` if `to` is `moving`
    /// or below it, walking `to`'s parents up to the root. It locks each
    /// directory whose parent it read, so a rename that moves one of them
    /// meanwhile conflicts with this one (D425). The root never moves.
    async fn refuse_cycle(
        &self,
        x: &mut Txn<'_>,
        w: &mut Work,
        moving: u64,
        to: u64,
    ) -> Result<()> {
        let mut at = to;
        for _ in 0..DEPTH_MAX {
            if at == moving {
                return Err(Errno::Inval.into());
            }
            if at == ROOT {
                return Ok(());
            }
            x.lock(&self.table, &inode(at), ATTR)?;
            at = w.dir(self, x, at).await?.parent;
        }
        Err(errno::corrupt("directories' parents make a loop"))
    }

    /// Inode `ino`'s attributes.
    pub async fn getattr(&self, ino: u64) -> Result<Attr> {
        let x = self.begin().await?;
        self.attr_in(&x, ino).await?.ok_or(Errno::NoEnt.into())
    }

    /// Whether `c` may access `ino` for `mask` (bits of 4, 2, 1), as
    /// `access(2)` asks.
    pub async fn access(&self, c: &Creds, ino: u64, mask: u16) -> Result<()> {
        Ok(check(c, &self.getattr(ino).await?, mask & 7)?)
    }

    /// The entry `name` in `parent`: its inode and attributes. `.` and
    /// `..` are the directory and its parent.
    pub async fn lookup(&self, c: &Creds, parent: u64, name: &[u8]) -> Result<(u64, Attr)> {
        let x = self.begin().await?;
        let mut w = Work::default();
        let p = w.dir(self, &x, parent).await?;
        check(c, &p, X)?;
        let ino = match name {
            b"." => parent,
            b".." => p.parent,
            _ => {
                check_name(name)?;
                match self.child(&x, parent, name).await? {
                    Some((ino, _)) => ino,
                    None => return Err(Errno::NoEnt.into()),
                }
            }
        };
        let a = match w.get(self, &x, ino).await {
            Err(FsError::Errno(Errno::NoEnt)) => {
                return Err(errno::corrupt("an entry names no inode"));
            }
            a => a?,
        };
        Ok((ino, a))
    }

    /// Makes `name` in `parent`: a file, FIFO, socket or device.
    pub async fn mknod(
        &self,
        c: &Creds,
        parent: u64,
        name: &[u8],
        kind: Kind,
        perm: u16,
        rdev: u64,
    ) -> Result<(u64, Attr)> {
        if matches!(kind, Kind::Dir | Kind::Symlink) {
            return Err(Errno::Inval.into());
        }
        // A mapped VM's device would open on a mount without `nodev`
        // (D592). Overlayfs's whiteout, 0:0, opens nothing.
        let whiteout = kind == Kind::Char && rdev == 0;
        if c.map.is_some() && matches!(kind, Kind::Char | Kind::Block) && !whiteout {
            return Err(Errno::Perm.into());
        }
        self.make_entry(c, parent, name, kind, perm, rdev, &[])
            .await
    }

    /// Makes the empty file `name` in `parent`.
    pub async fn create(
        &self,
        c: &Creds,
        parent: u64,
        name: &[u8],
        perm: u16,
    ) -> Result<(u64, Attr)> {
        self.make_entry(c, parent, name, Kind::File, perm, 0, &[])
            .await
    }

    pub async fn mkdir(
        &self,
        c: &Creds,
        parent: u64,
        name: &[u8],
        perm: u16,
    ) -> Result<(u64, Attr)> {
        self.make_entry(c, parent, name, Kind::Dir, perm, 0, &[])
            .await
    }

    pub async fn symlink(
        &self,
        c: &Creds,
        parent: u64,
        name: &[u8],
        target: &[u8],
    ) -> Result<(u64, Attr)> {
        if target.is_empty() || target.contains(&0) {
            return Err(Errno::NoEnt.into());
        }
        if target.len() > TARGET_MAX {
            return Err(Errno::NameTooLong.into());
        }
        self.make_entry(c, parent, name, Kind::Symlink, 0o777, 0, target)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn make_entry(
        &self,
        c: &Creds,
        parent: u64,
        name: &[u8],
        kind: Kind,
        perm: u16,
        rdev: u64,
        target: &[u8],
    ) -> Result<(u64, Attr)> {
        check_name(name)?;
        c.makes()?;
        let ino = self.next_ino().await?;
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let p = w.dir(self, x, parent).await?;
            check(c, &p, W | X)?;
            if self.child(x, parent, name).await?.is_some() {
                return Err(Errno::Exist.into());
            }
            // A setgid directory gives its group to what's made in it,
            // and its setgid bit to its subdirectories.
            let inherit = p.perm & S_ISGID != 0;
            let gid = if inherit { p.gid } else { c.gid };
            let mut a = Attr::new(kind, perm, c.uid, gid, at);
            match kind {
                Kind::Dir => {
                    a.nlink = 2;
                    a.parent = parent;
                    if inherit {
                        a.perm |= S_ISGID;
                    }
                }
                Kind::File => {
                    a.layout = Some(self.info.layout);
                    a.born = self.born_epoch(x, ino).await?;
                }
                Kind::Char | Kind::Block => a.rdev = rdev,
                Kind::Symlink => {
                    a.target = target.to_vec();
                    a.size = target.len() as u64;
                }
                Kind::Fifo | Kind::Socket => {}
            }
            if kind != Kind::Dir && !c.privileged_over(&a) && !c.in_group(a.gid) {
                a.perm &= !S_ISGID;
            }
            let subdir = kind == Kind::Dir;
            w.update(self, x, parent, |p| {
                touch(at)(p);
                if subdir {
                    p.nlink += 1;
                }
            })
            .await?;
            w.set(ino, a.clone());
            x.put(
                &self.table,
                &entry(parent, name),
                ENTRY,
                &encode_entry(ino, kind),
            )?;
            w.flush(self, x).await?;
            Ok((ino, a))
        })
        .await
    }

    /// Links `ino`, not a directory, as `name` in `parent`.
    pub async fn link(&self, c: &Creds, ino: u64, parent: u64, name: &[u8]) -> Result<Attr> {
        check_name(name)?;
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let p = w.dir(self, x, parent).await?;
            check(c, &p, W | X)?;
            if self.child(x, parent, name).await?.is_some() {
                return Err(Errno::Exist.into());
            }
            let mut a = w.get(self, x, ino).await?;
            if a.kind == Kind::Dir {
                return Err(Errno::Perm.into());
            }
            if a.nlink == 0 {
                return Err(Errno::NoEnt.into());
            }
            // As Linux's `fs.protected_hardlinks`, which a mapped VM's
            // root can turn off: it can't keep another owner's file it
            // may not write (D592).
            if c.map.is_some()
                && !c.privileged_over(&a)
                && !c.owns(&a)
                && !(a.kind == Kind::File
                    && a.perm & S_ISUID == 0
                    && a.perm & (S_ISGID | 0o010) != S_ISGID | 0o010
                    && allowed(c, &a, R | W))
            {
                return Err(Errno::Perm.into());
            }
            a.nlink += 1;
            a.ctime = at;
            w.set(ino, a.clone());
            w.update(self, x, parent, touch(at)).await?;
            x.put(
                &self.table,
                &entry(parent, name),
                ENTRY,
                &encode_entry(ino, a.kind),
            )?;
            w.flush(self, x).await?;
            Ok(a)
        })
        .await
    }

    /// Removes `name`, not a directory, from `parent`.
    pub async fn unlink(&self, c: &Creds, parent: u64, name: &[u8]) -> Result<()> {
        check_name(name)?;
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let p = w.dir(self, x, parent).await?;
            check(c, &p, W | X)?;
            let Some((ino, kind)) = self.child(x, parent, name).await? else {
                return Err(Errno::NoEnt.into());
            };
            if kind == Kind::Dir {
                return Err(Errno::IsDir.into());
            }
            may_remove(c, &p, &w.get(self, x, ino).await?)?;
            x.delete(&self.table, &entry(parent, name), ENTRY)?;
            self.drop_link(x, &mut w, ino, at).await?;
            w.update(self, x, parent, touch(at)).await?;
            w.flush(self, x).await
        })
        .await
    }

    /// Removes the empty directory `name` from `parent`.
    pub async fn rmdir(&self, c: &Creds, parent: u64, name: &[u8]) -> Result<()> {
        if name == b".." {
            return Err(Errno::NotEmpty.into());
        }
        check_name(name)?;
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let p = w.dir(self, x, parent).await?;
            check(c, &p, W | X)?;
            let Some((ino, kind)) = self.child(x, parent, name).await? else {
                return Err(Errno::NoEnt.into());
            };
            if kind != Kind::Dir {
                return Err(Errno::NotDir.into());
            }
            may_remove(c, &p, &w.get(self, x, ino).await?)?;
            // A create in it meanwhile rewrites its inode, which this
            // removes: one of the two conflicts (D471).
            if !self.is_empty(x, ino).await? {
                return Err(Errno::NotEmpty.into());
            }
            x.delete(&self.table, &entry(parent, name), ENTRY)?;
            w.remove(ino);
            w.update(self, x, parent, |p| {
                touch(at)(p);
                p.nlink -= 1;
            })
            .await?;
            w.flush(self, x).await
        })
        .await
    }

    /// Renames `sname` in `sparent` to `dname` in `dparent`, replacing
    /// what was there unless `flags` say otherwise.
    pub async fn rename(
        &self,
        c: &Creds,
        sparent: u64,
        sname: &[u8],
        dparent: u64,
        dname: &[u8],
        flags: RenameFlags,
    ) -> Result<()> {
        if flags.no_replace && flags.exchange {
            return Err(Errno::Inval.into());
        }
        check_name(sname)?;
        check_name(dname)?;
        let at = Time::now();
        let t = &self.table;
        self.run(async |x| {
            let mut w = Work::default();
            let sdir = w.dir(self, x, sparent).await?;
            check(c, &sdir, W | X)?;
            let ddir = w.dir(self, x, dparent).await?;
            check(c, &ddir, W | X)?;
            let Some((si, sk)) = self.child(x, sparent, sname).await? else {
                return Err(Errno::NoEnt.into());
            };
            let dst = self.child(x, dparent, dname).await?;
            match dst {
                None if flags.exchange => return Err(Errno::NoEnt.into()),
                Some(_) if flags.no_replace => return Err(Errno::Exist.into()),
                // Two names for one inode: nothing to do.
                Some((di, _)) if di == si => return Ok(()),
                _ => {}
            }
            let moves = sparent != dparent;
            let sa = w.get(self, x, si).await?;
            may_remove(c, &sdir, &sa)?;
            if sk == Kind::Dir && moves {
                // Its `..` changes.
                check(c, &sa, W)?;
                self.refuse_cycle(x, &mut w, si, dparent).await?;
            }
            if let Some((di, dk)) = dst {
                let da = w.get(self, x, di).await?;
                may_remove(c, &ddir, &da)?;
                if flags.exchange {
                    if dk == Kind::Dir && moves {
                        check(c, &da, W)?;
                        self.refuse_cycle(x, &mut w, di, sparent).await?;
                    }
                } else {
                    match (sk == Kind::Dir, dk == Kind::Dir) {
                        (true, false) => return Err(Errno::NotDir.into()),
                        (false, true) => return Err(Errno::IsDir.into()),
                        _ => {}
                    }
                    if dk == Kind::Dir {
                        if !self.is_empty(x, di).await? {
                            return Err(Errno::NotEmpty.into());
                        }
                        w.remove(di);
                        w.update(self, x, dparent, |p| p.nlink -= 1).await?;
                    } else {
                        self.drop_link(x, &mut w, di, at).await?;
                    }
                }
            }
            x.put(t, &entry(dparent, dname), ENTRY, &encode_entry(si, sk))?;
            match dst {
                Some((di, dk)) if flags.exchange => {
                    x.put(t, &entry(sparent, sname), ENTRY, &encode_entry(di, dk))?;
                    w.update(self, x, di, |a| a.ctime = at).await?;
                    if dk == Kind::Dir && moves {
                        w.update(self, x, di, |a| a.parent = sparent).await?;
                        w.update(self, x, dparent, |p| p.nlink -= 1).await?;
                        w.update(self, x, sparent, |p| p.nlink += 1).await?;
                    }
                }
                _ => x.delete(t, &entry(sparent, sname), ENTRY)?,
            }
            w.update(self, x, si, |a| a.ctime = at).await?;
            if sk == Kind::Dir && moves {
                w.update(self, x, si, |a| a.parent = dparent).await?;
                w.update(self, x, sparent, |p| p.nlink -= 1).await?;
                w.update(self, x, dparent, |p| p.nlink += 1).await?;
            }
            w.update(self, x, sparent, touch(at)).await?;
            w.update(self, x, dparent, touch(at)).await?;
            w.flush(self, x).await
        })
        .await
    }

    /// Up to `limit` entries of directory `ino`, after `cursor` (a
    /// [`DirEntry::cursor`]), or from the start; and whether there are
    /// more. In the order of their names' hashes (F2).
    pub async fn readdir(
        &self,
        c: &Creds,
        ino: u64,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<DirEntry>, bool)> {
        let x = self.begin().await?;
        let d = Work::default().dir(self, &x, ino).await?;
        check(c, &d, R)?;
        let prefix = entries(ino);
        let mut from = prefix.clone();
        if let Some(cur) = cursor {
            from.extend_from_slice(cur);
            from.push(0);
        }
        let scan = Scan {
            from: &from,
            to: None,
            prefix: &prefix,
            limit: limit.max(1),
        };
        let page = x.scan(&self.table, &scan).await?;
        let mut out = Vec::with_capacity(page.rows.len());
        for r in page.rows {
            let Some((_, v)) = r.columns.iter().find(|(c, _)| c == ENTRY) else {
                continue;
            };
            let (child, kind) = decode_entry(v)?;
            out.push(DirEntry {
                name: entry_name(&r.row).to_vec(),
                ino: child,
                kind,
                cursor: r.row[prefix.len()..].to_vec(),
            });
        }
        Ok((out, page.more.is_some()))
    }

    /// A symlink's target.
    pub async fn readlink(&self, ino: u64) -> Result<Vec<u8>> {
        let a = self.getattr(ino).await?;
        match a.kind {
            Kind::Symlink => Ok(a.target),
            _ => Err(Errno::Inval.into()),
        }
    }

    /// Changes `ino`'s attributes as `s` says: its new attributes.
    pub async fn setattr(&self, c: &Creds, ino: u64, s: &SetAttr) -> Result<Attr> {
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let mut a = w.get(self, x, ino).await?;
            // Over the inode as it is, before any new owner.
            let over = c.privileged_over(&a);
            let owner = over || c.owns(&a);
            if let Some(m) = s.mode {
                if !owner {
                    return Err(Errno::Perm.into());
                }
                a.perm = m & MODE_BITS;
                if !over && !c.in_group(a.gid) {
                    a.perm &= !S_ISGID;
                }
            }
            let new_uid = s.uid.filter(|u| *u != a.uid);
            let new_gid = s.gid.filter(|g| *g != a.gid);
            if new_uid.is_some() && !over {
                return Err(Errno::Perm.into());
            }
            if let Some(g) = new_gid
                && !over
                && !(c.owns(&a) && c.in_group(g))
            {
                return Err(Errno::Perm.into());
            }
            if new_uid.is_some() || new_gid.is_some() {
                a.uid = new_uid.unwrap_or(a.uid);
                a.gid = new_gid.unwrap_or(a.gid);
                // A new owner doesn't inherit the old one's privileges.
                if a.kind != Kind::Dir {
                    a.perm &= !S_ISUID;
                    if a.perm & 0o010 != 0 {
                        a.perm &= !S_ISGID;
                    }
                }
            }
            if let Some(size) = s.size {
                match a.kind {
                    Kind::File => {}
                    Kind::Dir => return Err(Errno::IsDir.into()),
                    _ => return Err(Errno::Inval.into()),
                }
                check(c, &a, W)?;
                // One cut at a time: a later one from a lower size would
                // drop what was written under the earlier one's version
                // where its fence is done, and one from a higher size
                // would leave older data where it isn't (D483).
                if size != a.size && a.cut.is_some() {
                    return Err(Errno::Again.into());
                }
                if size != a.size {
                    let old = a.size;
                    a.size = size;
                    // Caches of its data are stale (§32.5), and writes made
                    // under the older version are refused once fenced:
                    // the chunks past the lower size are cut (D483).
                    a.data_version += 1;
                    if a.layout.is_some() {
                        self.begin_cut(x, ino, &mut a, old.min(size), attr::CUT_TO_END, true)
                            .await?;
                    }
                }
                a.mtime = at;
            }
            for (want, field) in [(s.atime, 0), (s.mtime, 1)] {
                let Some(want) = want else { continue };
                let t = match want {
                    SetTime::Now => {
                        if !owner {
                            check(c, &a, W)?;
                        }
                        at
                    }
                    SetTime::At(t) => {
                        if !owner {
                            return Err(Errno::Perm.into());
                        }
                        t
                    }
                };
                match field {
                    0 => a.atime = t,
                    _ => a.mtime = t,
                }
            }
            a.ctime = at;
            w.set(ino, a.clone());
            w.flush(self, x).await?;
            Ok(a)
        })
        .await
    }

    /// Punches a hole in `ino`'s data over `[off, off + len)` (fallocate's
    /// `FALLOC_FL_PUNCH_HOLE`, D483): its size kept, a new data version,
    /// and a cut of the range up to the size, which the caller fences.
    /// `EAGAIN` while another cut is pending, as for a truncate.
    pub async fn deallocate(&self, c: &Creds, ino: u64, off: u64, len: u64) -> Result<Attr> {
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let mut a = w.get(self, x, ino).await?;
            match a.kind {
                Kind::File => {}
                Kind::Dir => return Err(Errno::IsDir.into()),
                _ => return Err(Errno::Inval.into()),
            }
            check(c, &a, W)?;
            let end = off.saturating_add(len).min(a.size);
            if off < end && a.layout.is_some() {
                if a.cut.is_some() {
                    return Err(Errno::Again.into());
                }
                // Caches of the range are stale, and writes made under
                // the older version are refused once fenced (D483).
                a.data_version += 1;
                self.begin_cut(x, ino, &mut a, off, end, true).await?;
            }
            a.mtime = at;
            a.ctime = at;
            w.set(ino, a.clone());
            w.flush(self, x).await?;
            Ok(a)
        })
        .await
    }

    /// Whether `c` may read (or `write`) extended attribute `name` of `a`.
    fn xattr_allowed(c: &Creds, a: &Attr, name: &[u8], write: bool) -> Result<()> {
        if name.is_empty() || name.len() > XATTR_NAME_MAX {
            return Err(Errno::Range.into());
        }
        if name.starts_with(b"user.") {
            // Only files and directories have them: the mode bits of
            // others aren't about their content.
            if !matches!(a.kind, Kind::File | Kind::Dir) {
                return Err(match write {
                    true => Errno::Perm,
                    false => Errno::NoData,
                }
                .into());
            }
            return Ok(check(c, a, if write { W } else { R })?);
        }
        // Another mount would honour what a mapped VM's root planted: file
        // capabilities, overlayfs's marks (D592). Unknown to it rather
        // than refused, as `exec` fails on any other error.
        if c.map.is_some() && !name.starts_with(b"system.") {
            return Err(Errno::NotSup.into());
        }
        if name.starts_with(b"trusted.") {
            return match c.privileged_over(a) {
                true => Ok(()),
                false => Err(Errno::Perm.into()),
            };
        }
        if name.starts_with(b"security.") {
            return match !write || c.privileged_over(a) || c.owns(a) {
                true => Ok(()),
                false => Err(Errno::Perm.into()),
            };
        }
        // `system.` (ACLs) and others: not yet.
        Err(Errno::NotSup.into())
    }

    pub async fn getxattr(&self, c: &Creds, ino: u64, name: &[u8]) -> Result<Vec<u8>> {
        let x = self.begin().await?;
        let a = Work::default().get(self, &x, ino).await?;
        Self::xattr_allowed(c, &a, name, false)?;
        x.get(&self.table, &inode(ino), &xattr(name))
            .await?
            .ok_or(Errno::NoData.into())
    }

    /// The names of `ino`'s extended attributes that `c` may see.
    pub async fn listxattr(&self, c: &Creds, ino: u64) -> Result<Vec<Vec<u8>>> {
        let x = self.begin().await?;
        let a = Work::default().get(self, &x, ino).await?;
        let mut names = Vec::new();
        for (column, _) in x.row(&self.table, &inode(ino)).await? {
            if column.first() == Some(&XATTR) {
                let name = column[1..].to_vec();
                let seen = if c.map.is_some() {
                    name.starts_with(b"user.")
                } else {
                    c.privileged_over(&a) || !name.starts_with(b"trusted.")
                };
                if seen {
                    names.push(name);
                }
            }
        }
        Ok(names)
    }

    pub async fn setxattr(
        &self,
        c: &Creds,
        ino: u64,
        name: &[u8],
        value: &[u8],
        how: XattrSet,
    ) -> Result<()> {
        if value.len() > XATTR_SIZE_MAX {
            return Err(Errno::TooBig.into());
        }
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let a = w.get(self, x, ino).await?;
            Self::xattr_allowed(c, &a, name, true)?;
            let row = inode(ino);
            let had = x.get(&self.table, &row, &xattr(name)).await?.is_some();
            match how {
                XattrSet::Create if had => return Err(Errno::Exist.into()),
                XattrSet::Replace if !had => return Err(Errno::NoData.into()),
                _ => {}
            }
            x.put(&self.table, &row, &xattr(name), value)?;
            w.update(self, x, ino, |a| a.ctime = at).await?;
            w.flush(self, x).await
        })
        .await
    }

    pub async fn removexattr(&self, c: &Creds, ino: u64, name: &[u8]) -> Result<()> {
        let at = Time::now();
        self.run(async |x| {
            let mut w = Work::default();
            let a = w.get(self, x, ino).await?;
            Self::xattr_allowed(c, &a, name, true)?;
            let row = inode(ino);
            if x.get(&self.table, &row, &xattr(name)).await?.is_none() {
                return Err(Errno::NoData.into());
            }
            x.delete(&self.table, &row, &xattr(name))?;
            w.update(self, x, ino, |a| a.ctime = at).await?;
            w.flush(self, x).await
        })
        .await
    }

    /// Up to `limit` files without links, kept until reclaimed (F11).
    pub async fn orphans(&self, limit: usize) -> Result<Vec<u64>> {
        let x = self.begin().await?;
        let scan = Scan {
            from: b"o",
            to: None,
            prefix: b"o",
            limit: limit.max(1),
        };
        let page = x.scan(&self.table, &scan).await?;
        Ok(page
            .rows
            .iter()
            .filter_map(|r| orphan_ino(&r.row))
            .collect())
    }

    /// Files with a truncate whose fences aren't all answered (D483), up
    /// to `limit`: what a sweep fences again.
    pub async fn cuts(&self, limit: usize) -> Result<Vec<u64>> {
        let x = self.begin().await?;
        let scan = Scan {
            from: CUT,
            to: None,
            prefix: CUT,
            limit: limit.max(1),
        };
        let page = x.scan(&self.table, &scan).await?;
        Ok(page
            .rows
            .iter()
            .filter_map(|r| orphan_ino(&r.row))
            .collect())
    }

    /// Notes a cut of `a`'s `[from, end)` under its data version, which
    /// the caller has just raised (D483): pending until fenced, the head
    /// epoch its fences cut from, and with `mask`, where the inode may
    /// have chunks under older epochs, a mask over the range (D508).
    /// `ENOSPC` if the inode would keep too many masks.
    async fn begin_cut(
        &self,
        x: &mut Txn<'s>,
        ino: u64,
        a: &mut Attr,
        from: u64,
        end: u64,
        mask: bool,
    ) -> Result<()> {
        let e = self.cut_epoch(x, ino).await?;
        a.cut = Some((a.data_version, from));
        a.cut_end = end;
        a.cut_epoch = e;
        let hidden = attr::Hidden {
            epoch: e,
            from,
            end,
        };
        if mask && a.born < e && !attr::hide(&mut a.hidden, hidden) {
            return Err(Errno::NoSpc.into());
        }
        x.put(&self.table, &cut(ino), CUT, &[])?;
        Ok(())
    }

    /// Ends `ino`'s cut made at data version `version`, once its fences
    /// are all answered (D483). A later truncate's cut is kept.
    pub async fn cut_done(&self, ino: u64, version: u64) -> Result<()> {
        self.run(async |x| {
            let mut w = Work::default();
            let mut a = match w.get(self, x, ino).await {
                Ok(a) => a,
                // Reclaimed meanwhile: its row went with it.
                Err(e) if e == Errno::NoEnt.into() => return Ok(()),
                Err(e) => return Err(e),
            };
            if a.cut.is_some_and(|(v, _)| v == version) {
                a.cut = None;
                a.cut_end = attr::CUT_TO_END;
                x.delete(&self.table, &cut(ino), CUT)?;
                w.set(ino, a);
                w.flush(self, x).await?;
            }
            Ok(())
        })
        .await
    }

    /// Sends the fences of `ino`'s pending cut, as `a` has it, and ends
    /// the cut once every one is answered (D483). `who` names the server
    /// in what it logs.
    pub(crate) async fn fence_cut(
        &self,
        c: &Rc<Client>,
        ino: u64,
        a: &Attr,
        who: &str,
    ) -> Result<()> {
        let (Some((version, from)), Some(layout)) = (a.cut, a.layout) else {
            return Ok(());
        };
        let Some(data) = data::FileData::of(&self.info, ino, &layout) else {
            return Err(errno::corrupt("a file with a layout no node places"));
        };
        data.fence(c, version, from, a.cut_end, a.mark, a.cut_epoch)
            .await
            .map_err(|e| {
                eprintln!(
                    "hyperstor-fsmeta: {who}: fencing inode {ino} at data version {version}: {e}"
                );
                Errno::Io
            })?;
        self.cut_done(ino, version).await
    }

    /// Readies orphan `ino`'s data to be reclaimed, unless a live session
    /// has it open (F11, D483): a cut from byte 0 under a new data
    /// version, or a cut already pending, which its caller fences before
    /// it calls [`Fs::reclaim`] (and again, if that cut was a truncate's
    /// from further on). None when there is nothing to cut: not an
    /// orphan, open, or no file's data.
    pub async fn reclaim_cut(&self, ino: u64) -> Result<Option<Attr>> {
        self.run(async |x| {
            let t = &self.table;
            if x.get(t, &orphan(ino), ORPHAN).await?.is_none() || self.is_open(x, ino).await? {
                return Ok(None);
            }
            let mut w = Work::default();
            let mut a = match w.get(self, x, ino).await {
                Ok(a) => a,
                Err(e) if e == Errno::NoEnt.into() => return Ok(None),
                Err(e) => return Err(e),
            };
            if a.kind != Kind::File || a.layout.is_none() {
                return Ok(None);
            }
            if a.cut.is_none() {
                a.data_version += 1;
                a.size = 0;
                // No mask: the inode goes once its data is cut.
                self.begin_cut(x, ino, &mut a, 0, attr::CUT_TO_END, false)
                    .await?;
                w.set(ino, a.clone());
                w.flush(self, x).await?;
            }
            Ok(Some(a))
        })
        .await
    }

    /// Removes orphan `ino` unless a live session has it open (F11):
    /// whether it did. An open of it racing this conflicts with it.
    pub async fn reclaim(&self, ino: u64) -> Result<bool> {
        self.run(async |x| {
            let t = &self.table;
            if x.get(t, &orphan(ino), ORPHAN).await?.is_none() || self.is_open(x, ino).await? {
                return Ok(false);
            }
            let mut w = Work::default();
            if let Ok(a) = w.get(self, x, ino).await
                && a.nlink > 0
            {
                return Err(errno::corrupt("an orphan with links"));
            }
            x.delete(t, &orphan(ino), ORPHAN)?;
            x.delete(t, &cut(ino), CUT)?;
            w.remove(ino);
            w.flush(self, x).await?;
            Ok(true)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_checked() {
        for bad in [&b""[..], b".", b"..", b"a/b", b"a\0b"] {
            assert_eq!(check_name(bad), Err(Errno::Inval.into()));
        }
        assert_eq!(
            check_name(&[b'a'; NAME_MAX + 1]),
            Err(Errno::NameTooLong.into())
        );
        assert!(check_name(&[b'a'; NAME_MAX]).is_ok());
        assert!(check_name("ünï".as_bytes()).is_ok());
    }

    #[test]
    fn xattr_namespaces() {
        let f = Attr::new(Kind::File, 0o644, 10, 10, Time::default());
        let owner = Creds::user(10, 10);
        let other = Creds::user(11, 11);
        let ok = |c: &Creds, n: &[u8], w: bool| Fs::xattr_allowed(c, &f, n, w);
        assert!(ok(&owner, b"user.a", true).is_ok());
        assert!(ok(&other, b"user.a", false).is_ok());
        assert_eq!(ok(&other, b"user.a", true), Err(Errno::Acces.into()));
        assert_eq!(ok(&owner, b"trusted.a", false), Err(Errno::Perm.into()));
        assert!(ok(&Creds::root(), b"trusted.a", true).is_ok());
        assert_eq!(ok(&other, b"security.a", true), Err(Errno::Perm.into()));
        assert_eq!(
            ok(&owner, b"system.posix_acl_access", false),
            Err(Errno::NotSup.into())
        );
        assert_eq!(ok(&owner, b"", false), Err(Errno::Range.into()));
        let l = Attr::new(Kind::Symlink, 0o777, 10, 10, Time::default());
        assert_eq!(
            Fs::xattr_allowed(&owner, &l, b"user.a", true),
            Err(Errno::Perm.into())
        );
    }
}
