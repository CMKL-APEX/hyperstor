//! FUSE requests served from an hsfs mount (H2d; 00-filesystem.md F5,
//! F6, F8, F10; 29-hsfs.md §32.4): each opcode becomes the metadata
//! server's operation, or a read or write of an open file's data, and its
//! answer the kernel's structure.
//!
//! The kernel's inode numbers are hsfs's own, its root 1 included, so a
//! node id needs no table and `forget` nothing. Permissions are the
//! metadata server's to check, with each request's caller (D485): the
//! mount runs without `default_permissions`.
//!
//! The opens of one inode on this mount share what the kernel sees of it:
//! its size is the largest of the committed one and the ends of their
//! writes not yet committed, so a getattr between a write and its commit
//! doesn't shrink the kernel's file, and a read through one open sees
//! another's writes. A truncate commits their writes first: it keeps only
//! what the committed size covers (D483).
//!
//! An open's writes are committed at its `flush` and `fsync`, at its
//! close, and at most 5 s after its first write not yet committed (F5).
//! An open keeps the kernel's page cache of its file (`keep_cache`, F10)
//! when the file's data version, size and times are those of this
//! mount's last open of it: every commit moves its ctime, so nothing was
//! committed since by any host. Otherwise the kernel drops the cache, and
//! is told first that its attributes are stale, so the open sees the
//! size and times of what was closed elsewhere (close-to-open, F6).
//!
//! A rollback of the filesystem (D511) changes every file's data version,
//! so later opens drop the cache; files held open meanwhile have their
//! cached pages dropped as soon as the mount learns of it.

use crate::abi::{self, op};
use hyperstor_fsmeta::client::Mount;
use hyperstor_fsmeta::file::OpenFile;
use hyperstor_fsmeta::lock::{Owner, Request as LockRequest, Want};
use hyperstor_fsmeta::wire::{Answer, Op, READDIR_MAX};
use hyperstor_fsmeta::{
    Attr, Creds, DirEntry, Errno, Kind, RenameFlags, SetAttr, SetTime, Time, XattrSet,
};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::Duration;

const O_ACCMODE: u32 = 0o3;
const O_RDONLY: u32 = 0;
const O_WRONLY: u32 = 0o1;
const O_EXCL: u32 = 0o200;
const S_IFMT: u32 = 0o170000;
const ERANGE: i32 = 34;
const EINTR: i32 = 4;
/// A blocked lock's first and longest waits before it tries again
/// (D498): another host's unlock is seen within the longest.
const LOCK_WAIT_FIRST: Duration = Duration::from_millis(5);
const LOCK_WAIT_MOST: Duration = Duration::from_millis(500);
/// `access`'s `R_OK`.
const R_OK: u16 = 4;
/// Cursors a directory's open keeps, for `seekdir` back into what it read
/// lately; past that it reads from the start again.
const CURSORS_KEPT: usize = 4096;

/// How a mount answers.
#[derive(Debug, Clone)]
pub struct Options {
    /// How long the kernel may keep attributes (F10: 1 s).
    pub attr_ttl: Duration,
    /// How long it may keep a name's inode.
    pub entry_ttl: Duration,
    /// The most bytes one write carries; also `st_blksize`.
    pub max_write: u32,
    /// Whether a caller's supplementary groups are read from
    /// `/proc/PID/status` (a real mount; tests give none).
    pub proc_groups: bool,
    /// How long an open's writes may wait for their commit (F5: 5 s).
    pub commit_after: Duration,
    /// Whether the connection takes notifications (`/dev/fuse` does;
    /// virtio-fs has no queue for them in Linux): without, none are made.
    pub notify: bool,
    /// This process's number among those serving the mount, put in each
    /// file handle with the open's mode (04-decisions.md D488). A handle
    /// of another number, given by a kernel that outlived the process
    /// that answered it, is opened again from what it carries. 0: none
    /// (a FUSE mount ends with its process).
    pub fh_epoch: u16,
    /// Its number among the mounts one connection serves (D551): a
    /// filesystem and its children on a VM's one device, each a
    /// [`crate::tree::Tree`]'s slot. Its node ids then carry the number
    /// in their top 16 bits and its inode numbers below; a node id of
    /// another number is refused (`EXDEV`). None: its node ids are its
    /// inode numbers, as a mount of its own.
    pub slot: Option<u16>,
    /// Its node ids encrypted (D594): a mapped mount's, whose guest could
    /// make plain ones up. Shared by its device's slots.
    pub ids: Option<Rc<crate::nodeid::NodeIds>>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            attr_ttl: Duration::from_secs(1),
            entry_ttl: Duration::from_secs(1),
            max_write: 1 << 20,
            proc_groups: true,
            commit_after: Duration::from_secs(5),
            notify: true,
            fh_epoch: 0,
            slot: None,
            ids: None,
        }
    }
}

/// The bits of a slotted mount's node ids below its slot (D551): inode
/// numbers up to 2^48, which the inode counter's blocks take decades to
/// reach.
pub const NODE_BITS: u32 = 48;
const NODE_MASK: u64 = (1 << NODE_BITS) - 1;

/// What a file handle carries besides its number (D488): the process's
/// epoch in its top 16 bits, then a byte of the open's mode, then 40 bits
/// of sequence.
const FH_SEQ_BITS: u32 = 40;
/// The mode byte's bit for a directory's open.
const FH_DIR: u8 = 1 << 7;

/// A handle's epoch and mode byte.
fn fh_parts(fh: u64) -> (u16, u8) {
    ((fh >> 48) as u16, (fh >> FH_SEQ_BITS) as u8)
}

/// An answer to the kernel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// None at all: `forget`, `interrupt`.
    None,
    /// An error number, positive.
    Error(i32),
    /// Success, and its body (possibly empty).
    Data(Vec<u8>),
}

impl From<Errno> for Reply {
    fn from(e: Errno) -> Reply {
        Reply::Error(e.code())
    }
}

/// A blocked `SETLKW`, by its request's `unique` (D498): woken by an
/// unlock of its file here, or cancelled by the kernel's `INTERRUPT`.
struct Waiter {
    ino: u64,
    wake: Option<hyperstor_reactor::chan::OneSender<()>>,
    cancelled: bool,
}

/// An open directory: its parent, for `..`, and where to continue.
struct Dir {
    ino: u64,
    parent: u64,
    creds: Creds,
    /// The cursor after each entry lately answered, by its offset.
    cursors: HashMap<u64, Vec<u8>>,
}

/// What says a file's cached pages are still its data (F10): a commit
/// moves `ctime`, a truncate the data version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    data_version: u64,
    size: u64,
    mtime: Time,
    ctime: Time,
}

impl Stamp {
    fn of(a: &Attr) -> Stamp {
        Stamp {
            data_version: a.data_version,
            size: a.size,
            mtime: a.mtime,
            ctime: a.ctime,
        }
    }
}

/// A mount's FUSE requests.
pub struct FuseFs {
    mount: Rc<Mount>,
    opts: Options,
    next_fh: Cell<u64>,
    /// Shared with the commits of F5's time limit, which look for their
    /// open still there.
    files: Rc<RefCell<HashMap<u64, Rc<OpenFile>>>>,
    /// Opens with such a commit due.
    due: Rc<RefCell<HashSet<u64>>>,
    dirs: RefCell<HashMap<u64, Dir>>,
    /// Each inode's attributes at this mount's last open of it, while the
    /// kernel holds the inode (F10).
    opened: RefCell<HashMap<u64, Stamp>>,
    /// The connection notifications are written to; without one (tests)
    /// they are kept in `notes`.
    dev: Cell<Option<std::os::fd::RawFd>>,
    notes: RefCell<Vec<Vec<u8>>>,
    /// Blocked lock requests (D498).
    waiters: RefCell<HashMap<u64, Waiter>>,
    /// The `(inode, owner, flock)` this mount's session may hold locks
    /// for (F7): a close or release lets go of them, and others' cost no
    /// call.
    held: RefCell<HashSet<(u64, u64, bool)>>,
    /// The mount's rollbacks seen (D511): the page caches were dropped
    /// since the last.
    rollbacks: Cell<u64>,
}

fn entry_of(a: Result<Answer, Errno>) -> Result<(u64, Attr), Errno> {
    match a? {
        Answer::Entry(ino, a) => Ok((ino, a)),
        _ => Err(Errno::Io),
    }
}

fn attr_of(a: Result<Answer, Errno>) -> Result<Attr, Errno> {
    match a? {
        Answer::Attr(a) | Answer::Entry(_, a) => Ok(a),
        _ => Err(Errno::Io),
    }
}

fn kind_of(mode: u32) -> Option<Kind> {
    Some(match mode & S_IFMT {
        0o100000 => Kind::File,
        0o040000 => Kind::Dir,
        0o120000 => Kind::Symlink,
        0o010000 => Kind::Fifo,
        0o140000 => Kind::Socket,
        0o020000 => Kind::Char,
        0o060000 => Kind::Block,
        _ => return None,
    })
}

fn split_ttl(d: Duration) -> (u64, u32) {
    (d.as_secs(), d.subsec_nanos())
}

fn set_time(now: bool, given: bool, sec: u64, nsec: u32) -> Option<SetTime> {
    if now {
        Some(SetTime::Now)
    } else if given {
        Some(SetTime::At(Time {
            sec: sec as i64,
            nsec,
        }))
    } else {
        None
    }
}

/// A caller's supplementary groups, from `/proc/PID/status`; none if it
/// can't be read (the caller gone, or the kernel itself as pid 0).
fn proc_groups(pid: u32) -> Vec<u32> {
    if pid == 0 {
        return Vec::new();
    }
    let Ok(s) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return Vec::new();
    };
    s.lines()
        .find_map(|l| l.strip_prefix("Groups:"))
        .map(|g| {
            g.split_whitespace()
                .filter_map(|x| x.parse().ok())
                .collect()
        })
        .unwrap_or_default()
}

impl FuseFs {
    pub fn new(mount: Rc<Mount>, opts: Options) -> FuseFs {
        FuseFs {
            mount,
            opts,
            next_fh: Cell::new(1),
            files: Rc::new(RefCell::new(HashMap::new())),
            due: Rc::new(RefCell::new(HashSet::new())),
            dirs: RefCell::new(HashMap::new()),
            opened: RefCell::new(HashMap::new()),
            dev: Cell::new(None),
            notes: RefCell::new(Vec::new()),
            waiters: RefCell::new(HashMap::new()),
            held: RefCell::new(HashSet::new()),
            rollbacks: Cell::new(0),
        }
    }

    /// Drops the kernel's caches of every inode opened, once the mount
    /// learns of a rollback (D511): what they hold may be from the epochs
    /// it skipped. In a task of its own, which requests on those inodes
    /// don't wait for (the kernel locks their pages to drop them).
    pub fn after_rollback(&self) {
        let n = self.mount.rollbacks();
        if n == self.rollbacks.get() {
            return;
        }
        self.rollbacks.set(n);
        let inos: Vec<u64> = self.opened.borrow_mut().drain().map(|(i, _)| i).collect();
        if !self.opts.notify || inos.is_empty() {
            return;
        }
        let notes: Vec<Vec<u8>> = inos
            .into_iter()
            .filter_map(|i| self.nodeid(i).ok())
            .map(abi::inval_inode)
            .collect();
        match self.dev.get() {
            Some(dev) => {
                hyperstor_reactor::spawn(async move {
                    for n in notes {
                        let _ = hyperstor_reactor::fd::write(dev, n).await;
                    }
                });
            }
            None => self.notes.borrow_mut().extend(notes),
        }
    }

    /// Looks for rollbacks the mount learned of between requests (its
    /// renewals learn them), as long as `f` is served.
    pub async fn watch_rollbacks(f: std::rc::Weak<FuseFs>) {
        loop {
            hyperstor_reactor::time::sleep(Duration::from_millis(500)).await;
            match f.upgrade() {
                Some(f) => f.after_rollback(),
                None => return,
            }
        }
    }

    /// Learns the locks its session holds: a mount that resumed an
    /// earlier process's session (D499), so its closes let go of them.
    pub async fn load_held(&self) -> Result<(), Errno> {
        match self.call(&Creds::root(), Op::HeldLocks).await? {
            Answer::Locks(ls) => {
                let mut held = self.held.borrow_mut();
                for (ino, l) in ls {
                    held.insert((ino, l.owner.owner, l.flock));
                }
                Ok(())
            }
            _ => Err(Errno::Io),
        }
    }

    /// A lock call from the kernel's `fuse_lk_in`.
    fn lock_request(&self, l: &abi::LkIn) -> Result<LockRequest, Errno> {
        let want = match l.lk.typ {
            abi::F_RDLCK => Want::Read,
            abi::F_WRLCK => Want::Write,
            abi::F_UNLCK => Want::Unlock,
            _ => return Err(Errno::Inval),
        };
        if l.lk.start > l.lk.end {
            return Err(Errno::Inval);
        }
        Ok(LockRequest {
            owner: Owner {
                session: self.mount.session(),
                owner: l.owner,
            },
            flock: l.lk_flags & abi::LK_FLOCK != 0,
            want,
            start: l.lk.start,
            end: l.lk.end,
            pid: l.lk.pid,
        })
    }

    /// `GETLK`: the lock that would conflict, else the type `F_UNLCK`.
    async fn test_lock(&self, h: &abi::InHeader, l: &abi::LkIn) -> Result<Reply, Errno> {
        let r = self.lock_request(l)?;
        let o = Op::TestLock {
            ino: h.nodeid,
            lock: r,
        };
        let lk = match self.call(&Creds::root(), o).await? {
            Answer::Lock(None) => abi::FileLock {
                typ: abi::F_UNLCK,
                ..l.lk
            },
            Answer::Lock(Some(c)) => abi::FileLock {
                start: c.start,
                end: c.end.min(abi::OFFSET_MAX),
                typ: if c.write { abi::F_WRLCK } else { abi::F_RDLCK },
                pid: c.pid,
            },
            _ => return Err(Errno::Io),
        };
        let mut w = abi::Writer::default();
        lk.encode(&mut w);
        Ok(Reply::Data(w.0))
    }

    /// `SETLK` and `SETLKW`: one call, or (`wait`) calls until no other
    /// owner's lock conflicts, the kernel interrupts it, or the session
    /// ends (D498).
    async fn set_lock(&self, h: &abi::InHeader, l: &abi::LkIn, wait: bool) -> Result<Reply, Errno> {
        let r = self.lock_request(l)?;
        let ino = h.nodeid;
        if wait {
            // Before any await, so an INTERRUPT read after it finds it.
            self.waiters.borrow_mut().insert(
                h.unique,
                Waiter {
                    ino,
                    wake: None,
                    cancelled: false,
                },
            );
        }
        let mut pause = LOCK_WAIT_FIRST;
        let r = loop {
            let o = Op::SetLock { ino, lock: r };
            match self.call(&Creds::root(), o).await {
                Err(Errno::Again) if wait => {}
                other => break other,
            }
            let (tx, rx) = hyperstor_reactor::chan::oneshot();
            match self.waiters.borrow_mut().get_mut(&h.unique) {
                Some(w) if !w.cancelled => w.wake = Some(tx),
                _ => break Err(Errno::Again),
            }
            let _ = hyperstor_reactor::time::timeout(pause, rx.recv()).await;
            pause = (pause * 2).min(LOCK_WAIT_MOST);
            if self
                .waiters
                .borrow()
                .get(&h.unique)
                .is_none_or(|w| w.cancelled)
            {
                break Err(Errno::Again);
            }
        };
        let cancelled = wait
            && self
                .waiters
                .borrow_mut()
                .remove(&h.unique)
                .is_none_or(|w| w.cancelled);
        match r {
            Ok(_) => {
                let key = (ino, l.owner, r_flock(l));
                if l.lk.typ == abi::F_UNLCK {
                    self.wake(ino);
                } else {
                    self.held.borrow_mut().insert(key);
                }
                Ok(Reply::Data(Vec::new()))
            }
            Err(Errno::Again) if cancelled => Ok(Reply::Error(EINTR)),
            Err(e) => Err(e),
        }
    }

    /// Wakes the requests here waiting for a lock of `ino`: one of its
    /// locks was let go of here.
    fn wake(&self, ino: u64) {
        for w in self.waiters.borrow_mut().values_mut() {
            if w.ino == ino
                && let Some(tx) = w.wake.take()
            {
                let _ = tx.send(());
            }
        }
    }

    /// Lets go of `owner`'s locks of `ino` of one kind, if this mount may
    /// hold any: a close (`fcntl`'s) or a release (`flock`'s).
    async fn unlock_owner(&self, ino: u64, owner: u64, flock: bool) -> Result<(), Errno> {
        if !self.held.borrow().contains(&(ino, owner, flock)) {
            return Ok(());
        }
        let o = Op::Unlock { ino, owner, flock };
        self.call(&Creds::root(), o).await?;
        self.held.borrow_mut().remove(&(ino, owner, flock));
        self.wake(ino);
        Ok(())
    }

    /// `INTERRUPT`: a blocked lock request is answered `EINTR`. Others
    /// finish as they would.
    fn interrupt(&self, arg: &[u8]) -> Reply {
        let Some(unique) = abi::fh(arg) else {
            return Reply::None;
        };
        let mut w = self.waiters.borrow_mut();
        if let Some(w) = w.get_mut(&unique) {
            w.cancelled = true;
            if let Some(tx) = w.wake.take() {
                let _ = tx.send(());
            }
        }
        Reply::None
    }

    /// Writes notifications to the connection `dev` from now on.
    pub fn notify_to(&self, dev: std::os::fd::RawFd) {
        self.dev.set(Some(dev));
    }

    /// The notifications kept for want of a connection, oldest first.
    pub fn take_notes(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.notes.borrow_mut())
    }

    async fn notify(&self, note: Vec<u8>) {
        if !self.opts.notify {
            return;
        }
        match self.dev.get() {
            // One for an inode the kernel already let go of is refused
            // (ENOENT): nothing of it is cached.
            Some(dev) => {
                let _ = hyperstor_reactor::fd::write(dev, note).await;
            }
            None => self.notes.borrow_mut().push(note),
        }
    }

    /// An open's `open_flags` (F10): the page cache kept if nothing was
    /// committed to the file since this mount's last open of it, else
    /// dropped, and the kernel's attributes with it.
    async fn open_flags(&self, ino: u64, a: &Attr) -> u32 {
        let now = Stamp::of(a);
        let before = self.opened.borrow_mut().insert(ino, now);
        if before == Some(now) {
            return abi::FOPEN_KEEP_CACHE;
        }
        if let Ok(n) = self.nodeid(ino) {
            self.notify(abi::inval_attr(n)).await;
        }
        0
    }

    /// Commits `fh`'s writes once F5's time limit passes, unless they are
    /// committed before: armed by a write that leaves some pending.
    fn commit_later(&self, fh: u64, f: &Rc<OpenFile>) {
        if !f.pending() || !self.due.borrow_mut().insert(fh) {
            return;
        }
        let (files, due, f) = (self.files.clone(), self.due.clone(), f.clone());
        let after = self.opts.commit_after;
        hyperstor_reactor::spawn(async move {
            hyperstor_reactor::time::sleep(after).await;
            due.borrow_mut().remove(&fh);
            // Closed meanwhile: its close committed them.
            let open = files.borrow().get(&fh).is_some_and(|g| Rc::ptr_eq(g, &f));
            if open
                && f.pending()
                && let Err(e) = f.sync().await
            {
                eprintln!("hyperstor-fuse: commit of inode {}: {e:?}", f.ino());
            }
        });
    }

    pub fn mount(&self) -> &Rc<Mount> {
        &self.mount
    }

    /// Opens of files and directories held now.
    pub fn handles(&self) -> usize {
        self.files.borrow().len() + self.dirs.borrow().len()
    }

    /// A new handle, carrying this process's epoch and the open's mode
    /// byte (D488).
    fn fh(&self, mode: u8) -> u64 {
        let seq = self.next_fh.get();
        self.next_fh.set(seq + 1);
        (u64::from(self.opts.fh_epoch) << 48)
            | (u64::from(mode) << FH_SEQ_BITS)
            | (seq & ((1 << FH_SEQ_BITS) - 1))
    }

    /// Whether `fh`, unknown here, was answered by an earlier process
    /// serving this mount, and so is opened again (D488).
    fn answered_before(&self, fh: u64) -> bool {
        let (epoch, _) = fh_parts(fh);
        self.opts.fh_epoch != 0 && epoch != 0 && epoch != self.opts.fh_epoch
    }

    /// The open `fh` of inode `ino`: this process's, or one an earlier
    /// process answered, opened again in the mode it carries (D488). Its
    /// opener was checked then; it is opened as root, so a mode changed
    /// since doesn't take it away. Writes the earlier process hadn't
    /// committed when it died are lost, as at any client's crash (F5).
    ///
    /// A mapped mount's guest may have made the handle up: the session's
    /// record says whether the file was open so, and if not it is opened
    /// for the caller `h`, checked (D594).
    async fn open_file(&self, h: &abi::InHeader, fh: u64, ino: u64) -> Result<Rc<OpenFile>, Errno> {
        if let Ok(f) = self.file(fh) {
            return Ok(f);
        }
        let (_, mode) = fh_parts(fh);
        if !self.answered_before(fh) || mode & FH_DIR != 0 {
            return Err(Errno::BadF);
        }
        let acc = u32::from(mode) & O_ACCMODE;
        let (read, write) = (acc != O_WRONLY, acc != O_RDONLY);
        let f = if self.mount.mapped() {
            self.mount.reopen(&self.creds(h), ino, read, write).await?
        } else {
            self.mount.open(&Creds::root(), ino, read, write).await?
        };
        let f = Rc::new(f);
        // Two requests on the handle may have opened it together: the
        // first kept is the one.
        let kept = self
            .files
            .borrow_mut()
            .entry(fh)
            .or_insert(f.clone())
            .clone();
        // Not closed in a mapped mount: both took up the one open its
        // record has.
        if !Rc::ptr_eq(&kept, &f) && !self.mount.mapped() {
            let _ = f.close().await;
        }
        Ok(kept)
    }

    /// Commits every open's writes not yet committed: before the process
    /// serving the mount stops (D488). The first failure is answered,
    /// after every open was tried.
    pub async fn commit_all(&self) -> Result<(), Errno> {
        let opens: Vec<Rc<OpenFile>> = self.files.borrow().values().cloned().collect();
        let mut r = Ok(());
        for f in opens {
            if f.pending()
                && let Err(e) = f.sync().await
            {
                eprintln!("hyperstor-fuse: commit of inode {}: {e:?}", f.ino());
                r = r.and(Err(e));
            }
        }
        r
    }

    fn creds(&self, h: &abi::InHeader) -> Creds {
        Creds {
            uid: h.uid,
            gid: h.gid,
            groups: if self.opts.proc_groups {
                proc_groups(h.pid)
            } else {
                Vec::new()
            },
            // The server's to set, from the session (D490).
            checked: false,
            map: None,
        }
    }

    fn file(&self, fh: u64) -> Result<Rc<OpenFile>, Errno> {
        self.files.borrow().get(&fh).cloned().ok_or(Errno::BadF)
    }

    fn opens(&self, ino: u64) -> Vec<Rc<OpenFile>> {
        self.files
            .borrow()
            .values()
            .filter(|f| f.ino() == ino)
            .cloned()
            .collect()
    }

    /// `a` as the kernel should see it: its opens here learn it, and its
    /// size covers their writes not yet committed.
    fn seen(&self, ino: u64, mut a: Attr) -> Attr {
        for o in self.opens(ino) {
            o.learn(a.clone());
            a.size = a.size.max(o.size());
        }
        a
    }

    fn fuse_attr(&self, ino: u64, a: &Attr) -> abi::FuseAttr {
        abi::FuseAttr {
            ino,
            size: a.size,
            blocks: a.size.div_ceil(512),
            atime: a.atime.sec as u64,
            mtime: a.mtime.sec as u64,
            ctime: a.ctime.sec as u64,
            atimensec: a.atime.nsec,
            mtimensec: a.mtime.nsec,
            ctimensec: a.ctime.nsec,
            mode: a.mode(),
            nlink: a.nlink,
            uid: a.uid,
            gid: a.gid,
            rdev: a.rdev as u32,
            blksize: self.opts.max_write,
            flags: 0,
        }
    }

    fn entry_out(&self, ino: u64, a: &Attr) -> Result<abi::EntryOut, Errno> {
        let (ev, evn) = split_ttl(self.opts.entry_ttl);
        let (av, avn) = split_ttl(self.opts.attr_ttl);
        Ok(abi::EntryOut {
            nodeid: self.nodeid(ino)?,
            generation: 0,
            entry_valid: ev,
            attr_valid: av,
            entry_valid_nsec: evn,
            attr_valid_nsec: avn,
            attr: self.fuse_attr(ino, a),
        })
    }

    fn entry(&self, ino: u64, a: Attr) -> Reply {
        let a = self.seen(ino, a);
        let mut w = abi::Writer::default();
        match self.entry_out(ino, &a) {
            Ok(e) => e.encode(&mut w),
            Err(e) => return e.into(),
        }
        Reply::Data(w.0)
    }

    fn attr(&self, ino: u64, a: Attr) -> Reply {
        let a = self.seen(ino, a);
        let (av, avn) = split_ttl(self.opts.attr_ttl);
        let mut w = abi::Writer::default();
        abi::AttrOut {
            attr_valid: av,
            attr_valid_nsec: avn,
            attr: self.fuse_attr(ino, &a),
        }
        .encode(&mut w);
        Reply::Data(w.0)
    }

    /// Serves one request: `arg` is its opcode's own structure and
    /// `payload` what follows (names, a write's data).
    pub async fn handle(&self, h: &abi::InHeader, arg: &[u8], payload: &[u8]) -> Reply {
        self.after_rollback();
        // Its inode, for a request naming one (0: none).
        let mut h = *h;
        if h.nodeid != 0 {
            match self.node(h.nodeid) {
                Ok(ino) => h.nodeid = ino,
                Err(_) if matches!(h.opcode, op::FORGET) => return Reply::None,
                Err(e) => return e.into(),
            }
        }
        match self.serve(&h, arg, payload).await {
            Ok(r) => r,
            Err(e) => e.into(),
        }
    }

    async fn call(&self, creds: &Creds, o: Op) -> Result<Answer, Errno> {
        self.mount.call(creds, o).await
    }

    /// Its node ids' cipher, if they are encrypted (D594).
    pub fn ids(&self) -> Option<&Rc<crate::nodeid::NodeIds>> {
        self.opts.ids.as_ref()
    }

    /// The inode node id `nodeid` names (D551): `EXDEV` for another
    /// slot's.
    pub fn node(&self, nodeid: u64) -> Result<u64, Errno> {
        let nodeid = match &self.opts.ids {
            Some(ids) => ids.open(nodeid),
            None => nodeid,
        };
        match self.opts.slot {
            None => Ok(nodeid),
            Some(s) if nodeid >> NODE_BITS == u64::from(s) => Ok(nodeid & NODE_MASK),
            Some(_) => Err(Errno::XDev),
        }
    }

    /// Inode `ino`'s node id (D551); `EIO` for one past [`NODE_BITS`] in
    /// a slotted mount.
    pub fn nodeid(&self, ino: u64) -> Result<u64, Errno> {
        match self.opts.slot {
            None => Ok(ino),
            Some(s) if ino >> NODE_BITS == 0 => {
                let node = u64::from(s) << NODE_BITS | ino;
                Ok(match &self.opts.ids {
                    Some(ids) => ids.seal(node),
                    None => node,
                })
            }
            Some(_) => Err(Errno::Io),
        }
    }

    /// The node id of `name` in directory `dir` (a node id), looked up
    /// as root: for a [`crate::tree::Tree`]'s checks.
    pub async fn lookup_node(&self, dir: u64, name: &[u8]) -> Result<u64, Errno> {
        let o = Op::Lookup {
            parent: self.node(dir)?,
            name: name.to_vec(),
        };
        let (ino, _) = entry_of(self.call(&Creds::root(), o).await)?;
        self.nodeid(ino)
    }

    /// Directory `path` below the root (`a/b`), made as root where
    /// missing unless `make` is false: its node id. Where a
    /// [`crate::tree::Tree`] mounts a child over (D538, D551).
    pub async fn directory(&self, path: &str, make: bool) -> Result<u64, Errno> {
        let mut ino = hyperstor_fsmeta::ROOT;
        for part in path.split('/').filter(|p| !p.is_empty()) {
            let name = part.as_bytes().to_vec();
            let found = entry_of(
                self.call(
                    &Creds::root(),
                    Op::Lookup {
                        parent: ino,
                        name: name.clone(),
                    },
                )
                .await,
            );
            let (i, a) = match found {
                Err(Errno::NoEnt) if make => {
                    let o = Op::Mkdir {
                        parent: ino,
                        name: name.clone(),
                        perm: 0o755,
                    };
                    match entry_of(self.call(&Creds::root(), o).await) {
                        // Made meanwhile by another.
                        Err(Errno::Exist) => entry_of(
                            self.call(&Creds::root(), Op::Lookup { parent: ino, name })
                                .await,
                        )?,
                        r => r?,
                    }
                }
                r => r?,
            };
            if a.kind != Kind::Dir {
                return Err(Errno::NotDir);
            }
            ino = i;
        }
        self.nodeid(ino)
    }

    /// The entry of its root marked a submount (`FUSE_ATTR_SUBMOUNT`,
    /// D551): the answer to a lookup of the directory it is mounted
    /// over, so the guest's kernel mounts it there.
    pub async fn submount_entry(&self, h: &abi::InHeader) -> Reply {
        let root = hyperstor_fsmeta::ROOT;
        let a = match attr_of(self.call(&self.creds(h), Op::Getattr { ino: root }).await) {
            Ok(a) => self.seen(root, a),
            Err(e) => return e.into(),
        };
        match self.entry_out(root, &a) {
            Ok(mut out) => {
                out.attr.flags |= abi::ATTR_SUBMOUNT;
                let mut w = abi::Writer::default();
                out.encode(&mut w);
                Reply::Data(w.0)
            }
            Err(e) => e.into(),
        }
    }

    async fn serve(&self, h: &abi::InHeader, arg: &[u8], payload: &[u8]) -> Result<Reply, Errno> {
        let ino = h.nodeid;
        let name = || {
            abi::name(payload)
                .map(|(n, _)| n.to_vec())
                .ok_or(Errno::Inval)
        };
        let bad = || Errno::Inval;
        Ok(match h.opcode {
            // The kernel let go of the inode, and of its pages with it.
            op::FORGET => {
                self.opened.borrow_mut().remove(&ino);
                Reply::None
            }
            op::BATCH_FORGET => {
                let mut r = abi::Reader::new(payload);
                let n = abi::first_u32(arg).unwrap_or(0) as usize;
                let mut opened = self.opened.borrow_mut();
                for _ in 0..n.min(payload.len() / 16) {
                    let nodeid = r.u64();
                    let _nlookup = r.u64();
                    // Another slot's: its own mount forgets it (D551).
                    if let Ok(ino) = self.node(nodeid) {
                        opened.remove(&ino);
                    }
                }
                Reply::None
            }
            op::INTERRUPT => self.interrupt(arg),
            op::GETLK => {
                let l = abi::LkIn::decode(arg).ok_or_else(bad)?;
                self.test_lock(h, &l).await?
            }
            op::SETLK | op::SETLKW => {
                let l = abi::LkIn::decode(arg).ok_or_else(bad)?;
                self.set_lock(h, &l, h.opcode == op::SETLKW).await?
            }
            op::DESTROY => Reply::Data(Vec::new()),
            op::LOOKUP => {
                let o = Op::Lookup {
                    parent: ino,
                    name: name()?,
                };
                let (i, a) = entry_of(self.call(&self.creds(h), o).await)?;
                self.entry(i, a)
            }
            op::GETATTR => {
                let a = attr_of(self.call(&self.creds(h), Op::Getattr { ino }).await)?;
                self.attr(ino, a)
            }
            op::SETATTR => {
                let s = abi::SetattrIn::decode(arg).ok_or_else(bad)?;
                self.setattr(h, s).await?
            }
            op::READLINK => match self.call(&self.creds(h), Op::Readlink { ino }).await? {
                Answer::Bytes(t) => Reply::Data(t),
                _ => return Err(Errno::Io),
            },
            op::SYMLINK => {
                let (n, rest) = abi::name(payload).ok_or_else(bad)?;
                let (target, _) = abi::name(rest).ok_or_else(bad)?;
                let o = Op::Symlink {
                    parent: ino,
                    name: n.to_vec(),
                    target: target.to_vec(),
                };
                let (i, a) = entry_of(self.call(&self.creds(h), o).await)?;
                self.entry(i, a)
            }
            op::MKNOD | op::MKDIR => {
                let m = abi::MakeIn::decode(h.opcode, arg).ok_or_else(bad)?;
                let perm = (m.mode & 0o7777) as u16;
                let o = if h.opcode == op::MKDIR {
                    Op::Mkdir {
                        parent: ino,
                        name: name()?,
                        perm,
                    }
                } else {
                    Op::Mknod {
                        parent: ino,
                        name: name()?,
                        kind: kind_of(m.mode).ok_or_else(bad)?,
                        perm,
                        rdev: u64::from(m.rdev),
                    }
                };
                let (i, a) = entry_of(self.call(&self.creds(h), o).await)?;
                self.entry(i, a)
            }
            op::UNLINK | op::RMDIR => {
                let (parent, name) = (ino, name()?);
                let o = if h.opcode == op::RMDIR {
                    Op::Rmdir { parent, name }
                } else {
                    Op::Unlink { parent, name }
                };
                self.call(&self.creds(h), o).await?;
                Reply::Data(Vec::new())
            }
            op::RENAME | op::RENAME2 => {
                let r = abi::RenameIn::decode(h.opcode, arg).ok_or_else(bad)?;
                if r.flags & !(abi::RENAME_NOREPLACE | abi::RENAME_EXCHANGE) != 0 {
                    // RENAME_WHITEOUT: overlay filesystems' own.
                    return Err(Errno::Inval);
                }
                let (sname, rest) = abi::name(payload).ok_or_else(bad)?;
                let (dname, _) = abi::name(rest).ok_or_else(bad)?;
                let o = Op::Rename {
                    sparent: ino,
                    sname: sname.to_vec(),
                    dparent: self.node(r.newdir)?,
                    dname: dname.to_vec(),
                    flags: RenameFlags {
                        no_replace: r.flags & abi::RENAME_NOREPLACE != 0,
                        exchange: r.flags & abi::RENAME_EXCHANGE != 0,
                    },
                };
                self.call(&self.creds(h), o).await?;
                Reply::Data(Vec::new())
            }
            op::LINK => {
                let old = self.node(abi::fh(arg).ok_or_else(bad)?)?;
                let o = Op::Link {
                    ino: old,
                    parent: ino,
                    name: name()?,
                };
                // The server answers with the linked inode's attributes.
                let a = attr_of(self.call(&self.creds(h), o).await)?;
                self.entry(old, a)
            }
            op::OPEN => {
                let o = abi::OpenIn::decode(arg).ok_or_else(bad)?;
                let fh = self.open(h, ino, o.flags).await?;
                let a = self.file(fh)?.attr();
                let open_flags = self.open_flags(ino, &a).await;
                let mut w = abi::Writer::default();
                abi::OpenOut { fh, open_flags }.encode(&mut w);
                Reply::Data(w.0)
            }
            op::CREATE => {
                let m = abi::MakeIn::decode(h.opcode, arg).ok_or_else(bad)?;
                self.create(h, m, name()?).await?
            }
            op::READ => {
                let r = abi::IoIn::decode(arg).ok_or_else(bad)?;
                let f = self.open_file(h, r.fh, ino).await?;
                // A guest's kernel refuses this itself; a hostile one
                // would read what it may only write (D594).
                if self.mount.mapped() && !f.reading() {
                    return Err(Errno::BadF);
                }
                let size = self.opens(f.ino()).iter().map(|o| o.size()).max();
                let size = size.unwrap_or(0);
                Reply::Data(f.read_within(r.offset, u64::from(r.size), size).await?)
            }
            op::WRITE => {
                let r = abi::IoIn::decode(arg).ok_or_else(bad)?;
                let data = payload.get(..r.size as usize).ok_or_else(bad)?;
                let f = self.open_file(h, r.fh, ino).await?;
                f.write(r.offset, data).await?;
                self.commit_later(r.fh, &f);
                let mut w = abi::Writer::default();
                w.u32(r.size).zeros(4);
                Reply::Data(w.0)
            }
            op::FLUSH => {
                let fl = abi::ReleaseIn::decode(arg).ok_or_else(bad)?;
                let f = self.open_file(h, fl.fh, ino).await?;
                // Close-to-open (F6): what this open wrote is seen by
                // opens that follow its close.
                if f.pending() {
                    f.sync().await?;
                }
                // A process's close of a file lets go of its fcntl locks
                // of it (POSIX), whichever descriptor took them.
                self.unlock_owner(ino, fl.lock_owner, false).await?;
                Reply::Data(Vec::new())
            }
            op::FSYNC => {
                let f = self
                    .open_file(h, abi::fh(arg).ok_or_else(bad)?, ino)
                    .await?;
                f.sync().await?;
                Reply::Data(Vec::new())
            }
            op::RELEASE => {
                let rl = abi::ReleaseIn::decode(arg).ok_or_else(bad)?;
                let fh = rl.fh;
                if rl.release_flags & abi::RELEASE_FLOCK_UNLOCK != 0
                    && let Err(e) = self.unlock_owner(ino, rl.lock_owner, true).await
                {
                    eprintln!("hyperstor-fuse: flock unlock of inode {ino}: {e:?}");
                }
                let f = self.files.borrow_mut().remove(&fh);
                if let Some(f) = f {
                    // The kernel takes no answer to heart; the server's
                    // sweep ends what a lost close leaves (F11).
                    if let Err(e) = f.close().await {
                        eprintln!("hyperstor-fuse: close of inode {}: {e:?}", f.ino());
                    }
                } else if self.mount.mapped()
                    && self.answered_before(fh)
                    && fh_parts(fh).1 & FH_DIR == 0
                {
                    // An earlier process's, not used since: its record
                    // goes, or the handle would still open the file.
                    let acc = u32::from(fh_parts(fh).1) & O_ACCMODE;
                    let o = Op::Close {
                        ino,
                        writing: acc != O_RDONLY,
                        written: None,
                        reads: Some(acc != O_WRONLY),
                    };
                    let _ = self.call(&self.creds(h), o).await;
                }
                Reply::Data(Vec::new())
            }
            op::STATFS => {
                let mut w = abi::Writer::default();
                statfs_out(self.mount.statfs().await?).encode(&mut w);
                Reply::Data(w.0)
            }
            op::SETXATTR => {
                let s = abi::SetxattrIn::decode(arg).ok_or_else(bad)?;
                let (n, rest) = abi::name(payload).ok_or_else(bad)?;
                let value = rest.get(..s.size as usize).ok_or_else(bad)?;
                let how = match s.flags & (abi::XATTR_CREATE | abi::XATTR_REPLACE) {
                    0 => XattrSet::Either,
                    abi::XATTR_CREATE => XattrSet::Create,
                    abi::XATTR_REPLACE => XattrSet::Replace,
                    _ => return Err(Errno::Inval),
                };
                let o = Op::Setxattr {
                    ino,
                    name: n.to_vec(),
                    value: value.to_vec(),
                    how,
                };
                self.call(&self.creds(h), o).await?;
                Reply::Data(Vec::new())
            }
            op::GETXATTR | op::LISTXATTR => {
                let size = abi::first_u32(arg).ok_or_else(bad)? as usize;
                let value = if h.opcode == op::GETXATTR {
                    let o = Op::Getxattr { ino, name: name()? };
                    match self.call(&self.creds(h), o).await? {
                        Answer::Bytes(v) => v,
                        _ => return Err(Errno::Io),
                    }
                } else {
                    match self.call(&self.creds(h), Op::Listxattr { ino }).await? {
                        Answer::Names(names) => names
                            .into_iter()
                            .flat_map(|mut n| {
                                n.push(0);
                                n
                            })
                            .collect(),
                        _ => return Err(Errno::Io),
                    }
                };
                if size == 0 {
                    let mut w = abi::Writer::default();
                    w.u32(value.len() as u32).zeros(4);
                    Reply::Data(w.0)
                } else if value.len() > size {
                    Reply::Error(ERANGE)
                } else {
                    Reply::Data(value)
                }
            }
            op::REMOVEXATTR => {
                let o = Op::Removexattr { ino, name: name()? };
                self.call(&self.creds(h), o).await?;
                Reply::Data(Vec::new())
            }
            op::ACCESS => {
                let mask = abi::first_u32(arg).ok_or_else(bad)? as u16;
                self.call(&self.creds(h), Op::Access { ino, mask }).await?;
                Reply::Data(Vec::new())
            }
            op::OPENDIR => {
                let creds = self.creds(h);
                let mask = R_OK;
                self.call(&creds, Op::Access { ino, mask }).await?;
                let a = attr_of(self.call(&creds, Op::Getattr { ino }).await)?;
                if a.kind != Kind::Dir {
                    return Err(Errno::NotDir);
                }
                let fh = self.fh(FH_DIR);
                let d = Dir {
                    ino,
                    parent: a.parent,
                    creds,
                    cursors: HashMap::new(),
                };
                self.dirs.borrow_mut().insert(fh, d);
                let mut w = abi::Writer::default();
                abi::OpenOut { fh, open_flags: 0 }.encode(&mut w);
                Reply::Data(w.0)
            }
            op::READDIR => {
                let r = abi::IoIn::decode(arg).ok_or_else(bad)?;
                self.reopen_dir(h, r.fh, ino).await?;
                Reply::Data(self.readdir(r).await?)
            }
            op::RELEASEDIR => {
                let fh = abi::fh(arg).ok_or_else(bad)?;
                self.dirs.borrow_mut().remove(&fh);
                Reply::Data(Vec::new())
            }
            op::FSYNCDIR => Reply::Data(Vec::new()),
            op::FALLOCATE => {
                let r = abi::FallocateIn::decode(arg).ok_or_else(bad)?;
                self.open_file(h, r.fh, ino).await?;
                self.fallocate(h, ino, r).await?;
                Reply::Data(Vec::new())
            }
            _ => Reply::Error(abi::ENOSYS),
        })
    }

    async fn setattr(&self, h: &abi::InHeader, s: abi::SetattrIn) -> Result<Reply, Errno> {
        use abi::fattr;
        let ino = h.nodeid;
        let has = |b: u32| s.valid & b != 0;
        let set = SetAttr {
            mode: has(fattr::MODE).then_some((s.mode & 0o7777) as u16),
            uid: has(fattr::UID).then_some(s.uid),
            gid: has(fattr::GID).then_some(s.gid),
            size: has(fattr::SIZE).then_some(s.size),
            atime: set_time(
                has(fattr::ATIME_NOW),
                has(fattr::ATIME),
                s.atime,
                s.atimensec,
            ),
            mtime: set_time(
                has(fattr::MTIME_NOW),
                has(fattr::MTIME),
                s.mtime,
                s.mtimensec,
            ),
        };
        if set.size.is_some() {
            // A truncate keeps only what the committed size covers: what
            // the opens here wrote commits first.
            for o in self.opens(ino) {
                if o.pending() {
                    o.sync().await?;
                }
            }
        }
        let a = attr_of(self.call(&self.creds(h), Op::Setattr { ino, set }).await)?;
        Ok(self.attr(ino, a))
    }

    /// fallocate(2) (D507): a punched hole is deallocated through the
    /// metadata server, which fences it (D483); a zeroed range is a punch
    /// that may grow the file; plain fallocate only grows the size, as
    /// hsfs keeps no space for a file. Collapsing, inserting and
    /// unsharing ranges are refused.
    async fn fallocate(
        &self,
        h: &abi::InHeader,
        ino: u64,
        r: abi::FallocateIn,
    ) -> Result<(), Errno> {
        use abi::falloc::{KEEP_SIZE, PUNCH_HOLE, ZERO_RANGE};
        if r.mode & !(KEEP_SIZE | PUNCH_HOLE | ZERO_RANGE) != 0
            || (r.mode & PUNCH_HOLE != 0 && r.mode & KEEP_SIZE == 0)
        {
            return Err(Errno::NotSup);
        }
        if r.mode & PUNCH_HOLE != 0 && r.mode & ZERO_RANGE != 0 {
            return Err(Errno::Inval);
        }
        let end = r.offset.checked_add(r.length).ok_or(Errno::FBig)?;
        // As for a truncate: what the opens here wrote commits first, so
        // the cut covers it.
        for o in self.opens(ino) {
            if o.pending() {
                o.sync().await?;
            }
        }
        let creds = self.creds(h);
        let mut a = None;
        if r.mode & (PUNCH_HOLE | ZERO_RANGE) != 0 {
            let o = Op::Deallocate {
                ino,
                off: r.offset,
                len: r.length,
            };
            a = Some(attr_of(self.call(&creds, o).await)?);
        }
        if r.mode & KEEP_SIZE == 0 {
            let size = match &a {
                Some(a) => a.size,
                None => attr_of(self.call(&creds, Op::Getattr { ino }).await)?.size,
            };
            if end > size {
                let set = SetAttr {
                    size: Some(end),
                    ..SetAttr::default()
                };
                a = Some(attr_of(self.call(&creds, Op::Setattr { ino, set }).await)?);
            }
        }
        if let Some(a) = a {
            self.seen(ino, a);
        }
        Ok(())
    }

    async fn open(&self, h: &abi::InHeader, ino: u64, flags: u32) -> Result<u64, Errno> {
        let acc = flags & O_ACCMODE;
        let (read, write) = (acc != O_WRONLY, acc != O_RDONLY);
        let f = self.mount.open(&self.creds(h), ino, read, write).await?;
        let fh = self.fh(acc as u8);
        self.files.borrow_mut().insert(fh, Rc::new(f));
        Ok(fh)
    }

    async fn create(
        &self,
        h: &abi::InHeader,
        m: abi::MakeIn,
        name: Vec<u8>,
    ) -> Result<Reply, Errno> {
        let creds = self.creds(h);
        let parent = h.nodeid;
        let perm = (m.mode & 0o7777) as u16;
        let o = Op::Create {
            parent,
            name: name.clone(),
            perm,
        };
        let (ino, _) = match entry_of(self.call(&creds, o).await) {
            // Made by another meanwhile: opened, unless exclusive.
            Err(Errno::Exist) if m.flags & O_EXCL == 0 => {
                entry_of(self.call(&creds, Op::Lookup { parent, name }).await)?
            }
            r => r?,
        };
        let fh = self.open(h, ino, m.flags).await?;
        let a = self.file(fh)?.attr();
        // The entry answered carries its attributes: nothing to tell.
        self.opened.borrow_mut().insert(ino, Stamp::of(&a));
        let a = self.seen(ino, a);
        let mut w = abi::Writer::default();
        self.entry_out(ino, &a)?.encode(&mut w);
        abi::OpenOut { fh, open_flags: 0 }.encode(&mut w);
        Ok(Reply::Data(w.0))
    }

    /// A directory's open an earlier process answered (D488), opened again
    /// as root: its cursors are gone, so it reads from the start again to
    /// an offset it is asked for. No record is kept of directories' opens:
    /// a mapped mount's is a fresh one by the caller, checked (D594).
    async fn reopen_dir(&self, h: &abi::InHeader, fh: u64, ino: u64) -> Result<(), Errno> {
        if self.dirs.borrow().contains_key(&fh) || !self.answered_before(fh) {
            return Ok(());
        }
        if fh_parts(fh).1 & FH_DIR == 0 {
            return Err(Errno::BadF);
        }
        let creds = if self.mount.mapped() {
            let c = self.creds(h);
            self.call(&c, Op::Access { ino, mask: R_OK }).await?;
            c
        } else {
            Creds::root()
        };
        let a = attr_of(self.call(&creds, Op::Getattr { ino }).await)?;
        if a.kind != Kind::Dir {
            return Err(Errno::NotDir);
        }
        self.dirs.borrow_mut().entry(fh).or_insert(Dir {
            ino,
            parent: a.parent,
            creds,
            cursors: HashMap::new(),
        });
        Ok(())
    }

    /// One `readdir`: `.` at offset 1, `..` at 2, then the entries from
    /// 3, as many as fit in `r.size` bytes.
    async fn readdir(&self, r: abi::IoIn) -> Result<Vec<u8>, Errno> {
        let (ino, parent, creds, start) = {
            let dirs = self.dirs.borrow();
            let d = dirs.get(&r.fh).ok_or(Errno::BadF)?;
            let start = match r.offset {
                0..=2 => Some(None),
                off => d.cursors.get(&off).cloned().map(Some),
            };
            (d.ino, d.parent, d.creds.clone(), start)
        };
        let space = r.size as usize;
        let mut w = abi::Writer::default();
        let fits = |w: &abi::Writer, name: usize| w.0.len() + abi::Dirent::size(name) <= space;
        let dot = |w: &mut abi::Writer, off: u64, ino: u64, name: &[u8]| {
            abi::Dirent {
                ino,
                off,
                typ: 4,
                name: name.to_vec(),
            }
            .encode(w)
        };
        if r.offset == 0 {
            dot(&mut w, 1, ino, b".");
        }
        if r.offset <= 1 && fits(&w, 2) {
            dot(&mut w, 2, parent, b"..");
        }
        let mut off = r.offset.max(2);
        let mut cursor = match start {
            Some(c) => c,
            None => {
                // An offset from before the cursors kept: read again from
                // the start, past the entries it names.
                let mut skip = off - 2;
                let mut c = None;
                while skip > 0 {
                    let limit = skip.min(u64::from(READDIR_MAX)) as u32;
                    let (page, more) = self.page(&creds, ino, c, limit).await?;
                    skip -= page.len() as u64;
                    c = page.last().map(|e| e.cursor.clone());
                    if !more || page.is_empty() {
                        return Ok(w.0);
                    }
                }
                c
            }
        };
        let mut answered = Vec::new();
        'pages: loop {
            let room = space.saturating_sub(w.0.len()) / abi::Dirent::size(1);
            if room == 0 {
                break;
            }
            let limit = room.min(READDIR_MAX as usize) as u32;
            let (page, more) = self.page(&creds, ino, cursor.clone(), limit).await?;
            for e in &page {
                if !fits(&w, e.name.len()) {
                    break 'pages;
                }
                off += 1;
                abi::Dirent {
                    ino: e.ino,
                    off,
                    typ: e.kind.mode_bits() >> 12,
                    name: e.name.clone(),
                }
                .encode(&mut w);
                answered.push((off, e.cursor.clone()));
                cursor = Some(e.cursor.clone());
            }
            if !more || page.is_empty() {
                break;
            }
        }
        if let Some(d) = self.dirs.borrow_mut().get_mut(&r.fh) {
            if d.cursors.len() + answered.len() > CURSORS_KEPT {
                d.cursors.clear();
            }
            d.cursors.extend(answered);
        }
        Ok(w.0)
    }

    async fn page(
        &self,
        creds: &Creds,
        ino: u64,
        cursor: Option<Vec<u8>>,
        limit: u32,
    ) -> Result<(Vec<DirEntry>, bool), Errno> {
        let o = Op::Readdir { ino, cursor, limit };
        match self.call(creds, o).await? {
            Answer::Entries(e, more) => Ok((e, more)),
            _ => Err(Errno::Io),
        }
    }
}

/// Whether a lock call is `flock`'s.
fn r_flock(l: &abi::LkIn) -> bool {
    l.lk_flags & abi::LK_FLOCK != 0
}

/// `statfs`'s block size.
const STATFS_BLOCK: u64 = 4096;
/// The blocks a filesystem shows when nothing known limits it, and the
/// inodes it shows free: a nominal petabyte and 2^40 (§32.4).
const NOMINAL_BLOCKS: u64 = 1 << 38;
const NOMINAL_FILES: u64 = 1 << 40;

/// What `df` shows (29-hsfs.md §32.12, D561): `referenced` used, and a
/// size of that plus what its nearest limit leaves; a nominal petabyte
/// when nothing known limits it, or from a server from before. Inodes
/// used are its count, 2^40 more free.
fn statfs_out(s: Option<hyperstor_fsmeta::client::Statfs>) -> abi::StatfsOut {
    let used = s.map_or(0, |s| s.referenced.div_ceil(STATFS_BLOCK));
    let (blocks, free) = match s.and_then(|s| s.avail) {
        Some(avail) => {
            let free = avail / STATFS_BLOCK;
            (used.saturating_add(free), free)
        }
        None => (
            NOMINAL_BLOCKS.max(used),
            NOMINAL_BLOCKS.saturating_sub(used),
        ),
    };
    let files = s.and_then(|s| s.files).unwrap_or(0);
    abi::StatfsOut {
        blocks,
        bfree: free,
        bavail: free,
        files: files.saturating_add(NOMINAL_FILES),
        ffree: NOMINAL_FILES,
        bsize: STATFS_BLOCK as u32,
        namelen: 255,
        frsize: STATFS_BLOCK as u32,
    }
}

#[cfg(test)]
mod statfs_tests {
    use super::*;
    use hyperstor_fsmeta::client::Statfs;

    /// D561: used is `referenced`, the size that plus what the nearest
    /// limit leaves; a nominal petabyte otherwise; inodes counted, 2^40
    /// free.
    #[test]
    fn df_shows_referenced_and_the_room_left() {
        let s = statfs_out(Some(Statfs {
            referenced: 10 * 4096 + 1,
            avail: Some(5 * 4096 + 7),
            files: Some(3),
        }));
        assert_eq!((s.blocks, s.bfree, s.bavail), (16, 5, 5));
        assert_eq!((s.files, s.ffree), (3 + (1 << 40), 1 << 40));
        // At the limit: nothing free.
        let s = statfs_out(Some(Statfs {
            referenced: 8192,
            avail: Some(0),
            files: None,
        }));
        assert_eq!((s.blocks, s.bfree), (2, 0));
        assert_eq!((s.files, s.ffree), (1 << 40, 1 << 40));
        // Nothing known limits it, or a server from before.
        let s = statfs_out(Some(Statfs {
            referenced: 4096,
            avail: None,
            files: Some(1),
        }));
        assert_eq!((s.blocks, s.bfree), (1 << 38, (1 << 38) - 1));
        let s = statfs_out(None);
        assert_eq!(
            (s.blocks, s.bfree, s.files, s.ffree),
            (1 << 38, 1 << 38, 1 << 40, 1 << 40)
        );
    }
}
