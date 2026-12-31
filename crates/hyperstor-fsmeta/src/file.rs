//! A file open through a mount (H2c; 00-filesystem.md F5, F11;
//! 29-hsfs.md §32.4, §32.5): the open is a row in the session, the data
//! goes straight to storage nodes, and what was written commits as a size
//! at `fsync`, close or the open's [`OpenFile::sync`].
//!
//! Writes carry the data version the open, a getattr or a mark answered
//! (D483). One refused as `Truncated` (another client truncated the file)
//! learns the new version with a getattr and goes again: the data lands
//! under the new version, as a write after the truncate. A write that
//! ends past the file's high-water mark raises it first. Writes go under
//! the mount's head epoch; one refused as `Snapshotted` (a snapshot closed
//! that epoch) asks for the new head and goes again (D508). Reads go
//! through every epoch, from the oldest the inode's masks show, less
//! those a rollback skips (D523); they carry the mount's head too, and
//! one refused the same way learns the head and the skipped epochs and
//! goes again (D526). After a rollback an open learns its file's
//! attributes again before it reads or writes: `ESTALE` if the file is
//! gone.

use crate::attr::{Attr, Kind, Time};
use crate::client::Mount;
use crate::data::FileData;
use crate::errno::Errno;
use crate::perm::Creds;
use crate::session::Written;
use crate::wire::{Answer, Op};
use hyperstor_client::ClientError;
use hyperstor_proto::Code;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// Times a write learns a newer data version and goes again before it
/// gives up (`EIO`): truncates racing it.
const VERSION_TRIES: u32 = 8;

/// One open of a file through a mount.
pub struct OpenFile {
    mount: Rc<Mount>,
    creds: Creds,
    ino: u64,
    read: bool,
    write: bool,
    data: Cell<FileData>,
    attr: RefCell<Attr>,
    /// What was written since the last commit, under `data`'s version.
    written: Cell<Option<Written>>,
    closed: Cell<bool>,
    /// Its mount's rollbacks when it last learned the file's attributes
    /// (D523).
    rollbacks: Cell<u64>,
    /// Its file went in a rollback: `ESTALE` from now on.
    stale: Cell<bool>,
}

fn attr(a: Result<Answer, Errno>) -> Result<Attr, Errno> {
    match a? {
        Answer::Attr(a) | Answer::Entry(_, a) => Ok(a),
        _ => Err(Errno::Io),
    }
}

fn io(e: ClientError) -> Errno {
    eprintln!("hyperstor-fsmeta: file data: {e}");
    Errno::Io
}

impl Mount {
    /// Opens file `ino` as `creds`, for reading, writing or both.
    pub async fn open(
        self: &Rc<Self>,
        creds: &Creds,
        ino: u64,
        read: bool,
        write: bool,
    ) -> Result<OpenFile, Errno> {
        self.open_by(creds, ino, read, write, Op::Open { ino, read, write })
            .await
    }

    /// Takes up an open of `ino` an earlier process answered, in a mapped
    /// mount (D594): unchecked if the session's record has it, else a
    /// fresh open as `creds`.
    pub async fn reopen(
        self: &Rc<Self>,
        creds: &Creds,
        ino: u64,
        read: bool,
        write: bool,
    ) -> Result<OpenFile, Errno> {
        self.open_by(creds, ino, read, write, Op::Reopen { ino, read, write })
            .await
    }

    async fn open_by(
        self: &Rc<Self>,
        creds: &Creds,
        ino: u64,
        read: bool,
        write: bool,
        op: Op,
    ) -> Result<OpenFile, Errno> {
        let a = attr(self.call(creds, op).await)?;
        let data = (a.kind == Kind::File)
            .then_some(a.layout)
            .flatten()
            .and_then(|l| FileData::of(self.info(), ino, &l))
            .map(|d| self.reading(d));
        let Some(mut data) = data else {
            // Closed again: the open is useless without data.
            let _ = self
                .call(
                    creds,
                    Op::Close {
                        ino,
                        writing: write,
                        written: None,
                        reads: self.mapped().then_some(read),
                    },
                )
                .await;
            return Err(Errno::Inval);
        };
        data.version = a.data_version;
        data.epoch = self.epoch();
        // A snapshot's data: the versions up to its epoch (D510); the
        // filesystem's, read as of the head this mount knows (D526).
        match self.snapshot() {
            Some(s) => data.upto = s,
            None => data.check = true,
        }

        Ok(OpenFile {
            mount: self.clone(),
            creds: creds.clone(),
            ino,
            read,
            write,
            data: Cell::new(data),
            attr: RefCell::new(a),
            written: Cell::new(None),
            closed: Cell::new(false),
            rollbacks: Cell::new(self.rollbacks()),
            stale: Cell::new(false),
        })
    }
}

impl OpenFile {
    pub fn ino(&self) -> u64 {
        self.ino
    }

    /// The file's attributes as this open last learned them.
    pub fn attr(&self) -> Attr {
        self.attr.borrow().clone()
    }

    /// The file's size as this open sees it: the last one learned, or
    /// the end of its own writes since.
    pub fn size(&self) -> u64 {
        let size = self.attr.borrow().size;
        self.written.get().map_or(size, |w| w.end.max(size))
    }

    fn check(&self) -> Result<(), Errno> {
        if self.closed.get() {
            return Err(Errno::BadF);
        }
        // A snapshot's mount ends when the snapshot is deleted (D519):
        // its data may go once every mount had time to learn that.
        if self.mount.snapshot().is_some() && self.mount.is_gone() {
            return Err(Errno::Stale);
        }
        if self.stale.get() {
            return Err(Errno::Stale);
        }
        Ok(())
    }

    /// After a rollback its mount learned of (D523): the file's
    /// attributes learned again, its writes not yet committed dropped
    /// with its old data version; `ESTALE` once the file is gone.
    async fn fresh(&self) -> Result<(), Errno> {
        let now = self.mount.rollbacks();
        if self.rollbacks.get() == now {
            return Ok(());
        }
        let ino = self.ino;
        match attr(self.mount.call(&self.creds, Op::Getattr { ino }).await) {
            Ok(a) => self.learn(a),
            Err(Errno::NoEnt) | Err(Errno::Stale) => {
                self.stale.set(true);
                return Err(Errno::Stale);
            }
            Err(e) => return Err(e),
        }
        self.rollbacks.set(now);
        Ok(())
    }

    /// Whether its file went in a rollback (D523).
    pub fn is_stale(&self) -> bool {
        self.stale.get()
    }

    /// Whether it wrote anything not yet committed.
    pub fn pending(&self) -> bool {
        self.written.get().is_some()
    }

    /// Whether it was opened for reading.
    pub fn reading(&self) -> bool {
        self.read
    }

    /// Whether it was opened for writing.
    pub fn writing(&self) -> bool {
        self.write
    }

    /// Learns the file's attributes and data version again: from a
    /// getattr made elsewhere on its mount. Its writes not yet committed
    /// are dropped if the version moved on.
    pub fn learn(&self, a: Attr) {
        let mut d = self.data.get();
        if d.version != a.data_version {
            // What was written under the older version commits nothing.
            self.written.set(None);
            d.version = a.data_version;
            self.data.set(d);
        }
        *self.attr.borrow_mut() = a;
    }

    /// Reads up to `len` bytes at `off`, fewer at the end of the file.
    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, Errno> {
        self.read_within(off, len, self.size()).await
    }

    /// Reads up to `len` bytes at `off`, fewer past `size`: the file's
    /// size as its mount sees it, other opens' writes included.
    pub async fn read_within(&self, off: u64, len: u64, size: u64) -> Result<Vec<u8>, Errno> {
        self.check()?;
        let rolled = self.rollbacks.get() != self.mount.rollbacks();
        self.fresh().await?;
        // Learned again after a rollback: the size the caller had is
        // from before it.
        let mut size = if rolled { self.size() } else { size };
        let client = self.mount.client();
        for _ in 0..VERSION_TRIES {
            let len = len.min(size.saturating_sub(off));
            if len == 0 {
                return Ok(Vec::new());
            }
            let mut d = self.mount.reading(self.data.get());
            d.epoch = self.mount.epoch();
            let hidden = self.attr.borrow().hidden.clone();
            match d
                .read_skipping(client, off, len, &hidden, self.mount.skipped())
                .await
            {
                Ok(b) => return Ok(b),
                // A snapshot or a rollback since the head this mount
                // knows (D526): learned, and read again.
                Err(ClientError::Server {
                    code: Code::Snapshotted,
                    ..
                }) => {
                    let before = self.mount.rollbacks();
                    self.mount.learn_epoch().await?;
                    if self.mount.rollbacks() != before {
                        self.fresh().await?;
                        size = self.size();
                    }
                }
                Err(e) => return Err(io(e)),
            }
        }
        Err(Errno::Io)
    }

    /// Writes `data` at `off`.
    pub async fn write(&self, off: u64, data: &[u8]) -> Result<(), Errno> {
        self.check()?;
        if !self.write {
            return Err(Errno::BadF);
        }
        if data.is_empty() {
            return Ok(());
        }
        let end = off.checked_add(data.len() as u64).ok_or(Errno::FBig)?;
        let client = self.mount.client();
        for _ in 0..VERSION_TRIES {
            self.fresh().await?;
            if end > self.attr.borrow().mark {
                let ino = self.ino;
                let a = attr(self.mount.call(&self.creds, Op::Mark { ino, end }).await)?;
                self.learn(a);
            }
            let mut d = self.mount.reading(self.data.get());
            d.epoch = self.mount.epoch();
            let hidden = self.attr.borrow().hidden.clone();
            match d
                .write_skipping(client, off, data, &hidden, self.mount.skipped())
                .await
            {
                Ok(()) => {
                    let mut w = self.written.get().unwrap_or(Written {
                        end: 0,
                        version: d.version,
                        mtime: Time::default(),
                    });
                    w.end = w.end.max(end);
                    w.mtime = Time::now();
                    self.written.set(Some(w));
                    return Ok(());
                }
                Err(ClientError::Server {
                    code: Code::Truncated,
                    ..
                }) => {
                    let ino = self.ino;
                    let a = attr(self.mount.call(&self.creds, Op::Getattr { ino }).await)?;
                    self.learn(a);
                }
                Err(ClientError::Server {
                    code: Code::Snapshotted,
                    ..
                }) => {
                    self.mount.learn_epoch().await?;
                }
                Err(e) => return Err(io(e)),
            }
        }
        Err(Errno::Io)
    }

    /// Commits what was written (`fsync`): the size grows to cover it.
    /// The file's attributes.
    pub async fn sync(&self) -> Result<Attr, Errno> {
        self.check()?;
        let ino = self.ino;
        let committing = self.written.get();
        let a = match committing {
            Some(written) => attr(
                self.mount
                    .call(&self.creds, Op::Commit { ino, written })
                    .await,
            )?,
            None => attr(self.mount.call(&self.creds, Op::Getattr { ino }).await)?,
        };
        // Writes made while the commit was on its way (its time limit's,
        // F5, runs beside them) stay to be committed: each moves the
        // record on, its mtime at least.
        if self.written.get() == committing {
            self.written.set(None);
        }
        self.learn(a.clone());
        Ok(a)
    }

    /// Closes the open, committing what it wrote. The file's attributes.
    pub async fn close(&self) -> Result<Attr, Errno> {
        // Stale after a rollback removed its inode (D511): closed all the
        // same, so its open record goes, and said so.
        if self.stale.get() && !self.closed.replace(true) {
            let op = Op::Close {
                ino: self.ino,
                writing: self.write,
                written: None,
                reads: self.mount.mapped().then_some(self.read),
            };
            let _ = self.mount.call(&self.creds, op).await;
            return Err(Errno::Stale);
        }
        self.check()?;
        self.closed.set(true);
        let op = Op::Close {
            ino: self.ino,
            writing: self.write,
            written: self.written.take(),
            reads: self.mount.mapped().then_some(self.read),
        };
        attr(self.mount.call(&self.creds, op).await)
    }
}
