//! The metadata server (D469): clients' calls over `hyperstor-rpc`
//! (D468), sessions renewed and swept, and heartbeats to the map service
//! (D475).
//!
//! A plain thread accepts connections and hands them in turn to reactor
//! threads, each with its own cluster client and filesystems. A
//! connection begins as a storage node's does (`Hello`, TLS where the
//! cluster's mode asks for it, the client's host) and then carries
//! `FsCall`s, each answered on its own as it finishes.
//!
//! Every call but a mount names a session, which must be live and the
//! caller's: the same client instance, from the same host. A server keeps
//! the sessions it has seen with their expiry, and reads one from the
//! table only once that has passed, so most calls check nothing remote.
//! A session another server renewed is read again; one that another
//! ended can only have expired first (sweeps wait [`SWEEP_GRACE`] past
//! the expiry), or have been unmounted by its own client.
//!
//! The first reactor also heartbeats and sweeps: every filesystem's
//! sessions past their time (and [`SWEEP_GRACE`]) are ended, their
//! clients blocklisted, their opens dropped and the files only they held
//! reclaimed, and orphans no session holds are reclaimed. Servers sweep
//! side by side; the transactions keep them from doing anything twice.

use crate::attr::{self, Attr};
use crate::data::FileData;
use crate::errno;
use crate::idmap::{Extent, IdMap, SharedGroup};
use crate::lock::Owner;
use crate::wire::{Answer, Op, READDIR_MAX, Request, encode_answer};
use crate::{Creds, Errno, Fs, FsError, ROOT, Result, Session, now_ms, snapdel};
use hyperstor_api::sealing::Sealing;
use hyperstor_client::Client;
use hyperstor_client::rpc::{self, Frame, TlsIdentity};
use hyperstor_kv::Store;
use hyperstor_map::{ClusterMap, DataTls};
use hyperstor_pki::seal::{Access, Capability};
use hyperstor_proto::space::FsRoom;
use hyperstor_proto::{Code, FS_PUNCH_VERSION, FS_QUOTA_VERSION, Msg};
use hyperstor_reactor::chan::{Sender, channel};
use hyperstor_reactor::net::TcpStream;
use hyperstor_reactor::spawn;
use hyperstor_reactor::time::sleep;
use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A session's time-to-live (F7): a client renews it every third of it.
pub const SESSION_TTL: Duration = Duration::from_secs(30);
/// How long a mount waits for the map service to have a leader to ask
/// (D590): an election takes a second or two.
const LEADER_WAIT: Duration = Duration::from_secs(5);
/// How long past its expiry a sweep leaves a session: the servers'
/// clocks may differ by this much without ending a live one.
pub const SWEEP_GRACE: Duration = Duration::from_secs(2);
/// How often a server heartbeats (D475).
pub const HEARTBEAT: Duration = Duration::from_secs(3);
/// How often the first reactor sweeps.
pub const SWEEP: Duration = Duration::from_secs(10);
/// How long a snapshot's view is served before the server checks again
/// that the snapshot wasn't deleted (D519).
const VIEW_CHECK: Duration = Duration::from_secs(2);
/// How long a server keeps a snapshot's deletion to itself between
/// renewals (D520): another takes it over after.
const DELETION_CLAIM: Duration = Duration::from_secs(60);
/// How long a capability a server seals for itself lasts (D520).
const OWN_CAPABILITY: Duration = Duration::from_secs(600);
/// How often a server looks for a rollback to do (D523): mounts pause
/// from when one is asked for until it ends, so it starts soon.
const ROLLBACK_LOOK: Duration = Duration::from_secs(1);
/// How long a server keeps a rollback to itself between the steps it
/// takes (D523): another takes it over after.
const ROLLBACK_CLAIM: Duration = Duration::from_secs(60);
/// Orphans reclaimed per filesystem per sweep.
const ORPHANS_PER_SWEEP: usize = 256;
/// Times a truncate finishes an earlier one's cut before it gives up
/// (D483): another truncate may start one meanwhile.
const CUT_TRIES: u32 = 4;
/// Truncates fenced again per filesystem per sweep (D483).
const CUTS_PER_SWEEP: usize = 64;
/// The stack of each reactor thread. A request's futures, from a
/// session's begin through a kv read to its RPC, outgrow the 2 MiB
/// default of a spawned thread in a debug build.
const REACTOR_STACK: usize = 8 << 20;

/// How a server runs.
#[derive(Clone)]
pub struct Options {
    /// Its certificate's id, as it heartbeats (D475).
    pub id: String,
    /// Where it listens.
    pub listen: SocketAddr,
    /// Where clients reach it, as the map lists it: `listen` (with the
    /// port bound) unless that is a wildcard address.
    pub advertise: Option<SocketAddr>,
    /// The map service's members.
    pub meta: Vec<SocketAddr>,
    pub reactors: usize,
    /// The store filesystems' tables are in: `hyperstor_kv::FS_STORE`.
    pub store: u64,
    pub ttl: Duration,
    pub heartbeat: Duration,
    pub sweep: Duration,
    /// Its identity on the data path (D25, D476): answered with, and
    /// called with. None: unauthenticated, for a cluster in mode `off`.
    pub identity: Option<TlsIdentity>,
    /// The sealing keys it seals capabilities with (D363), kept current
    /// by [`hyperstor_api::sealing::start`]. None, or none held yet: mounts
    /// get no capability, and pools that require one serve them nothing.
    pub sealing: Option<Arc<Sealing>>,
}

impl Options {
    pub fn new(id: &str, listen: SocketAddr, meta: Vec<SocketAddr>) -> Options {
        Options {
            id: id.to_string(),
            listen,
            advertise: None,
            meta,
            reactors: 2,
            store: hyperstor_kv::FS_STORE,
            ttl: SESSION_TTL,
            heartbeat: HEARTBEAT,
            sweep: SWEEP,
            identity: None,
            sealing: None,
        }
    }
}

/// A running server: stopped when told, or dropped.
pub struct Server {
    addr: SocketAddr,
    /// Where the accepting thread is woken to stop: the bound address,
    /// on loopback where that is a wildcard.
    wake: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Server {
    /// Binds, connects every reactor to the cluster, and starts serving.
    pub fn start(o: Options) -> std::result::Result<Server, String> {
        let listener = TcpListener::bind(o.listen).map_err(|e| format!("{}: {e}", o.listen))?;
        let bound = listener.local_addr().map_err(|e| e.to_string())?;
        let addr = o.advertise.unwrap_or(bound);
        if addr.ip().is_unspecified() {
            return Err(format!(
                "listening on {bound}: name the address clients reach it at"
            ));
        }
        let stop = Arc::new(AtomicBool::new(false));
        let instance = hyperstor_client::random_u64().max(1);
        let rooms: Arc<Mutex<Rooms>> = Arc::default();
        let mut to = Vec::new();
        let mut threads = Vec::new();
        for n in 0..o.reactors.max(1) {
            let (tx, rx) = channel::<std::net::TcpStream>();
            let (ready, up) = std::sync::mpsc::channel();
            let o = o.clone();
            let stop = stop.clone();
            let rooms = rooms.clone();
            let thread = std::thread::Builder::new()
                .name(format!("fsmeta-{n}"))
                .stack_size(REACTOR_STACK)
                .spawn(move || {
                    hyperstor_reactor::block_on(async move {
                        let id = hyperstor_client::random_u64() | 1;
                        let client = match Client::connect_members_with(
                            o.meta.clone(),
                            id,
                            instance,
                            o.identity.clone(),
                        )
                        .await
                        {
                            Ok(c) => c,
                            Err(e) => {
                                let _ = ready.send(Err(format!("map service: {e}")));
                                return;
                            }
                        };
                        if let Some(i) = &o.identity {
                            client.set_identity(i.clone());
                        }
                        let _ = ready.send(Ok(()));
                        // For the life of the thread: filesystems borrow it.
                        let store: &'static Store =
                            Box::leak(Box::new(Store::open(client, o.store)));
                        let local = Rc::new(Local {
                            store,
                            fss: RefCell::default(),
                            views: RefCell::default(),
                            deleting: RefCell::default(),
                            rolling: RefCell::default(),
                            flattening: RefCell::default(),
                            sessions: RefCell::default(),
                            rooms,
                            files: RefCell::default(),
                            o: o.clone(),
                            addr,
                        });
                        if n == 0 {
                            spawn(heartbeats(local.clone(), stop.clone()));
                            spawn(sweeps(local.clone(), stop.clone()));
                            spawn(rollbacks(local.clone(), stop.clone()));
                        } else {
                            spawn(follow_map(local.clone(), stop.clone()));
                        }
                        let mut rx = rx;
                        while let Some(s) = rx.recv().await {
                            spawn(serve_conn(local.clone(), TcpStream::from_std(s)));
                        }
                    })
                })
                .map_err(|e| e.to_string())?;
            threads.push(thread);
            up.recv()
                .map_err(|_| "a reactor thread stopped".to_string())??;
            to.push(tx);
        }
        let flag = stop.clone();
        threads.push(std::thread::spawn(move || {
            let mut next = 0;
            for s in listener.incoming() {
                if flag.load(Ordering::Relaxed) {
                    break;
                }
                let Ok(s) = s else { continue };
                let _ = s.set_nodelay(true);
                if to[next % to.len()].send(s).is_err() {
                    break;
                }
                next += 1;
            }
            // Dropping the senders ends every reactor's loop, and with it
            // its connections.
        }));
        let mut wake = bound;
        if wake.ip().is_unspecified() {
            wake.set_ip(match wake {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        Ok(Server {
            addr,
            wake,
            stop,
            threads,
        })
    }

    /// Where clients reach it.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops serving and waits for its threads: its connections close.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        if self.stop.swap(true, Ordering::Relaxed) {
            return;
        }
        // Wakes the accepting thread.
        let _ = std::net::TcpStream::connect(self.wake);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.halt();
    }
}

/// A session as this reactor last read it.
#[derive(Clone)]
struct Seen {
    client: u64,
    host: String,
    readonly: bool,
    checked: bool,
    map: Option<Rc<IdMap>>,
    expires_ms: u64,
}

/// One reactor's state.
struct Local {
    store: &'static Store,
    fss: RefCell<HashMap<u128, Rc<Fs<'static>>>>,
    /// Snapshots' views, by filesystem and epoch (D510), and when each
    /// was last found not deleted: a snapshot never changes, but may go
    /// (D519).
    views: RefCell<HashMap<(u128, u64), View>>,
    /// Filesystems whose snapshot deletion this reactor is working on.
    deleting: RefCell<std::collections::HashSet<u128>>,
    /// Filesystems this reactor is rolling back, or freeing the skipped
    /// versions of (D523).
    rolling: RefCell<std::collections::HashSet<u128>>,
    /// Clones this reactor is flattening (D532).
    flattening: RefCell<std::collections::HashSet<u128>>,
    sessions: RefCell<HashMap<(u128, u64), Seen>>,
    /// What `df` shows in each filesystem's mounts (D561), by id, as the
    /// map service last sent it with a heartbeat's answer, and its
    /// version: every reactor's.
    rooms: Arc<Mutex<Rooms>>,
    /// Each filesystem's inodes (D557), and when they were read: a
    /// `statfs` reads them at most every [`FILES_FRESH`].
    files: RefCell<HashMap<u128, (Option<u64>, Instant)>>,
    o: Options,
    addr: SocketAddr,
}

/// The rooms' version (0: none yet), and the rooms by filesystem.
type Rooms = (u64, HashMap<u128, FsRoom>);

/// How long a filesystem's count of inodes answers `statfs` (D557): a
/// count reads every range of its table.
const FILES_FRESH: Duration = Duration::from_secs(2);

/// A snapshot's view and when it was last found not deleted.
type View = (Rc<Fs<'static>>, Instant);

/// Who called, as its connection says.
#[derive(Clone)]
struct Caller {
    /// Its client instance, from `Hello`: what the blocklist names.
    instance: u64,
    /// Its host: its certificate's, or the name it gave.
    host: String,
}

impl Local {
    fn client(&self) -> &Rc<Client> {
        self.store.client()
    }

    fn map(&self) -> Rc<ClusterMap> {
        self.client().map()
    }

    /// Filesystem `id`, opened once per reactor; `ENOENT` if there is none.
    async fn fs(&self, id: u128) -> Result<Rc<Fs<'static>>> {
        if let Some(f) = self.fss.borrow().get(&id) {
            return Ok(f.clone());
        }
        let Some(f) = Fs::open(self.store, id).await? else {
            return Err(Errno::NoEnt.into());
        };
        let f = Rc::new(f);
        self.fss.borrow_mut().insert(id, f.clone());
        Ok(f)
    }

    /// The view of `fs`'s snapshot `epoch` (D510); `ESTALE` if it has
    /// none, or it was deleted (D519), which a view kept finds within
    /// [`VIEW_CHECK`].
    async fn view(&self, fs: &Fs<'static>, fs_id: u128, epoch: u64) -> Result<Rc<Fs<'static>>> {
        if let Some((v, at)) = self.views.borrow().get(&(fs_id, epoch))
            && at.elapsed() < VIEW_CHECK
        {
            return Ok(v.clone());
        }
        let Some(s) = fs.snapshot_at(epoch).await? else {
            self.views.borrow_mut().remove(&(fs_id, epoch));
            return Err(Errno::Stale.into());
        };
        let v = Rc::new(fs.at_snapshot(&s));
        self.views
            .borrow_mut()
            .insert((fs_id, epoch), (v.clone(), Instant::now()));
        Ok(v)
    }

    /// Whether `op` would make bytes or inodes (D558): a new inode, a
    /// high-water mark raised, or a file grown by `setattr` (as
    /// `fallocate` grows one). Overwrites, deletes, truncates, links and
    /// renames don't, so space can always be freed.
    async fn grows(&self, fs: &Fs<'static>, op: &Op) -> Result<bool> {
        Ok(match op {
            Op::Mknod { .. } | Op::Create { .. } | Op::Mkdir { .. } | Op::Symlink { .. } => true,
            Op::Mark { ino, end } => *end > fs.getattr(*ino).await?.mark,
            Op::Setattr { ino, set } => match set.size {
                Some(size) => size > fs.getattr(*ino).await?.size,
                None => false,
            },
            _ => false,
        })
    }

    /// Filesystem `fs`'s inodes (D557), read again once older than
    /// [`FILES_FRESH`].
    async fn files_of(&self, fs: &Fs<'static>) -> Result<Option<u64>> {
        let id = fs.info().id;
        if let Some(&(n, at)) = self.files.borrow().get(&id)
            && at.elapsed() < FILES_FRESH
        {
            return Ok(n);
        }
        let n = fs.files().await?;
        self.files.borrow_mut().insert(id, (n, Instant::now()));
        Ok(n)
    }

    /// Answers `op` from snapshot view `v` (D510), read only; `None` for
    /// those of the session, answered as for the filesystem as it is.
    /// Locks are taken and given back with nothing kept: nothing in a
    /// snapshot changes for them to guard.
    async fn snapshot_call(&self, v: &Fs<'static>, c: &Creds, op: &Op) -> Result<Option<Answer>> {
        Ok(Some(match op {
            Op::Renew
            | Op::Unmount
            | Op::HeldLocks
            | Op::Head
            | Op::Skipped
            | Op::Info
            | Op::Children
            | Op::Statfs
            | Op::Snapshot { .. } => {
                return Ok(None);
            }
            Op::Getattr { ino } => Answer::Attr(v.getattr(*ino).await?),
            Op::Access { ino, mask } => {
                v.access(c, *ino, *mask).await?;
                Answer::Done
            }
            Op::Lookup { parent, name } => {
                let (ino, a) = v.lookup(c, *parent, name).await?;
                Answer::Entry(ino, a)
            }
            Op::Readdir { ino, cursor, limit } => {
                let limit = (*limit).clamp(1, READDIR_MAX) as usize;
                let (entries, more) = v.readdir(c, *ino, cursor.as_deref(), limit).await?;
                Answer::Entries(entries, more)
            }
            Op::Readlink { ino } => Answer::Bytes(v.readlink(*ino).await?),
            Op::Getxattr { ino, name } => Answer::Bytes(v.getxattr(c, *ino, name).await?),
            Op::Listxattr { ino } => Answer::Names(v.listxattr(c, *ino).await?),
            Op::Open {
                ino,
                read: _,
                write: false,
            } => {
                v.access(c, *ino, 4).await?;
                Answer::Attr(v.getattr(*ino).await?)
            }
            // The snapshot's view has no record of opens: checked again
            // (D594).
            Op::Reopen {
                ino, write: false, ..
            } => {
                v.access(c, *ino, 4).await?;
                Answer::Attr(v.getattr(*ino).await?)
            }
            Op::Close { ino, .. } => Answer::Attr(v.getattr(*ino).await?),
            Op::TestLock { .. } => Answer::Lock(None),
            Op::SetLock { .. } | Op::Unlock { .. } => Answer::Done,
            _ => return Err(Errno::RoFs.into()),
        }))
    }

    /// Session `sid` of filesystem `fs_id`, live and `who`'s; `ESTALE`
    /// otherwise.
    async fn session(&self, fs: &Fs<'static>, fs_id: u128, sid: u64, who: &Caller) -> Result<Seen> {
        let now = now_ms();
        let cached = self
            .sessions
            .borrow()
            .get(&(fs_id, sid))
            // Another client's, cached before a resume moved it here
            // (D499): read again.
            .filter(|s| s.expires_ms >= now && s.client == who.instance)
            .cloned();
        let seen = match cached {
            Some(s) => s,
            None => match fs.session(sid).await? {
                Some(s) if s.live(now) => {
                    let seen = Seen {
                        client: s.client,
                        host: s.host,
                        readonly: s.readonly,
                        checked: s.checked,
                        map: s.map,
                        expires_ms: s.expires_ms,
                    };
                    self.sessions
                        .borrow_mut()
                        .insert((fs_id, sid), seen.clone());
                    seen
                }
                _ => {
                    self.sessions.borrow_mut().remove(&(fs_id, sid));
                    return Err(Errno::Stale.into());
                }
            },
        };
        if seen.client != who.instance || seen.host != who.host {
            return Err(Errno::Stale.into());
        }
        Ok(seen)
    }

    /// A capability for filesystem `fs`'s data (D363), for `who` until
    /// `expires_ms`: empty without a sealing key.
    fn seal(&self, fs: &Fs<'static>, readonly: bool, who: &Caller, expires_ms: u64) -> Vec<u8> {
        self.seal_branch(fs, fs.info().branch(), readonly, who, expires_ms)
    }

    /// A clone's read-only capabilities for the branches it reads
    /// through, in its chain's order (D530): none for a filesystem that
    /// isn't one, or without a sealing key.
    fn seal_through(&self, fs: &Fs<'static>, who: &Caller, expires_ms: u64) -> Vec<Vec<u8>> {
        if self.o.sealing.is_none() {
            return Vec::new();
        }
        fs.info()
            .chain()
            .iter()
            .map(|(b, _)| self.seal_branch(fs, *b, true, who, expires_ms))
            .collect()
    }

    fn seal_branch(
        &self,
        fs: &Fs<'static>,
        branch: u32,
        readonly: bool,
        who: &Caller,
        expires_ms: u64,
    ) -> Vec<u8> {
        let Some(s) = &self.o.sealing else {
            return Vec::new();
        };
        let map = self.map();
        let info = fs.info();
        let cap = Capability {
            tenant: map.volume_tenant(info.tenant, info.project),
            lineage: info.lineage,
            branch,
            access: if readonly {
                Access::Read
            } else {
                Access::ReadWrite
            },
            instance: who.instance,
            host: who.host.clone(),
            expires_unix: expires_ms.div_ceil(1000),
        };
        s.keys().seal(&cap).unwrap_or_default()
    }

    /// Resumes session `id` for `who` (D499): a session of the same host,
    /// mounted the same way and not ended, whose client is blocklisted
    /// first, so the process that held it can't write after its locks
    /// pass on. `ESTALE` otherwise: the caller mounts anew.
    async fn resume(
        &self,
        fs: &Fs<'static>,
        id: u64,
        who: &Caller,
        readonly: bool,
        checked: bool,
        map: Option<&IdMap>,
    ) -> Result<Session> {
        // The same owner and groups; its extents stay those it was
        // mounted with (D591).
        let whose = |m: &IdMap| (m.owner.clone(), m.groups.clone());
        let s = match fs.session(id).await? {
            Some(s)
                if !s.ended
                    && s.host == who.host
                    && s.readonly == readonly
                    && s.checked == checked
                    && s.map.as_deref().map(whose) == map.map(whose) =>
            {
                s
            }
            _ => return Err(Errno::Stale.into()),
        };
        if s.client != who.instance && s.client != 0 {
            self.client().blocklist(&[s.client]).await.map_err(|e| {
                eprintln!(
                    "hyperstor-fsmeta: resuming session {id:x}: blocklisting client {:x}: {e}",
                    s.client
                );
                FsError::from(Errno::Io)
            })?;
        }
        fs.rebind_session(id, s.client, who.instance, self.o.ttl)
            .await
    }

    /// Its copy of a filesystem dropped if `info`, as listed, differs:
    /// opened again when next asked for.
    fn as_listed(&self, info: &crate::FsInfo) {
        let stale = self
            .fss
            .borrow()
            .get(&info.id)
            .is_some_and(|f| f.info() != info);
        if stale {
            self.fss.borrow_mut().remove(&info.id);
        }
    }

    /// Filesystem `id` as stored, its copy here replaced if its record
    /// changed: a clone's chain goes when it is flattened (D532), and a
    /// mount must not be told it reads through a parent any more.
    async fn fresh(&self, id: u128) -> Result<Rc<Fs<'static>>> {
        let had = self.fs(id).await?;
        if had.info().chain().is_empty() {
            return Ok(had);
        }
        let Some(f) = Fs::open(self.store, id).await? else {
            self.fss.borrow_mut().remove(&id);
            return Err(Errno::NoEnt.into());
        };
        if f.info() == had.info() {
            return Ok(had);
        }
        let f = Rc::new(f);
        self.fss.borrow_mut().insert(id, f.clone());
        Ok(f)
    }

    /// Asks the map service's leader, waiting up to [`LEADER_WAIT`] for
    /// one: an election mustn't fail a mount.
    async fn ask_leader(
        &self,
        ask: &Msg,
    ) -> std::result::Result<rpc::Reply, hyperstor_client::ClientError> {
        let until = std::time::Instant::now() + LEADER_WAIT;
        loop {
            match self.client().call_meta(ask).await {
                Err(_) if std::time::Instant::now() < until => {
                    sleep(Duration::from_millis(100)).await;
                }
                r => return r,
            }
        }
    }

    /// Owner `name`'s map with `groups` shared, from the map service
    /// (D591): `EACCES` for an owner it doesn't have or a group it won't
    /// share, `EIO` while it doesn't answer.
    async fn owner(&self, name: &str, groups: &[SharedGroup]) -> Result<IdMap> {
        let refused = |why: String, e: Errno| {
            eprintln!(
                "hyperstor-fsmeta: {}: a mount for owner {name:?}: {why}",
                self.o.id
            );
            Err(e.into())
        };
        let ask = Msg::FsOwner {
            name: name.to_string(),
            groups: groups.iter().map(|g| g.stored).collect(),
        };
        let extents = match self.ask_leader(&ask).await {
            Ok((Msg::FsOwnerOk { extents }, _)) => extents,
            Ok((
                Msg::Error {
                    code: Code::Denied,
                    detail,
                    ..
                },
                _,
            )) => {
                return refused(detail, Errno::Acces);
            }
            Ok((Msg::Error { detail, .. }, _)) => return refused(detail, Errno::Io),
            Ok((m, _)) => return refused(format!("{m:?}"), Errno::Io),
            Err(e) => return refused(e.to_string(), Errno::Io),
        };
        let map = IdMap {
            owner: name.to_string(),
            extents: extents
                .iter()
                .map(|&(guest, stored, len)| Extent { guest, stored, len })
                .collect(),
            groups: groups.to_vec(),
        };
        match map.check() {
            Ok(()) => Ok(map),
            Err(why) => refused(why.into(), Errno::Inval),
        }
    }

    /// Whether a mount of `fs` must say whose its ids are
    /// (`idmap=required`, D590), as the map service has it now; `EIO`
    /// while it doesn't answer.
    async fn ids_required(&self, fs: &Fs<'static>) -> Result<bool> {
        let info = fs.info();
        let mut at = vec![info.id];
        // Its parents, which it inherits from, the nearest first (D537).
        if info.project != 0 && info.name.contains('/') {
            let mut above: Vec<_> = Fs::list(self.store)
                .await?
                .into_iter()
                .filter(|p| {
                    p.tenant == info.tenant
                        && p.project == info.project
                        && info
                            .name
                            .strip_prefix(&p.name)
                            .is_some_and(|rest| rest.starts_with('/'))
                })
                .collect();
            above.sort_by_key(|p| std::cmp::Reverse(p.name.len()));
            at.extend(above.iter().map(|p| p.id));
        }
        let ask = Msg::FsIdmap {
            tenant: self.map().volume_tenant(info.tenant, info.project),
            project: info.project,
            fs: at,
        };
        match self.ask_leader(&ask).await {
            Ok((Msg::FsIdmapOk { required }, _)) => Ok(required),
            // A map service from before the property: it has none set.
            Ok((
                Msg::Error {
                    code: Code::Invalid,
                    ..
                },
                _,
            )) => Ok(false),
            r => {
                eprintln!(
                    "hyperstor-fsmeta: {}: whether {:032x} has idmap=required: {r:?}",
                    self.o.id, info.id
                );
                Err(Errno::Io.into())
            }
        }
    }

    /// Answers one call.
    async fn call(&self, r: Request, who: &Caller) -> Result<Answer> {
        let fs = match r.op {
            Op::Mount { .. } | Op::MountMapped { .. } | Op::MountPassthrough { .. } | Op::Info => {
                self.fresh(r.fs).await?
            }
            _ => self.fs(r.fs).await?,
        };
        let mount = match &r.op {
            Op::Mount {
                readonly,
                checked,
                resume,
            }
            | Op::MountPassthrough {
                readonly,
                checked,
                resume,
            } => Some((*readonly, *checked, *resume, None)),
            Op::MountMapped {
                readonly,
                checked,
                resume,
                owner,
                groups,
            } => Some((*readonly, *checked, *resume, Some((owner, groups)))),
            _ => None,
        };
        if let Some((readonly, checked, resume, owner)) = mount {
            let map = self.map();
            let info = fs.info();
            // F12: the host's realms (D251, D259).
            if !map.host_may_attach(&who.host, map.volume_tenant(info.tenant, info.project)) {
                return Err(Errno::Acces.into());
            }
            if matches!(r.op, Op::Mount { .. }) && self.ids_required(&fs).await? {
                eprintln!(
                    "hyperstor-fsmeta: {}: {} may not mount {:032x}: it has idmap=required, and the mount names neither an owner nor passthrough",
                    self.o.id, who.host, r.fs
                );
                return Err(Errno::Acces.into());
            }
            let ids = match owner {
                Some((o, g)) => Some(Rc::new(self.owner(o, g).await?)),
                None => None,
            };
            // A clone mounts once its copy is done (D509).
            if fs.copying().await? {
                return Err(Errno::Again.into());
            }
            // Before a session is made: `EBUSY` while a rollback holds the
            // root (D523), and the mount asks again.
            let mut root = fs.getattr(ROOT).await?;
            let s = if resume != 0 {
                self.resume(&fs, resume, who, readonly, checked, ids.as_deref())
                    .await?
            } else {
                loop {
                    let sid = hyperstor_client::random_u64().max(1);
                    match fs
                        .begin_session(
                            sid,
                            who.instance,
                            &who.host,
                            readonly,
                            checked,
                            ids.clone(),
                            self.o.ttl,
                        )
                        .await
                    {
                        Err(FsError::Errno(Errno::Exist)) => continue,
                        r => break r?,
                    }
                }
            };
            self.sessions.borrow_mut().insert(
                (r.fs, s.id),
                Seen {
                    client: s.client,
                    host: s.host.clone(),
                    readonly,
                    checked,
                    map: s.map.clone(),
                    expires_ms: s.expires_ms,
                },
            );
            if let Some(m) = &s.map {
                m.show(&mut root);
            }
            return Ok(Answer::Mounted {
                session: s.id,
                expires_ms: s.expires_ms,
                ttl_ms: self.o.ttl.as_millis() as u64,
                info: fs.info().clone(),
                root,
                capability: self.seal(&fs, readonly, who, s.expires_ms),
                through: self.seal_through(&fs, who, s.expires_ms),
            });
        }
        let seen = self.session(&fs, r.fs, r.session, who).await?;
        let map = seen.map.clone();
        let mut a = self.serve(fs, r, who, seen).await?;
        // A mapped VM sees its own ids, whatever is answered (D592).
        if let (Some(m), Answer::Attr(a) | Answer::Entry(_, a)) = (map, &mut a) {
            m.show(a);
        }
        Ok(a)
    }

    /// Answers one call of live session `seen`, which mounted `fs`; ids in
    /// the answer as stored.
    async fn serve(
        &self,
        fs: Rc<Fs<'static>>,
        mut r: Request,
        who: &Caller,
        seen: Seen,
    ) -> Result<Answer> {
        // The session's, never the request's (D490, D592).
        r.creds.checked = seen.checked;
        if let Some(m) = &seen.map {
            r.creds = r.creds.mapped(m, seen.checked);
            if let Op::Setattr { set, .. } = &mut r.op {
                m.take(set)?;
            }
        }
        if seen.readonly && r.op.changes() {
            return Err(Errno::RoFs.into());
        }
        // A snapshot's view: mounted read only (D510). Unmounted as any.
        if let Some(epoch) = r.snapshot
            && !matches!(r.op, Op::Unmount)
        {
            if !seen.readonly {
                return Err(Errno::RoFs.into());
            }
            let v = match self.view(&fs, r.fs, epoch).await {
                Ok(v) => v,
                // Its snapshot deleted (D519): the session ends at its
                // next renewal, as an unmount does, not by expiring,
                // which would blocklist a client other mounts may share.
                Err(e) if e == Errno::Stale.into() && matches!(r.op, Op::Renew) => {
                    self.sessions.borrow_mut().remove(&(r.fs, r.session));
                    fs.end_session(r.session, None).await?;
                    for ino in fs.drop_session(r.session).await? {
                        self.reclaim(&fs, ino).await?;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            // Deleted while read: its versions may be gone (D519, D514).
            let gone = |e: FsError| match e {
                FsError::Kv(hyperstor_kv::KvError::TooOld) => Errno::Stale.into(),
                e => e,
            };
            if let Some(a) = self
                .snapshot_call(&v, &r.creds, &r.op)
                .await
                .map_err(gone)?
            {
                return Ok(a);
            }
        }
        // Over a quota (D558): nothing that makes bytes or inodes.
        if self.map().fs_over_quota.contains(&r.fs) && self.grows(&fs, &r.op).await? {
            return Err(Errno::DQuot.into());
        }
        let c = &r.creds;
        let sid = r.session;
        Ok(match r.op {
            Op::Mount { .. } | Op::MountMapped { .. } | Op::MountPassthrough { .. } => {
                unreachable!("answered above")
            }
            Op::Renew => {
                let s = fs.renew_session(sid, self.o.ttl).await?;
                if let Some(seen) = self.sessions.borrow_mut().get_mut(&(r.fs, sid)) {
                    seen.expires_ms = s.expires_ms;
                }
                Answer::Renewed {
                    expires_ms: s.expires_ms,
                    capability: self.seal(&fs, seen.readonly, who, s.expires_ms),
                    through: self.seal_through(&fs, who, s.expires_ms),
                }
            }
            Op::Unmount => {
                self.sessions.borrow_mut().remove(&(r.fs, sid));
                fs.end_session(sid, None).await?;
                for ino in fs.drop_session(sid).await? {
                    self.reclaim(&fs, ino).await?;
                }
                Answer::Done
            }
            Op::Getattr { ino } => {
                Answer::Attr(self.settled(&fs, ino, fs.getattr(ino).await?).await?)
            }
            Op::Access { ino, mask } => {
                fs.access(c, ino, mask).await?;
                Answer::Done
            }
            Op::Lookup { parent, name } => {
                let (ino, a) = fs.lookup(c, parent, &name).await?;
                Answer::Entry(ino, a)
            }
            Op::Mknod {
                parent,
                name,
                kind,
                perm,
                rdev,
            } => {
                let (ino, a) = fs.mknod(c, parent, &name, kind, perm, rdev).await?;
                Answer::Entry(ino, a)
            }
            Op::Create { parent, name, perm } => {
                let (ino, a) = fs.create(c, parent, &name, perm).await?;
                Answer::Entry(ino, a)
            }
            Op::Mkdir { parent, name, perm } => {
                let (ino, a) = fs.mkdir(c, parent, &name, perm).await?;
                Answer::Entry(ino, a)
            }
            Op::Symlink {
                parent,
                name,
                target,
            } => {
                let (ino, a) = fs.symlink(c, parent, &name, &target).await?;
                Answer::Entry(ino, a)
            }
            Op::Link { ino, parent, name } => Answer::Attr(fs.link(c, ino, parent, &name).await?),
            Op::Unlink { parent, name } => {
                fs.unlink(c, parent, &name).await?;
                Answer::Done
            }
            Op::Rmdir { parent, name } => {
                fs.rmdir(c, parent, &name).await?;
                Answer::Done
            }
            Op::Rename {
                sparent,
                sname,
                dparent,
                dname,
                flags,
            } => {
                fs.rename(c, sparent, &sname, dparent, &dname, flags)
                    .await?;
                Answer::Done
            }
            Op::Readdir { ino, cursor, limit } => {
                let limit = limit.clamp(1, READDIR_MAX) as usize;
                let (entries, more) = fs.readdir(c, ino, cursor.as_deref(), limit).await?;
                Answer::Entries(entries, more)
            }
            Op::Readlink { ino } => Answer::Bytes(fs.readlink(ino).await?),
            Op::Setattr { ino, set } => {
                let mut tries = 0;
                let a = loop {
                    match fs.setattr(c, ino, &set).await {
                        // An earlier truncate's cut first.
                        Err(e) if e == Errno::Again.into() && tries < CUT_TRIES => {
                            tries += 1;
                            let pending = fs.getattr(ino).await?;
                            self.fence_cut(&fs, ino, &pending).await?;
                        }
                        Err(e) if e == Errno::Again.into() => return Err(Errno::Io.into()),
                        r => break r?,
                    }
                };
                // A truncate answers once writes under the older data
                // version are fenced and the chunks past it cut (D483);
                // a sweep fences again any this doesn't finish.
                Answer::Attr(self.settled(&fs, ino, a).await?)
            }
            Op::Deallocate { ino, off, len } => {
                // Every primary the punch reaches must fence a range: an
                // older one could never finish its cut, and truncates
                // would wait on it.
                let a = fs.getattr(ino).await?;
                if let Some(layout) = a.layout {
                    let end = off.saturating_add(len).min(a.size);
                    let data = FileData::of(fs.info(), ino, &layout)
                        .ok_or_else(|| errno::corrupt("a file with a layout no node places"))?;
                    if off < end
                        && !data
                            .cut_served(self.client(), off, end, a.mark, FS_PUNCH_VERSION)
                            .await
                            .map_err(|_| Errno::Io)?
                    {
                        return Err(Errno::NotSup.into());
                    }
                }
                let mut tries = 0;
                let a = loop {
                    match fs.deallocate(c, ino, off, len).await {
                        // An earlier cut first.
                        Err(e) if e == Errno::Again.into() && tries < CUT_TRIES => {
                            tries += 1;
                            let pending = fs.getattr(ino).await?;
                            self.fence_cut(&fs, ino, &pending).await?;
                        }
                        Err(e) if e == Errno::Again.into() => return Err(Errno::Io.into()),
                        r => break r?,
                    }
                };
                Answer::Attr(self.settled(&fs, ino, a).await?)
            }
            Op::Mark { ino, end } => {
                let a = fs.raise_mark(sid, ino, end).await?;
                Answer::Attr(self.settled(&fs, ino, a).await?)
            }
            Op::TestLock { ino, lock } => Answer::Lock(fs.test_lock(sid, ino, &lock).await?),
            Op::SetLock { ino, lock } => {
                // A kernel locks what it has open; a mapped VM may name
                // any inode, and would hold up another owner's (D592).
                if c.map.is_some() && lock.want != crate::lock::Want::Unlock {
                    let a = fs.getattr(ino).await?;
                    if !crate::perm::allowed(c, &a, 4) && !crate::perm::allowed(c, &a, 2) {
                        return Err(Errno::Acces.into());
                    }
                }
                fs.set_lock(sid, ino, &lock).await?;
                Answer::Done
            }
            Op::Unlock { ino, owner, flock } => {
                let owner = Owner {
                    session: sid,
                    owner,
                };
                fs.unlock_owner(ino, owner, flock).await?;
                Answer::Done
            }
            Op::HeldLocks => Answer::Locks(fs.held_locks(sid).await?),
            Op::Head => Answer::Epoch(fs.settle_snapshot(self.client()).await?.epoch),
            Op::Info => Answer::Info(fs.info().clone()),
            Op::Children => Answer::Children(crate::info::children(
                fs.info(),
                &Fs::list(self.store).await?,
            )),
            Op::Statfs => {
                let room = self.rooms.lock().expect("rooms").1.get(&r.fs).copied();
                Answer::Statfs {
                    referenced: room.map_or(0, |r| r.referenced),
                    avail: room.and_then(|r| r.avail),
                    files: self.files_of(&fs).await?,
                }
            }
            Op::Skipped => Answer::Head {
                epoch: fs.settle_snapshot(self.client()).await?.epoch,
                skipped: fs.skipped().await?,
            },
            Op::Snapshot { name } => match fs.snapshot(&name).await? {
                Some(s) => Answer::Epoch(s.epoch),
                None => return Err(Errno::NoEnt.into()),
            },
            Op::Getxattr { ino, name } => Answer::Bytes(fs.getxattr(c, ino, &name).await?),
            Op::Listxattr { ino } => Answer::Names(fs.listxattr(c, ino).await?),
            Op::Setxattr {
                ino,
                name,
                value,
                how,
            } => {
                fs.setxattr(c, ino, &name, &value, how).await?;
                Answer::Done
            }
            Op::Removexattr { ino, name } => {
                fs.removexattr(c, ino, &name).await?;
                Answer::Done
            }
            Op::Open { ino, read, write } => {
                let a = fs.open_file(c, sid, ino, read, write).await?;
                Answer::Attr(self.settled(&fs, ino, a).await?)
            }
            Op::Reopen { ino, read, write } => {
                // Any other mount's guest is trusted with its handles
                // (D489), and opens again as root.
                if c.map.is_none() {
                    return Err(Errno::Inval.into());
                }
                let a = fs.reopen_file(c, sid, ino, read, write).await?;
                Answer::Attr(self.settled(&fs, ino, a).await?)
            }
            Op::Commit { ino, written } => {
                Answer::Attr(fs.commit_written(sid, ino, &written).await?)
            }
            Op::Close {
                ino,
                writing,
                written,
                reads,
            } => {
                let a = fs
                    .close_file(sid, ino, writing, written.as_ref(), reads)
                    .await?;
                // The last open of a file without links: it goes now
                // (F11), unless another session still holds it.
                if a.nlink == 0 {
                    self.reclaim(&fs, ino).await?;
                }
                Answer::Attr(a)
            }
        })
    }

    /// Finishes deleting `fs`'s snapshot being deleted, if no other
    /// server holds the work (D519, D520): its data freed, then its row,
    /// hold and mark removed. Renews its claim before each file, and
    /// stops if another server took it over.
    async fn free_deleted(&self, fs: &Fs<'static>) -> Result<()> {
        let me = self.client().instance;
        let claim = async || {
            let now = now_ms();
            let until = now + DELETION_CLAIM.as_millis() as u64;
            fs.claim_deletion(me, now, until).await
        };
        // Not while versions a rollback skips are left (D523): a merge
        // could go into one about to be dropped.
        if fs.skipped_left().await? {
            return Ok(());
        }
        // Mounts of it learn it is gone at their next renewal, and stop
        // reading files they have open, before any of its data goes.
        match fs.deleting().await? {
            Some(d) if now_ms() >= d.marked_ms + self.o.ttl.as_millis() as u64 => {}
            _ => return Ok(()),
        }
        let Some(d) = claim().await? else {
            return Ok(());
        };
        let s = d.snapshot;
        if fs.deletion_pending(&s).await? {
            let expires = std::cell::Cell::new(0u64);
            let go_on = async || {
                if claim().await?.is_none_or(|d| d.snapshot.epoch != s.epoch) {
                    return Ok(false);
                }
                // Its own capability for the data, renewed well before
                // it expires.
                if expires.get() < now_ms() + OWN_CAPABILITY.as_millis() as u64 / 2 {
                    let until = now_ms() + OWN_CAPABILITY.as_millis() as u64;
                    self.show_own_capability(fs, until).await;
                    expires.set(until);
                }
                Ok(true)
            };
            if !snapdel::free(fs, self.client(), &s, &self.o.id, go_on).await? {
                return Ok(());
            }
        }
        fs.end_deletion(&s).await?;
        eprintln!(
            "hyperstor-fsmeta: {}: filesystem {}: snapshot {} deleted",
            self.o.id,
            fs.info().name,
            String::from_utf8_lossy(&s.name)
        );
        Ok(())
    }

    /// Does `fs`'s rollback, if no other server holds the work (D523),
    /// then drops the versions it skips. Holds its claim through each
    /// step, and stops if another server took it over.
    async fn roll_back(&self, fs: &Fs<'static>) -> Result<()> {
        let me = self.client().instance;
        let hold = ROLLBACK_CLAIM.as_millis() as u64;
        let now = now_ms();
        if let Some(r) = fs.claim_rollback(me, now, now + hold).await? {
            let name = String::from_utf8_lossy(&r.snapshot.name).into_owned();
            let began = Instant::now();
            if !fs.roll_back(self.client(), r, me, hold).await? {
                return Ok(());
            }
            eprintln!(
                "hyperstor-fsmeta: {}: filesystem {}: rolled back to snapshot {name} in {:?}",
                self.o.id,
                fs.info().name,
                began.elapsed()
            );
        }
        if fs.rolling().await?.is_none() && fs.skipped_left().await? {
            let until = now_ms() + OWN_CAPABILITY.as_millis() as u64;
            self.show_own_capability(fs, until).await;
            if fs.free_skipped(self.client()).await? {
                eprintln!(
                    "hyperstor-fsmeta: {}: filesystem {}: versions a rollback skipped dropped",
                    self.o.id,
                    fs.info().name
                );
            }
        }
        Ok(())
    }

    /// Shows the storage nodes a capability for `fs`'s data sealed for
    /// this server's own client, until `until_ms` (D520): what pools
    /// that require capabilities serve a dataset's chunks to. None
    /// without a sealing key, as for mounts. A clone's are for the
    /// branches it reads through too, which a flatten copies (D532):
    /// read-write, as the server may hold one for them already.
    async fn show_own_capability(&self, fs: &Fs<'static>, until_ms: u64) {
        let c = self.client();
        let who = Caller {
            instance: c.instance,
            host: c.host(),
        };
        let mut branches = vec![fs.info().branch()];
        branches.extend(fs.info().chain().iter().map(|(b, _)| *b));
        for b in branches {
            let sealed = self.seal_branch(fs, b, false, &who, until_ms);
            if !sealed.is_empty() {
                c.show_capability(fs.info().lineage, b, sealed).await;
            }
        }
    }

    /// Does `fs`'s flatten's next steps, if no other server holds the
    /// work (D532): the copy, the chain dropped, the copies freed, and,
    /// once mounts had time to learn, the origin told.
    async fn flatten(&self, fs: &Fs<'static>) -> Result<()> {
        let me = self.client().instance;
        let expires = std::cell::Cell::new(0u64);
        // Its own capabilities for the data, renewed well before they
        // expire.
        let renew = async || {
            if expires.get() < now_ms() + OWN_CAPABILITY.as_millis() as u64 / 2 {
                let until = now_ms() + OWN_CAPABILITY.as_millis() as u64;
                self.show_own_capability(fs, until).await;
                expires.set(until);
            }
        };
        let began = Instant::now();
        let done = fs
            .flatten(
                self.client(),
                me,
                ROLLBACK_CLAIM.as_millis() as u64,
                self.o.ttl.as_millis() as u64,
                &self.o.id,
                renew,
            )
            .await?;
        if done {
            eprintln!(
                "hyperstor-fsmeta: {}: filesystem {}: flattened, the last step in {:?}",
                self.o.id,
                fs.info().name,
                began.elapsed()
            );
        }
        Ok(())
    }

    /// Sends the fences of `ino`'s pending cut, as `a` has it, and ends
    /// the cut once every one is answered (D483).
    async fn fence_cut(&self, fs: &Fs<'static>, ino: u64, a: &Attr) -> Result<()> {
        fs.fence_cut(self.client(), ino, a, &self.o.id).await
    }

    /// Reclaims orphan `ino` (F11), its data first (D483): fenced from
    /// byte 0 under a new data version, so no write lands after, then the
    /// inode removed. Whether it went; a failed fence leaves it for the
    /// sweep.
    async fn reclaim(&self, fs: &Fs<'static>, ino: u64) -> Result<bool> {
        for _ in 0..CUT_TRIES {
            let Some(a) = fs.reclaim_cut(ino).await? else {
                break;
            };
            self.fence_cut(fs, ino, &a).await?;
            if a.cut.is_some_and(|(_, from)| from == 0) && a.cut_end == attr::CUT_TO_END {
                break;
            }
        }
        fs.reclaim(ino).await
    }

    /// `a`, `ino`'s attributes, once a pending cut is done (D483): a
    /// writer takes its data version from an open, a getattr or a mark,
    /// and a write under it must not land before that version's fences,
    /// which would cut it.
    async fn settled(&self, fs: &Fs<'static>, ino: u64, a: Attr) -> Result<Attr> {
        if a.cut.is_none() {
            return Ok(a);
        }
        self.fence_cut(fs, ino, &a).await?;
        fs.getattr(ino).await
    }

    /// What a connection to `local` answers `StartTls` with.
    fn answering(&self, local: Option<SocketAddr>) -> rpc::AnswererTls {
        let map = self.map();
        if map.data_tls == DataTls::Off {
            return None;
        }
        let encrypt = local.is_some_and(|a| map.encrypts(a.ip()));
        self.o
            .identity
            .as_ref()
            .map(|i| i.answering(encrypt, map.data_tls == DataTls::Require))
    }
}

fn error(map: &ClusterMap, code: Code, detail: &str) -> Msg {
    Msg::Error {
        code,
        map_epoch: map.epoch,
        detail: detail.to_string(),
    }
}

/// Serves one connection until it closes.
async fn serve_conn(l: Rc<Local>, s: TcpStream) {
    let s = Rc::new(s);
    let (tx, rx) = channel::<Frame>();
    spawn(rpc::writer(s.clone(), rx));
    let mut peer: Option<rpc::tls::Peer> = None;
    let mut checked = 0;
    let mut who = Caller {
        instance: 0,
        host: String::new(),
    };
    loop {
        let Ok((h, msg, payload)) = rpc::read_request(&s, None).await else {
            return;
        };
        let map = l.map();
        let reply =
            |tx: &Sender<Frame>, m: &Msg, p: &[u8]| tx.send(Frame::new(h.req, m, p)).is_ok();
        // A certificate revoked since the handshake (D384).
        if let Some(p) = &peer
            && map.epoch != checked
        {
            checked = map.epoch;
            if hyperstor_client::cert_revoked(&map, p) {
                let _ = s.shutdown();
                return;
            }
        }
        if let Err(why) = hyperstor_client::may_send(
            map.data_tls == DataTls::Require,
            peer.as_ref().map(|p| &p.who),
            &msg,
            &map,
        ) {
            if !reply(&tx, &error(&map, Code::Denied, &why), &[]) {
                return;
            }
            continue;
        }
        match msg {
            Msg::Hello { instance, .. } => {
                who.instance = instance;
                let ok = Msg::HelloOk {
                    version: hyperstor_proto::VERSION,
                    node: 0,
                    map_epoch: map.epoch,
                };
                if !reply(&tx, &ok, &[]) {
                    return;
                }
            }
            Msg::StartTls | Msg::StartTlsOffer { .. } => {
                let offer = match msg {
                    Msg::StartTlsOffer { encrypt } => Some(encrypt),
                    _ => None,
                };
                let no = error(
                    &map,
                    Code::Invalid,
                    "this metadata server doesn't start TLS: it has no identity, or the cluster's mode is off",
                );
                let tls = l.answering(s.local_addr().ok());
                match rpc::answer_start_tls(&s, &tx, h.req, &tls, no, offer).await {
                    Ok(Some(p)) if hyperstor_client::cert_revoked(&map, &p) => {
                        let _ = s.shutdown();
                        return;
                    }
                    Ok(p) => {
                        checked = map.epoch;
                        // A host is who its certificate says (D377).
                        if let Some(p) = &p
                            && p.who.role == rpc::Role::Host
                        {
                            who.host = p.who.id.clone();
                        }
                        peer = p;
                    }
                    Err(_) => {
                        let _ = s.shutdown();
                        return;
                    }
                }
            }
            Msg::Host { name } => {
                // A host certificate's name stands (may_send refused
                // another); others name their host.
                if !peer.as_ref().is_some_and(|p| p.who.role == rpc::Role::Host) {
                    who.host = name;
                }
                if !reply(
                    &tx,
                    &Msg::Noted {
                        map_epoch: map.epoch,
                    },
                    &[],
                ) {
                    return;
                }
            }
            // Its capabilities are for storage nodes.
            Msg::Capability { .. } => {
                if !reply(
                    &tx,
                    &Msg::Noted {
                        map_epoch: map.epoch,
                    },
                    &[],
                ) {
                    return;
                }
            }
            Msg::Ping => {
                if !reply(&tx, &Msg::Pong, &[]) {
                    return;
                }
            }
            Msg::FsCall => {
                // A blocklisted client gets nothing more (D24).
                let refusal = if who.instance == 0 {
                    Some(error(&map, Code::Invalid, "say Hello first"))
                } else if map.blocked(who.instance) {
                    Some(error(
                        &map,
                        Code::Blocklisted,
                        "this client instance is blocklisted",
                    ))
                } else {
                    None
                };
                if let Some(m) = refusal {
                    if !reply(&tx, &m, &[]) {
                        return;
                    }
                    continue;
                }
                let (l, tx, who) = (l.clone(), tx.clone(), who.clone());
                spawn(async move {
                    let answer = match Request::decode(&payload) {
                        Ok(r) => l.call(r, &who).await,
                        Err(_) => Err(Errno::Inval.into()),
                    };
                    // The store's failures reach the caller as EIO alone:
                    // why is said here.
                    if let Err(crate::FsError::Kv(e)) = &answer {
                        eprintln!(
                            "hyperstor-fsmeta: {}: a call failed in the store: {e}",
                            l.o.id
                        );
                    }
                    let _ = tx.send(Frame::new(h.req, &Msg::FsReply, &encode_answer(&answer)));
                });
            }
            _ => {
                let m = error(&map, Code::Invalid, "a metadata server answers FsCall");
                if !reply(&tx, &m, &[]) {
                    return;
                }
            }
        }
    }
}

/// Heartbeats to the map service until stopped, and follows the map.
async fn heartbeats(l: Rc<Local>, stop: Arc<AtomicBool>) {
    let mut failing = false;
    // Logged as the map lists it and stops listing it.
    let mut listed = false;
    while !stop.load(Ordering::Relaxed) {
        // With what `df` shows (D561), from a map service that sends it.
        let have = l.rooms.lock().expect("rooms").0;
        let beat = |v: u16| {
            let (id, addr) = (l.o.id.clone(), l.addr.to_string());
            if v >= FS_QUOTA_VERSION {
                Msg::FsBeat {
                    id,
                    addr,
                    rooms: have,
                }
            } else {
                Msg::FsHeartbeat { id, addr }
            }
        };
        let answer = match l.client().call_meta_as(beat, &[]).await {
            Ok((
                Msg::FsBeatOk {
                    map_epoch,
                    version,
                    rooms,
                },
                p,
            )) => {
                let mut had = l.rooms.lock().expect("rooms");
                if version != had.0 {
                    *had = (version, rooms.into_iter().map(|r| (r.fs, r)).collect());
                }
                Ok((Msg::Noted { map_epoch }, p))
            }
            r => r,
        };
        match answer {
            Ok((Msg::Noted { map_epoch }, _)) => {
                if failing {
                    eprintln!("hyperstor-fsmeta: {}: heartbeats answered again", l.o.id);
                    failing = false;
                }
                if map_epoch > l.map().epoch {
                    let _ = l.client().refresh_map().await;
                }
                let now = l.map().fsmeta.get(&l.o.id) == Some(&l.addr);
                if now != listed {
                    eprintln!(
                        "hyperstor-fsmeta: {}: {} the map at epoch {}",
                        l.o.id,
                        if now { "listed in" } else { "not listed in" },
                        l.map().epoch
                    );
                    listed = now;
                }
            }
            r => {
                if !failing {
                    let why = match r {
                        Ok((Msg::Error { detail, .. }, _)) => detail,
                        Ok((m, _)) => format!("{m:?}"),
                        Err(e) => e.to_string(),
                    };
                    eprintln!("hyperstor-fsmeta: {}: heartbeat: {why}", l.o.id);
                    failing = true;
                }
                let _ = l.client().refresh_map().await;
            }
        }
        sleep(l.o.heartbeat).await;
    }
}

/// Keeps a reactor's map current, for the blocklist and realms it
/// checks: the first reactor's heartbeats do it there.
async fn follow_map(l: Rc<Local>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        sleep(l.o.heartbeat).await;
        let _ = l.client().refresh_map().await;
    }
}

/// Sweeps until stopped.
/// Looks for rollbacks to do, and skipped versions to drop, every
/// [`ROLLBACK_LOOK`] (D523): each on its own task.
async fn rollbacks(l: Rc<Local>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        sleep(ROLLBACK_LOOK).await;
        let Ok(all) = Fs::list(l.store).await else {
            continue;
        };
        for info in all {
            l.as_listed(&info);
            // A clone being flattened (D532): on its own task.
            if info.clone.is_some() && !l.flattening.borrow().contains(&info.id) {
                let Ok(fs) = l.fs(info.id).await else {
                    continue;
                };
                if let Ok(Some(_)) = fs.flattening().await {
                    l.flattening.borrow_mut().insert(info.id);
                    let l = l.clone();
                    spawn(async move {
                        if let Err(e) = l.flatten(&fs).await {
                            eprintln!(
                                "hyperstor-fsmeta: {}: filesystem {}: flattening: {e}",
                                l.o.id,
                                fs.info().name
                            );
                        }
                        l.flattening.borrow_mut().remove(&fs.info().id);
                    });
                }
            }
            if l.rolling.borrow().contains(&info.id) {
                continue;
            }
            let Ok(fs) = l.fs(info.id).await else {
                continue;
            };
            let busy = match (fs.rolling().await, fs.skipped_left().await) {
                (Ok(r), Ok(s)) => r.is_some() || s,
                _ => false,
            };
            if !busy {
                continue;
            }
            l.rolling.borrow_mut().insert(info.id);
            let l = l.clone();
            spawn(async move {
                if let Err(e) = l.roll_back(&fs).await {
                    eprintln!(
                        "hyperstor-fsmeta: {}: filesystem {}: rolling back: {e}",
                        l.o.id,
                        fs.info().name
                    );
                }
                l.rolling.borrow_mut().remove(&fs.info().id);
            });
        }
    }
}

async fn sweeps(l: Rc<Local>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        sleep(l.o.sweep).await;
        if let Err(e) = sweep(&l).await {
            eprintln!("hyperstor-fsmeta: {}: sweep: {e}", l.o.id);
        }
    }
}

/// One sweep of every filesystem: sessions past their time ended, their
/// clients blocklisted, their opens dropped; orphans reclaimed.
async fn sweep(l: &Rc<Local>) -> std::result::Result<(), String> {
    let grace = SWEEP_GRACE.as_millis() as u64;
    let e = |e: FsError| e.to_string();
    for info in Fs::list(l.store).await.map_err(e)? {
        l.as_listed(&info);
        let fs = l.fs(info.id).await.map_err(e)?;
        let cutoff = now_ms().saturating_sub(grace);
        // Rolling back (D523): its inodes wait for that, so do its
        // sessions, cuts and orphans.
        if fs.rolling().await.map_err(e)?.is_some() {
            continue;
        }
        // A clone still being copied (D509): what it holds isn't whole.
        if fs.copying().await.map_err(e)? {
            continue;
        }
        for s in fs.sessions().await.map_err(e)? {
            if !s.ended && s.expires_ms >= cutoff {
                continue;
            }
            let s = if s.ended {
                s
            } else {
                match fs.end_session(s.id, Some(cutoff)).await.map_err(e)? {
                    Some(s) => s,
                    // Renewed meanwhile.
                    None => continue,
                }
            };
            l.sessions.borrow_mut().remove(&(info.id, s.id));
            // Its client may still be writing: fenced before its opens go
            // (D24). Kept for the next sweep if the blocklist fails.
            if s.expired && s.client != 0 {
                l.client()
                    .blocklist(&[s.client])
                    .await
                    .map_err(|e| format!("blocklisting client {:x}: {e}", s.client))?;
                eprintln!(
                    "hyperstor-fsmeta: filesystem {}: session {:x} of host {:?} expired; client {:x} blocklisted",
                    info.name, s.id, s.host, s.client
                );
            }
            for ino in fs.drop_session(s.id).await.map_err(e)? {
                l.reclaim(&fs, ino).await.map_err(e)?;
            }
        }
        // Truncates whose fences didn't all answer: fenced again.
        for ino in fs.cuts(CUTS_PER_SWEEP).await.map_err(e)? {
            let a = match fs.getattr(ino).await {
                Ok(a) => a,
                Err(err) if err == Errno::NoEnt.into() => continue,
                Err(err) => return Err(e(err)),
            };
            l.fence_cut(&fs, ino, &a).await.map_err(e)?;
        }
        for ino in fs.orphans(ORPHANS_PER_SWEEP).await.map_err(e)? {
            l.reclaim(&fs, ino).await.map_err(e)?;
        }
        // A snapshot being deleted: freed on its own task, which may run
        // for many sweeps (D520).
        if !l.deleting.borrow().contains(&info.id) && fs.deleting().await.map_err(e)?.is_some() {
            l.deleting.borrow_mut().insert(info.id);
            let (l, fs) = (l.clone(), fs.clone());
            spawn(async move {
                if let Err(e) = l.free_deleted(&fs).await {
                    eprintln!(
                        "hyperstor-fsmeta: {}: filesystem {}: freeing a deleted snapshot: {e}",
                        l.o.id,
                        fs.info().name
                    );
                }
                l.deleting.borrow_mut().remove(&fs.info().id);
            });
        }
    }
    Ok(())
}
