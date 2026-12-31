//! A client's side of the metadata protocol (D468, D475): a mount of one
//! filesystem, its session, and calls to whichever metadata server the
//! cluster map lists, moving to another when one fails.
//!
//! The session is a row of the filesystem's table, not a server's state,
//! so any server serves it: one that fails costs a call's time, not the
//! mount. The client renews it every third of its time-to-live
//! ([`Mount::keep_alive`]); a session that ended answers `ESTALE`, and
//! the mount is then gone.
//!
//! A call whose answer was lost with its server is sent again to the
//! next one. Most operations give the same answer twice; one that
//! changes the namespace (a create, an unlink, a rename) may answer
//! `EEXIST` or `ENOENT` for its own first try (I566).
//!
//! A storage node keeps one capability per lineage and branch on a
//! connection, so a client's mounts of one filesystem share it (D480):
//! each mount keeps what its server sealed it, and the client shows the
//! strongest still valid, read-write before read-only, and forgets it
//! with the last mount. A clone's mount holds read-only ones for the
//! branches it reads through as well (D530).

use crate::attr::Attr;
use crate::errno::Errno;
use crate::idmap::SharedGroup;
use crate::info::FsInfo;
use crate::perm::Creds;
use crate::wire::{Answer, Op, Request, decode_answer};
use hyperstor_client::Client;
use hyperstor_client::rpc::RpcError;
use hyperstor_proto::Msg;
use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

/// How long one call may take at a server: an operation retries its
/// conflicts there (`ATTEMPTS`) before answering.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a mount waits for a server to be listed, or to answer.
const FIND_FOR: Duration = Duration::from_secs(30);

/// One mount's capability, as the client keeps it (D480).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Held {
    session: u64,
    write: bool,
    expires_ms: u64,
    capability: Vec<u8>,
}

thread_local! {
    /// What each client instance's mounts hold, by lineage and branch:
    /// mounts and their clients live on one reactor thread.
    static HELD: RefCell<HashMap<(u64, u128, u32), Vec<Held>>> = RefCell::new(HashMap::new());
}

/// The capability to show of those held at `now_ms`: read-write before
/// read-only, then the latest expiry; none when all have expired.
fn strongest(held: &[Held], now_ms: u64) -> Option<&Held> {
    held.iter()
        .filter(|h| h.expires_ms > now_ms && !h.capability.is_empty())
        .max_by_key(|h| (h.write, h.expires_ms))
}

/// What `df` shows in a mount (29-hsfs.md §32.12, D561).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Statfs {
    /// The filesystem's `referenced` bytes, as the leader last counted.
    pub referenced: u64,
    /// What is left before its nearest limit: none if nothing known
    /// limits it.
    pub avail: Option<u64>,
    /// Its inodes: none if they aren't counted (made before D557).
    pub files: Option<u64>,
}

/// A mounted filesystem.
pub struct Mount {
    client: Rc<Client>,
    fs: u128,
    readonly: bool,
    session: u64,
    /// Its ids mapped into an owner's (D590).
    mapped: bool,
    info: FsInfo,
    root: Attr,
    ttl: Duration,
    /// The server calls go to, while it answers.
    server: Cell<Option<SocketAddr>>,
    /// Its latest capability (D363): empty while servers hold no key.
    capability: RefCell<Vec<u8>>,
    /// Unmounted, or the session ended: `ESTALE` from now on.
    gone: Cell<bool>,
    /// The head epoch its files are written under, as it last learned it
    /// (D508): asked at mount, and again when a write is refused.
    epoch: Cell<u64>,
    /// The epoch of the snapshot it shows (D510); none for the filesystem
    /// as it is.
    snapshot: Option<u64>,
    /// The epochs its reads skip (D523), as it last learned them with the
    /// head.
    skipped: RefCell<Rc<[(u64, u64)]>>,
    /// Rollbacks it has learned of since it mounted: each time an epoch
    /// it read before became skipped. Whoever keeps caches of its files
    /// drops them when this moves.
    rollbacks: Cell<u64>,
    /// A clone flattened since it mounted (D532, D533): its files read
    /// their own branch alone from then on.
    flattened: Cell<bool>,
}

/// A rollback's pause (`EBUSY`, D523): the first wait before asking
/// again, and the longest.
const BUSY_FIRST: Duration = Duration::from_millis(20);
const BUSY_MOST: Duration = Duration::from_millis(500);

/// Why a mount failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MountError {
    /// The server refused it: `ENOENT` (no such filesystem), `EACCES`
    /// (the host may not mount it, F12).
    Refused(Errno),
    /// No metadata server answered, or none is listed.
    Unreachable(String),
}

impl std::fmt::Display for MountError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MountError::Refused(e) => write!(f, "refused: {e:?}"),
            MountError::Unreachable(why) => write!(f, "no metadata server answered: {why}"),
        }
    }
}

impl std::error::Error for MountError {}

/// One attempt at a call on one server: its answer, or why the server
/// didn't give one.
async fn ask(client: &Client, at: SocketAddr, req: &[u8]) -> Result<Result<Answer, Errno>, String> {
    let c = client.conn(at).await.map_err(|e| e.to_string())?;
    match c.call_within(&Msg::FsCall, req, CALL_TIMEOUT).await {
        Ok((Msg::FsReply, p)) => decode_answer(&p).map_err(|e| format!("{at}: {e}")),
        // Blocklisted: nothing more is served to this client (D24).
        Ok((
            Msg::Error {
                code: hyperstor_proto::Code::Blocklisted,
                ..
            },
            _,
        )) => Ok(Err(Errno::Stale)),
        Ok((Msg::Error { detail, .. }, _)) => Err(format!("{at}: {detail}")),
        Ok((m, _)) => Err(format!("{at}: unexpected {m:?}")),
        Err(RpcError::Timeout) => {
            c.kill();
            Err(format!("{at}: no answer in {} s", CALL_TIMEOUT.as_secs()))
        }
        Err(e) => {
            c.kill();
            Err(format!("{at}: {e}"))
        }
    }
}

/// Sends `req` to `first`, else to each server the map lists in turn,
/// until one answers or `within` passes. The server that answered too.
async fn call_any(
    client: &Client,
    first: Option<SocketAddr>,
    req: &[u8],
    within: Duration,
) -> Result<(SocketAddr, Result<Answer, Errno>), String> {
    let until = std::time::Instant::now() + within;
    let mut tried: Vec<SocketAddr> = Vec::new();
    let mut last = "no metadata server is listed in the cluster map".to_string();
    loop {
        let listed: Vec<SocketAddr> = client.map().fsmeta.values().copied().collect();
        let next = first
            .filter(|a| !tried.contains(a) && listed.contains(a))
            .or_else(|| {
                // Spread clients over servers: start at a random one.
                let n = listed.len();
                let start = (hyperstor_client::random_u64() as usize).checked_rem(n)?;
                (0..n)
                    .map(|i| listed[(start + i) % n])
                    .find(|a| !tried.contains(a))
            });
        match next {
            Some(at) => match ask(client, at, req).await {
                Ok(a) => return Ok((at, a)),
                Err(why) => {
                    last = why;
                    tried.push(at);
                }
            },
            None => {
                if std::time::Instant::now() >= until {
                    return Err(last);
                }
                // Every listed one failed, or none is: a newer map may list
                // others.
                tried.clear();
                sleep(Duration::from_millis(200)).await;
                let _ = client.refresh_map().await;
            }
        }
        if std::time::Instant::now() >= until {
            return Err(last);
        }
    }
}

/// Whose ids a mount's callers have (D590).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Ids {
    /// Not said: as they are, unless the filesystem wants it said
    /// (`idmap=required`).
    #[default]
    Unsaid,
    /// As they are, said so.
    Passthrough,
    /// Mapped into `owner`'s ranges (D591), with `groups` shared.
    Owner {
        owner: String,
        groups: Vec<SharedGroup>,
    },
}

impl Mount {
    /// Mounts filesystem `fs` through `client`, whose instance and host
    /// the session is bound to.
    pub async fn mount(client: Rc<Client>, fs: u128, readonly: bool) -> Result<Mount, MountError> {
        Mount::mount_with(client, fs, readonly, false, 0).await
    }

    /// As [`Mount::mount`], for a VM's kernel that checks permissions
    /// itself if `checked`: the server then refuses nothing for them,
    /// since the guest's users' other groups don't reach it (D490).
    ///
    /// With `resume` a session this host mounted before, by an earlier
    /// process: it resumes it, its locks and opens kept, or is refused
    /// (`ESTALE`) once it ended (D499).
    pub async fn mount_with(
        client: Rc<Client>,
        fs: u128,
        readonly: bool,
        checked: bool,
        resume: u64,
    ) -> Result<Mount, MountError> {
        let op = Op::Mount {
            readonly,
            checked,
            resume,
        };
        Mount::begin(client, fs, readonly, op).await
    }

    /// As [`Mount::mount_with`], for a VM that `owner` owns (D590): its
    /// ids are mapped into the owner's ranges, and `groups` are shared
    /// with it. Refused (`EACCES`) for no such owner, and (`EINVAL`) by a
    /// server from before maps.
    pub async fn mount_mapped(
        client: Rc<Client>,
        fs: u128,
        readonly: bool,
        checked: bool,
        resume: u64,
        owner: &str,
        groups: &[SharedGroup],
    ) -> Result<Mount, MountError> {
        let op = Op::MountMapped {
            readonly,
            checked,
            resume,
            owner: owner.to_string(),
            groups: groups.to_vec(),
        };
        Mount::begin(client, fs, readonly, op).await
    }

    /// As [`Mount::mount_with`], its ids as `ids` says.
    pub async fn mount_as(
        client: Rc<Client>,
        fs: u128,
        readonly: bool,
        checked: bool,
        resume: u64,
        ids: &Ids,
    ) -> Result<Mount, MountError> {
        match ids {
            Ids::Unsaid => Mount::mount_with(client, fs, readonly, checked, resume).await,
            Ids::Passthrough => {
                let op = Op::MountPassthrough {
                    readonly,
                    checked,
                    resume,
                };
                Mount::begin(client, fs, readonly, op).await
            }
            Ids::Owner { owner, groups } => {
                Mount::mount_mapped(client, fs, readonly, checked, resume, owner, groups).await
            }
        }
    }

    /// Mounts with `op`, one of those that do.
    async fn begin(
        client: Rc<Client>,
        fs: u128,
        readonly: bool,
        op: Op,
    ) -> Result<Mount, MountError> {
        let mapped = matches!(op, Op::MountMapped { .. });
        let req = Request {
            fs,
            snapshot: None,
            session: 0,
            creds: Creds::root(),
            op,
        }
        .encode();
        let mut wait = BUSY_FIRST;
        let (at, answer) = loop {
            let (at, answer) = call_any(&client, None, &req, FIND_FOR)
                .await
                .map_err(MountError::Unreachable)?;
            // A rollback running (D523): mounted once it ends.
            if answer == Err(Errno::Busy) {
                sleep(wait).await;
                wait = (wait * 2).min(BUSY_MOST);
                continue;
            }
            break (at, answer);
        };
        match answer.map_err(MountError::Refused)? {
            Answer::Mounted {
                session,
                expires_ms,
                ttl_ms,
                info,
                root,
                capability,
                through,
            } => {
                let m = Mount {
                    client,
                    fs,
                    readonly,
                    session,
                    mapped,
                    info,
                    root,
                    ttl: Duration::from_millis(ttl_ms),
                    server: Cell::new(Some(at)),
                    capability: RefCell::new(capability.clone()),
                    gone: Cell::new(false),
                    epoch: Cell::new(0),
                    snapshot: None,
                    skipped: RefCell::new(Rc::from(Vec::new())),
                    rollbacks: Cell::new(0),
                    flattened: Cell::new(false),
                };
                // Shown to every storage node (D363): pools that require
                // capabilities serve the filesystem's chunks from then on.
                m.hold(Some((expires_ms, capability, through))).await;
                // A server from before snapshots doesn't know the head:
                // its files are all under epoch 0.
                let _ = m.learn_epoch().await;
                Ok(m)
            }
            a => Err(MountError::Unreachable(format!(
                "{at} answered a mount with {a:?}"
            ))),
        }
    }

    pub fn session(&self) -> u64 {
        self.session
    }

    /// Whether its ids are mapped into an owner's (D590).
    pub fn mapped(&self) -> bool {
        self.mapped
    }

    /// The filesystem's children, every depth, each with its name below
    /// it, parents first (D537, D551); none from a server from before.
    pub async fn children(&self) -> Result<Vec<(u128, String)>, Errno> {
        match self.call(&Creds::root(), Op::Children).await {
            Ok(Answer::Children(c)) => Ok(c),
            Ok(_) => Err(Errno::Io),
            // Refused as an operation it doesn't know.
            Err(Errno::Inval) => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// What `df` shows (D561): the filesystem's `referenced` bytes, what is
    /// left before its nearest limit if anything known limits it, and its
    /// inodes if counted. None from a server from before, which refuses it
    /// as an operation it doesn't know.
    pub async fn statfs(&self) -> Result<Option<Statfs>, Errno> {
        match self.call(&Creds::root(), Op::Statfs).await {
            Ok(Answer::Statfs {
                referenced,
                avail,
                files,
            }) => Ok(Some(Statfs {
                referenced,
                avail,
                files,
            })),
            Ok(_) => Err(Errno::Io),
            Err(Errno::Inval) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Shows snapshot `name` from now on (D510): a mount made read only,
    /// turned to the snapshot before it is used. `ENOENT` if the
    /// filesystem has no snapshot of that name, `EROFS` for a mount that
    /// writes.
    pub async fn into_snapshot(mut self, name: &[u8]) -> Result<Mount, Errno> {
        if !self.readonly {
            return Err(Errno::RoFs);
        }
        let epoch = match self
            .call(
                &Creds::root(),
                Op::Snapshot {
                    name: name.to_vec(),
                },
            )
            .await?
        {
            Answer::Epoch(e) => e,
            _ => return Err(Errno::Io),
        };
        self.snapshot = Some(epoch);
        // Epochs a rollback before the snapshot skips, if their versions
        // aren't all dropped yet (D523).
        if let Ok(Answer::Head { skipped, .. }) = self.call(&Creds::root(), Op::Skipped).await {
            *self.skipped.borrow_mut() = skipped.into();
        }
        match self
            .call(&Creds::root(), Op::Getattr { ino: crate::ROOT })
            .await?
        {
            Answer::Attr(a) => self.root = a,
            _ => return Err(Errno::Io),
        }
        Ok(self)
    }

    /// The epoch of the snapshot it shows, if it shows one (D510).
    pub fn snapshot(&self) -> Option<u64> {
        self.snapshot
    }

    /// The head epoch its files' writes go under, as last learned (D508).
    pub fn epoch(&self) -> u64 {
        self.epoch.get()
    }

    /// Asks the server for the head epoch, a pending snapshot ended
    /// first, and the epochs reads skip, and keeps them: after a write or
    /// a read refused `Snapshotted`, and at each renewal. Waits while a
    /// rollback runs.
    pub async fn learn_epoch(&self) -> Result<u64, Errno> {
        match self.call(&Creds::root(), Op::Skipped).await {
            Ok(Answer::Head { epoch, skipped }) => {
                self.learn(epoch, skipped);
                return Ok(self.epoch.get());
            }
            // A server from before rollbacks.
            Err(Errno::Inval) => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(Errno::Io),
        }
        match self.call(&Creds::root(), Op::Head).await? {
            Answer::Epoch(e) => {
                self.epoch.set(self.epoch.get().max(e));
                Ok(self.epoch.get())
            }
            _ => Err(Errno::Io),
        }
    }

    /// Keeps head epoch `epoch` and the epochs reads skip: a rollback if
    /// one this mount read before is skipped now.
    fn learn(&self, epoch: u64, skipped: Vec<(u64, u64)>) {
        let before = self.epoch.get();
        let newly = skipped
            .iter()
            .any(|(lo, hi)| *lo <= before && !self.skips(*lo, (*hi).min(before)));
        if newly {
            self.rollbacks.set(self.rollbacks.get() + 1);
        }
        self.epoch.set(before.max(epoch));
        *self.skipped.borrow_mut() = skipped.into();
    }

    /// Whether every epoch of `[lo, hi]` was skipped already.
    fn skips(&self, lo: u64, hi: u64) -> bool {
        self.skipped
            .borrow()
            .iter()
            .any(|(a, b)| *a <= lo && hi <= *b)
    }

    /// The epochs its reads skip (D523), as last learned.
    pub fn skipped(&self) -> Rc<[(u64, u64)]> {
        self.skipped.borrow().clone()
    }

    /// Rollbacks learned of since it mounted (D523): a cache of its files'
    /// data or names kept from before the last is stale.
    pub fn rollbacks(&self) -> u64 {
        self.rollbacks.get()
    }

    pub fn info(&self) -> &FsInfo {
        &self.info
    }

    /// The branches its files read through after their own: its record's
    /// chain, none once it learned it was flattened (D532).
    pub fn chain(&self) -> &[(u32, u64)] {
        if self.flattened.get() {
            &[]
        } else {
            self.info.chain()
        }
    }

    /// `d`, one of its files' data, read as this mount now reads: through
    /// no parent once flattened (D532).
    pub fn reading(&self, d: crate::data::FileData) -> crate::data::FileData {
        if self.flattened.get() {
            d.without_chain()
        } else {
            d
        }
    }

    /// Asks whether its clone was flattened, and if so reads its own
    /// branch alone from now on (D533). Nothing to ask once it was, or for
    /// a filesystem that isn't a clone; a server from before doesn't know
    /// the call, and the mount goes on as it was.
    pub async fn learn_chain(&self) {
        if self.chain().is_empty() {
            return;
        }
        if let Ok(Answer::Info(i)) = self.call_once(&Creds::root(), &Op::Info).await
            && i.id == self.info.id
            && i.flattened()
        {
            self.flattened.set(true);
        }
    }

    /// The cluster client its calls and its files' data go through.
    pub fn client(&self) -> &Rc<Client> {
        &self.client
    }

    /// The root's attributes at mount.
    pub fn root(&self) -> &Attr {
        &self.root
    }

    pub fn readonly(&self) -> bool {
        self.readonly
    }

    /// The server calls go to now.
    pub fn server(&self) -> Option<SocketAddr> {
        self.server.get()
    }

    /// The latest capability for its data (D363).
    pub fn capability(&self) -> Vec<u8> {
        self.capability.borrow().clone()
    }

    /// Calls `op` as `creds`: its answer, `ESTALE` once the session has
    /// ended (or the file isn't open in it), `EIO` when no server answers.
    /// While a rollback runs (`EBUSY`), asks again until it ends (D523).
    pub async fn call(&self, creds: &Creds, op: Op) -> Result<Answer, Errno> {
        let mut wait = BUSY_FIRST;
        loop {
            match self.call_once(creds, &op).await {
                Err(Errno::Busy) => {
                    sleep(wait).await;
                    wait = (wait * 2).min(BUSY_MOST);
                }
                a => return a,
            }
        }
    }

    async fn call_once(&self, creds: &Creds, op: &Op) -> Result<Answer, Errno> {
        if self.gone.get() {
            return Err(Errno::Stale);
        }
        let req = Request {
            fs: self.fs,
            snapshot: self.snapshot,
            session: self.session,
            creds: creds.clone(),
            op: op.clone(),
        }
        .encode();
        match call_any(&self.client, self.server.get(), &req, CALL_TIMEOUT).await {
            Ok((at, a)) => {
                self.server.set(Some(at));
                a
            }
            Err(_) => Err(Errno::Io),
        }
    }

    /// Renews the session.
    pub async fn renew(&self) -> Result<(), Errno> {
        match self.call_once(&Creds::root(), &Op::Renew).await {
            Ok(Answer::Renewed {
                expires_ms,
                capability,
                through,
            }) => {
                if !capability.is_empty() {
                    *self.capability.borrow_mut() = capability.clone();
                    self.hold(Some((expires_ms, capability, through))).await;
                }
                Ok(())
            }
            // Its session ended (past its time, or blocklisted): the mount
            // is gone. (`ESTALE` from other calls may only say a file isn't
            // open in it.)
            Err(Errno::Stale) => {
                self.gone.set(true);
                self.hold(None).await;
                Err(Errno::Stale)
            }
            Err(e) => Err(e),
            Ok(_) => Err(Errno::Io),
        }
    }

    /// Whether the session ended: every call answers `ESTALE`.
    pub fn is_gone(&self) -> bool {
        self.gone.get()
    }

    /// Renews the session every third of its time-to-live until it ends.
    pub async fn keep_alive(self: Rc<Self>) {
        while !self.gone.get() {
            sleep(self.ttl / 3).await;
            if self.gone.get() {
                return;
            }
            // A server that doesn't answer is retried at the next turn;
            // the session lasts two more.
            let _ = self.renew().await;
            // A flatten too (D533): its chain gone before its parents'
            // data can go.
            self.learn_chain().await;
            // A rollback is learned of here too, if nothing else asked
            // (D523); never waited for, so renewals go on through one.
            if self.snapshot.is_none()
                && let Ok(Answer::Head { epoch, skipped }) =
                    self.call_once(&Creds::root(), &Op::Skipped).await
            {
                self.learn(epoch, skipped);
            }
        }
    }

    /// Ends the session: the files only it held open go, and its
    /// capability with them, unless another mount of the filesystem holds
    /// one (D480).
    pub async fn unmount(&self) -> Result<(), Errno> {
        let r = self.call(&Creds::root(), Op::Unmount).await.map(|_| ());
        self.gone.set(true);
        self.hold(None).await;
        r
    }

    /// Records this mount's capabilities (`Some((expires_ms, its own
    /// branch's, its chain's))`) or drops them (`None`), then shows
    /// storage nodes, branch by branch, the strongest the client's mounts
    /// hold, or forgets a branch's with none.
    async fn hold(&self, now: Option<(u64, Vec<u8>, Vec<Vec<u8>>)>) {
        let lineage = self.info.lineage;
        let own = self.info.branch();
        // Each branch: when its capability expires, whether it writes,
        // and the capability, sealed.
        type Cap = (u64, bool, Vec<u8>);
        let mut mine: Vec<(u32, Option<Cap>)> = Vec::new();
        match now {
            Some((expires_ms, capability, through)) => {
                mine.push((own, Some((expires_ms, !self.readonly, capability))));
                for (i, (b, _)) in self.info.chain().iter().enumerate() {
                    // Flattened (D532): its parents' no longer needed.
                    let c = through.get(i).cloned().unwrap_or_default();
                    let keep = !self.flattened.get();
                    mine.push((*b, keep.then_some((expires_ms, false, c))));
                }
            }
            None => {
                mine.push((own, None));
                mine.extend(self.info.chain().iter().map(|(b, _)| (*b, None)));
            }
        }
        for (branch, now) in mine {
            let key = (self.client.instance, lineage, branch);
            let show = HELD.with(|h| {
                let mut h = h.borrow_mut();
                let held = h.entry(key).or_default();
                held.retain(|x| x.session != self.session);
                if let Some((expires_ms, write, capability)) = now {
                    held.push(Held {
                        session: self.session,
                        write,
                        expires_ms,
                        capability,
                    });
                }
                let show = strongest(held, crate::now_ms()).map(|x| x.capability.clone());
                if held.is_empty() {
                    h.remove(&key);
                }
                show
            });
            match show {
                Some(c) => self.client.show_capability(lineage, branch, c).await,
                None => self.client.forget_capability(lineage, branch),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(session: u64, write: bool, expires_ms: u64) -> Held {
        Held {
            session,
            write,
            expires_ms,
            capability: vec![session as u8],
        }
    }

    #[test]
    fn the_strongest_valid_capability_is_shown() {
        // Read-write before read-only, whatever their expiry.
        let h = [held(1, false, 900), held(2, true, 500)];
        assert_eq!(strongest(&h, 100).map(|x| x.session), Some(2));
        // An expired one counts for nothing.
        assert_eq!(strongest(&h, 600).map(|x| x.session), Some(1));
        assert_eq!(strongest(&h, 900), None);
        // Of two alike, the later.
        let h = [held(1, true, 500), held(2, true, 700)];
        assert_eq!(strongest(&h, 100).map(|x| x.session), Some(2));
        // An empty one (no sealing key) is never shown.
        let mut e = held(3, true, 900);
        e.capability.clear();
        assert_eq!(strongest(&[e], 100), None);
    }
}
