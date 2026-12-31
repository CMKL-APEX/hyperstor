//! Clients' sessions and the files they have open (00-filesystem.md F5,
//! F7, F11; 29-hsfs.md §32.4, §32.6), in the filesystem's own table so
//! they outlive any one metadata server.
//!
//! A session has a time-to-live its client renews. Once it is past, any
//! server may end it: it marks the session ended and expired, the server
//! blocklists the session's client (D24), and then the session's
//! open-file records are dropped. An unmount ends it at once, and its
//! client, which is done, isn't blocklisted. An open record counts only while its session is live,
//! so one left behind by an open that raced the ending holds nothing.
//!
//! `open` locks the inode it opens and `reclaim` rewrites it, so a file
//! can't be opened and reclaimed by two transactions that both commit.

use crate::attr::{Attr, Kind, Time};
use crate::errno::{Errno, Result, corrupt};
use crate::idmap::IdMap;
use crate::keys::*;
use crate::perm::{Creds, R, W, check};
use crate::{Fs, Work};
use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::Scan;
use hyperstor_kv::txn::Txn;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const V1: u8 = 1;
/// A session with a map.
const V2: u8 = 2;

/// How many of a session's opens one transaction drops.
const DROP_BATCH: usize = 256;

/// The time now, in milliseconds since the epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// A client's session on a filesystem (F7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub id: u64,
    /// The client id the blocklist takes (D24): its I/O stops once the
    /// session ends.
    pub client: u64,
    /// The authenticated host it mounted from (F12).
    pub host: String,
    /// A read-only mount: no file is opened for writing in it.
    pub readonly: bool,
    /// Mounted for a VM, whose kernel checks permissions itself (D490):
    /// its calls aren't refused for them here.
    pub checked: bool,
    /// Its mount's ids (D590, D591), as they were when it was mounted;
    /// none for a mount whose ids pass as they are.
    pub map: Option<Rc<IdMap>>,
    pub made_ms: u64,
    /// When it ends unless renewed.
    pub expires_ms: u64,
    /// Ended: its opens are (being) dropped.
    pub ended: bool,
    /// Ended because it passed its time, not by an unmount: its client is
    /// blocklisted before its opens are dropped (D24), since it may still
    /// be writing. A client that unmounted is done, and isn't.
    pub expired: bool,
}

impl Session {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        // A server from before maps would pass a mapped session's ids as
        // they are, its root's too: it reads no such record (D592).
        e.u8(if self.map.is_some() { V2 } else { V1 })
            .u64(self.client)
            .str(&self.host)
            .bool(self.readonly)
            .u64(self.made_ms)
            .u64(self.expires_ms)
            .bool(self.ended)
            .bool(self.expired)
            .bool(self.checked);
        if let Some(m) = &self.map {
            m.encode(&mut e);
        }
        e.into_vec()
    }

    pub fn decode(id: u64, b: &[u8]) -> Result<Session> {
        let mut d = Dec::new(b);
        let v = d.u8()?;
        if v != V1 && v != V2 {
            return Err(corrupt("a session of an unknown version"));
        }
        Ok(Session {
            id,
            client: d.u64()?,
            host: d.str()?.to_string(),
            readonly: d.bool()?,
            made_ms: d.u64()?,
            expires_ms: d.u64()?,
            ended: d.bool()?,
            expired: d.bool()?,
            // Absent in sessions written before D490.
            checked: d.remaining() > 0 && d.bool()?,
            map: match v {
                V2 => Some(Rc::new(IdMap::decode(&mut d)?)),
                _ => None,
            },
        })
    }

    /// Live: not ended, and not past its time at `now_ms`.
    pub fn live(&self, now_ms: u64) -> bool {
        !self.ended && now_ms <= self.expires_ms
    }
}

/// A session's opens of one file: how many, and how many of them write,
/// and read. Those that read are counted for mapped mounts (D594), whose
/// closes say it; others' only drop with the last open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Opens {
    all: u32,
    writing: u32,
    reading: u32,
}

impl Opens {
    fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1).u32(self.all).u32(self.writing).u32(self.reading);
        e.into_vec()
    }

    fn decode(b: &[u8]) -> Result<Opens> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(corrupt("an open record of an unknown version"));
        }
        Ok(Opens {
            all: d.u32()?,
            writing: d.u32()?,
            // Absent in records from before D594: none known.
            reading: if d.remaining() > 0 { d.u32()? } else { 0 },
        })
    }
}

/// What a client wrote to a file through one open, committed at close,
/// `fsync` or its time limit (F5).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Written {
    /// The end of its highest write: the size grows to it, never shrinks
    /// (§32.5). Ignored if the file's data version moved past `version`.
    pub end: u64,
    /// The data version it wrote under (§32.5).
    pub version: u64,
    /// When it last wrote.
    pub mtime: Time,
}

impl<'s> Fs<'s> {
    /// Session `id` as `x` reads it.
    async fn session_in(&self, x: &Txn<'_>, id: u64) -> Result<Option<Session>> {
        match x.get(&self.table, &session(id), ATTR).await? {
            Some(v) => Ok(Some(Session::decode(id, &v)?)),
            None => Ok(None),
        }
    }

    /// Session `id`, live at `now`, else `ESTALE`.
    pub(crate) async fn live_session(&self, x: &Txn<'_>, id: u64, now: u64) -> Result<Session> {
        match self.session_in(x, id).await? {
            Some(s) if s.live(now) => Ok(s),
            _ => Err(Errno::Stale.into()),
        }
    }

    /// Begins a session for `client` on `host`, live for `ttl`; its ids
    /// mapped by `map`, if one is given.
    #[allow(clippy::too_many_arguments)]
    pub async fn begin_session(
        &self,
        id: u64,
        client: u64,
        host: &str,
        readonly: bool,
        checked: bool,
        map: Option<Rc<IdMap>>,
        ttl: Duration,
    ) -> Result<Session> {
        let now = now_ms();
        let s = Session {
            id,
            client,
            host: host.to_string(),
            readonly,
            checked,
            map,
            made_ms: now,
            expires_ms: now + ttl.as_millis() as u64,
            ended: false,
            expired: false,
        };
        self.run(async |x| {
            if self.session_in(x, id).await?.is_some() {
                return Err(Errno::Exist.into());
            }
            x.put(&self.table, &session(id), ATTR, &s.encode())?;
            Ok(())
        })
        .await?;
        Ok(s)
    }

    /// Moves session `id` from client `from` to client `to`, live for
    /// `ttl` from now (D499): a mount resumed by the next process of the
    /// host that made it, its locks and opens kept. `from` must already
    /// be blocklisted. `ESTALE` once the session ended, or if another
    /// client took it meanwhile.
    pub async fn rebind_session(
        &self,
        id: u64,
        from: u64,
        to: u64,
        ttl: Duration,
    ) -> Result<Session> {
        self.run(async |x| {
            let Some(mut s) = self.session_in(x, id).await? else {
                return Err(Errno::Stale.into());
            };
            if s.ended || (s.client != from && s.client != to) {
                return Err(Errno::Stale.into());
            }
            s.client = to;
            s.expires_ms = s.expires_ms.max(now_ms() + ttl.as_millis() as u64);
            x.put(&self.table, &session(id), ATTR, &s.encode())?;
            Ok(s)
        })
        .await
    }

    /// Session `id`, if there is one.
    pub async fn session(&self, id: u64) -> Result<Option<Session>> {
        let x = self.begin().await?;
        self.session_in(&x, id).await
    }

    /// Renews session `id` for `ttl` from now. `ESTALE` once it ended:
    /// its client was blocklisted and must mount again. One past its time
    /// but not yet ended is renewed: its opens are still there.
    pub async fn renew_session(&self, id: u64, ttl: Duration) -> Result<Session> {
        self.run(async |x| {
            let Some(mut s) = self.session_in(x, id).await? else {
                return Err(Errno::Stale.into());
            };
            if s.ended {
                return Err(Errno::Stale.into());
            }
            s.expires_ms = s.expires_ms.max(now_ms() + ttl.as_millis() as u64);
            x.put(&self.table, &session(id), ATTR, &s.encode())?;
            Ok(s)
        })
        .await
    }

    /// Every session, ended or not.
    pub async fn sessions(&self) -> Result<Vec<Session>> {
        let x = self.begin().await?;
        let mut out = Vec::new();
        let mut from = SESSIONS.to_vec();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: SESSIONS,
                limit: 256,
            };
            let page = x.scan(&self.table, &scan).await?;
            for r in &page.rows {
                let id = session_id(&r.row).ok_or_else(|| corrupt("a bad session row"))?;
                if let Some((_, v)) = r.columns.iter().find(|(c, _)| c == ATTR) {
                    out.push(Session::decode(id, v)?);
                }
            }
            match page.more {
                Some(m) => from = m,
                None => return Ok(out),
            }
        }
    }

    /// Ends session `id`: at once if `expired_by` is None (an unmount),
    /// else only if it was past its time then. The ended session, or None
    /// if there is none or it was renewed. Its caller blocklists the
    /// session's client and then drops it ([`Fs::drop_session`]).
    pub async fn end_session(&self, id: u64, expired_by: Option<u64>) -> Result<Option<Session>> {
        self.run(async |x| {
            let Some(mut s) = self.session_in(x, id).await? else {
                return Ok(None);
            };
            if s.ended {
                return Ok(Some(s));
            }
            if let Some(now) = expired_by
                && now <= s.expires_ms
            {
                return Ok(None);
            }
            s.ended = true;
            s.expired = expired_by.is_some();
            x.put(&self.table, &session(id), ATTR, &s.encode())?;
            Ok(Some(s))
        })
        .await
    }

    /// Drops ended session `id` and its open records, a batch per
    /// transaction: the files it had open, which its caller reclaims if
    /// they have no links ([`Fs::reclaim`]).
    pub async fn drop_session(&self, id: u64) -> Result<Vec<u64>> {
        match self.session(id).await? {
            Some(s) if s.ended => self.drop_session_locks(id).await?,
            _ => {}
        }
        let mut inodes = Vec::new();
        loop {
            let batch = self
                .run(async |x| {
                    match self.session_in(x, id).await? {
                        Some(s) if s.ended => {}
                        Some(_) => return Err(Errno::Inval.into()),
                        None => return Ok(None),
                    }
                    let prefix = opened_by(id);
                    let scan = Scan {
                        from: &prefix,
                        to: None,
                        prefix: &prefix,
                        limit: DROP_BATCH,
                    };
                    let page = x.scan(&self.table, &scan).await?;
                    let mut got = Vec::new();
                    for r in &page.rows {
                        let ino = second(&r.row).ok_or_else(|| corrupt("a bad open row"))?;
                        x.delete(&self.table, &r.row, OPEN)?;
                        x.delete(&self.table, &open(ino, id), OPEN)?;
                        got.push(ino);
                    }
                    if got.is_empty() && page.more.is_none() {
                        x.delete(&self.table, &session(id), ATTR)?;
                    }
                    Ok(Some(got))
                })
                .await?;
            match batch {
                None => return Ok(inodes),
                Some(got) => inodes.extend(got),
            }
        }
    }

    /// Whether a live session has `ino` open, as `x` reads it.
    pub(crate) async fn is_open(&self, x: &Txn<'_>, ino: u64) -> Result<bool> {
        let prefix = opens_of(ino);
        let mut from = prefix.clone();
        let now = now_ms();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: &prefix,
                limit: 64,
            };
            let page = x.scan(&self.table, &scan).await?;
            for r in &page.rows {
                let sid = second(&r.row).ok_or_else(|| corrupt("a bad open row"))?;
                if let Some(s) = self.session_in(x, sid).await?
                    && s.live(now)
                {
                    return Ok(true);
                }
            }
            match page.more {
                Some(m) => from = m,
                None => return Ok(false),
            }
        }
    }

    /// Whether a live session has `ino` open.
    pub async fn open_anywhere(&self, ino: u64) -> Result<bool> {
        let x = self.begin().await?;
        self.is_open(&x, ino).await
    }

    /// Opens file `ino` in session `sid` for `c`, to read and or `write`:
    /// its attributes, which carry the size and data version its client
    /// reads and writes under. Directories aren't opened here; their
    /// reads check permission as they go.
    pub async fn open_file(
        &self,
        c: &Creds,
        sid: u64,
        ino: u64,
        read: bool,
        write: bool,
    ) -> Result<Attr> {
        self.open_as(c, sid, ino, read, write, false).await
    }

    /// Takes up an open of `ino` an earlier process of session `sid`'s
    /// mount answered (D594). If the session's record has the file open
    /// so, its opener was checked then: it is that open, not counted
    /// again, whose close is still to come. Else it is a fresh one,
    /// checked for `c`.
    pub async fn reopen_file(
        &self,
        c: &Creds,
        sid: u64,
        ino: u64,
        read: bool,
        write: bool,
    ) -> Result<Attr> {
        self.open_as(c, sid, ino, read, write, true).await
    }

    async fn open_as(
        &self,
        c: &Creds,
        sid: u64,
        ino: u64,
        read: bool,
        write: bool,
        again: bool,
    ) -> Result<Attr> {
        self.run(async |x| {
            let s = self.live_session(x, sid, now_ms()).await?;
            if write && s.readonly {
                return Err(Errno::RoFs.into());
            }
            let a = Work::default().get(self, x, ino).await?;
            match a.kind {
                Kind::File => {}
                Kind::Dir => return Err(Errno::IsDir.into()),
                _ => return Err(Errno::Inval.into()),
            }
            let row = open(ino, sid);
            let mut o = match x.get(&self.table, &row, OPEN).await? {
                Some(v) => Opens::decode(&v)?,
                None => Opens::default(),
            };
            if again
                && (read || write)
                && o.all > 0
                && (!read || o.reading > 0)
                && (!write || o.writing > 0)
            {
                return Ok(a);
            }
            let want = if read { R } else { 0 } | if write { W } else { 0 };
            if want != 0 {
                check(c, &a, want)?;
            }
            o.all = o.all.checked_add(1).ok_or(Errno::MFile)?;
            o.writing += u32::from(write);
            o.reading = o.reading.saturating_add(u32::from(read));
            x.put(&self.table, &row, OPEN, &o.encode())?;
            x.put(&self.table, &opened(sid, ino), OPEN, &[])?;
            // A reclaim that removes it now conflicts with this open.
            x.lock(&self.table, &inode(ino), ATTR)?;
            Ok(a)
        })
        .await
    }

    /// Commits what an open of `ino` in session `sid` wrote (F5): the
    /// size grows to `w.end` unless a truncate moved the data version past
    /// `w.version` meanwhile, and the times are `w.mtime`. The file's new
    /// attributes.
    pub async fn commit_written(&self, sid: u64, ino: u64, w: &Written) -> Result<Attr> {
        self.run(async |x| {
            self.live_session(x, sid, now_ms()).await?;
            let o = match x.get(&self.table, &open(ino, sid), OPEN).await? {
                Some(v) => Opens::decode(&v)?,
                None => return Err(Errno::Stale.into()),
            };
            if o.writing == 0 {
                return Err(Errno::Stale.into());
            }
            let mut work = Work::default();
            let a = work.update(self, x, ino, |a| apply_written(a, w)).await?;
            work.flush(self, x).await?;
            Ok(a)
        })
        .await
    }

    /// Raises `ino`'s high-water mark to cover byte `end` (D483), for a
    /// session that has it open for writing: a client calls this before
    /// it first writes past the mark. The file's attributes.
    pub async fn raise_mark(&self, sid: u64, ino: u64, end: u64) -> Result<Attr> {
        let want = end
            .checked_add((1 << hyperstor_placement::SEGMENT_SHIFT) - 1)
            .ok_or(Errno::FBig)?
            >> hyperstor_placement::SEGMENT_SHIFT
            << hyperstor_placement::SEGMENT_SHIFT;
        self.run(async |x| {
            self.live_session(x, sid, now_ms()).await?;
            let o = match x.get(&self.table, &open(ino, sid), OPEN).await? {
                Some(v) => Opens::decode(&v)?,
                None => return Err(Errno::Stale.into()),
            };
            if o.writing == 0 {
                return Err(Errno::BadF.into());
            }
            let mut w = Work::default();
            let mut a = w.get(self, x, ino).await?;
            if a.mark < want {
                a.mark = want;
                w.set(ino, a.clone());
                w.flush(self, x).await?;
            }
            Ok(a)
        })
        .await
    }

    /// Closes one open of `ino` in session `sid` (`writing` if it was for
    /// writing), committing `written` first as [`Fs::commit_written`]
    /// does, in the same transaction. The file's attributes: if its links
    /// are gone, its caller reclaims it ([`Fs::reclaim`]), which keeps it
    /// while another session has it open.
    pub async fn close_file(
        &self,
        sid: u64,
        ino: u64,
        writing: bool,
        written: Option<&Written>,
        reads: Option<bool>,
    ) -> Result<Attr> {
        self.run(async |x| {
            let s = self.live_session(x, sid, now_ms()).await?;
            let row = open(ino, sid);
            let mut o = match x.get(&self.table, &row, OPEN).await? {
                Some(v) => Opens::decode(&v)?,
                None => return Err(Errno::Stale.into()),
            };
            if o.all == 0 || (writing && o.writing == 0) {
                // A hostile guest closes one open twice, by handles it
                // made up (D594): its own loss.
                if s.map.is_some() {
                    return Err(Errno::Stale.into());
                }
                return Err(corrupt("an open record without opens"));
            }
            o.all -= 1;
            o.writing -= u32::from(writing);
            o.reading -= u32::from(reads == Some(true) && o.reading > 0);
            o.reading = o.reading.min(o.all);
            if o.all == 0 {
                x.delete(&self.table, &row, OPEN)?;
                x.delete(&self.table, &opened(sid, ino), OPEN)?;
            } else {
                x.put(&self.table, &row, OPEN, &o.encode())?;
            }
            // Gone in a rollback (D511): the open record goes all the
            // same, and the file answers it is stale.
            if x.get(&self.table, &inode(ino), ATTR).await?.is_none() {
                return Ok(None);
            }
            let mut work = Work::default();
            let a = match written {
                Some(w) if writing => {
                    let a = work.update(self, x, ino, |a| apply_written(a, w)).await?;
                    work.flush(self, x).await?;
                    a
                }
                _ => {
                    // Locked, as an open's is, against a reclaim racing it.
                    x.lock(&self.table, &inode(ino), ATTR)?;
                    work.get(self, x, ino).await?
                }
            };
            Ok(Some(a))
        })
        .await?
        .ok_or_else(|| Errno::Stale.into())
    }
}

/// F5's commit: size as a maximum under the same data version, times.
fn apply_written(a: &mut Attr, w: &Written) {
    if w.version == a.data_version && w.end > a.size {
        a.size = w.end;
    }
    if w.mtime > a.mtime {
        a.mtime = w.mtime;
    }
    a.ctime = Time::now().max(a.mtime);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let s = Session {
            id: 9,
            client: 77,
            host: "host-a".into(),
            readonly: true,
            checked: false,
            map: None,
            made_ms: 1,
            expires_ms: 30_001,
            ended: false,
            expired: false,
        };
        assert_eq!(Session::decode(9, &s.encode()).unwrap(), s);
        // D490's flag, and a record written before it: not checked.
        let vm = Session {
            checked: true,
            ..s.clone()
        };
        assert_eq!(Session::decode(9, &vm.encode()).unwrap(), vm);
        let old = vm.encode();
        assert_eq!(Session::decode(9, &old[..old.len() - 1]).unwrap(), s);
        // A mapped one, which a build from before maps refuses to read.
        let mapped = Session {
            checked: true,
            map: Some(Rc::new(IdMap {
                owner: "alice".into(),
                extents: vec![crate::idmap::Extent {
                    guest: 0,
                    stored: 1_000_000,
                    len: 65536,
                }],
                groups: Vec::new(),
            })),
            ..s.clone()
        };
        assert_eq!(Session::decode(9, &mapped.encode()).unwrap(), mapped);
        assert_ne!(mapped.encode()[0], V1);
        let gone = Session {
            ended: true,
            expired: true,
            ..s.clone()
        };
        assert_eq!(Session::decode(9, &gone.encode()).unwrap(), gone);
        assert!(s.live(30_001) && !s.live(30_002));
        assert!(
            !Session {
                ended: true,
                ..s.clone()
            }
            .live(0)
        );
        let o = Opens {
            all: 3,
            writing: 1,
            reading: 2,
        };
        assert_eq!(Opens::decode(&o.encode()).unwrap(), o);
        // One from before reads were counted (D594): none known.
        let b = o.encode();
        let old = Opens::decode(&b[..b.len() - 4]).unwrap();
        assert_eq!((old.all, old.writing, old.reading), (3, 1, 0));
    }

    #[test]
    fn written_grows_the_size_only_under_its_version() {
        let mut a = Attr::new(Kind::File, 0o644, 1, 1, Time { sec: 5, nsec: 0 });
        a.size = 100;
        a.data_version = 2;
        let at = Time { sec: 10, nsec: 0 };
        apply_written(
            &mut a,
            &Written {
                end: 50,
                version: 2,
                mtime: at,
            },
        );
        assert_eq!((a.size, a.mtime), (100, at), "never shrinks");
        apply_written(
            &mut a,
            &Written {
                end: 500,
                version: 1,
                mtime: at,
            },
        );
        assert_eq!(a.size, 100, "written before a truncate");
        apply_written(
            &mut a,
            &Written {
                end: 500,
                version: 2,
                mtime: at,
            },
        );
        assert_eq!(a.size, 500);
    }
}
