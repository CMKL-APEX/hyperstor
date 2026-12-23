//! Transactions on transactional tables (32-kv-transactions.md §35):
//! snapshot isolation (D425), each key's versions kept by commit
//! timestamp (D426, D429), timestamps from the map service's leader
//! (D428).
//!
//! A [`Txn`] reads a snapshot at its start timestamp and keeps its writes
//! until [`Txn::commit`]. A transaction whose writes are all in one range
//! commits in one operation on it (D35): the range's primary checks that
//! no read at the commit's timestamp or later was served (D446) and that
//! no key written has a version after the start or a lock (D431), then
//! puts the versions. One whose writes span ranges commits in two phases
//! (D427, K2): it locks every key (prewrite), the primary key first, then
//! commits the primary, which commits the transaction; the other keys are
//! committed in the background, or by a reader that meets their locks
//! first (`Store::resolve`).
//!
//! A column's keys are its row and column, both encoded as rows are
//! (§28.2), then a slot: 0 for a lock, else a version's timestamp's
//! bitwise complement, so versions sort newest first (D429).

use crate::keys::*;
use crate::{
    ATTEMPTS, KvError, NS_KV, PAGE, Page, Range, Row, Scan, Store, Table, Use, conflict,
    range_name, shown,
};
use hyperstor_client::ClientError;
use hyperstor_codec::{Dec, Enc};
use hyperstor_proto::{Code, WireOp};
use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

/// The largest value a transactional table keeps (D429): a lock carries
/// it, so a reader that finishes another's transaction has it.
pub const MAX_VALUE: usize = 64 << 10;

/// How long a lock lives past its transaction's start, unless renewed
/// (D432).
pub const TTL: Duration = Duration::from_secs(3);

/// How often a transaction in its commit renews its primary's lock.
const RENEW_EVERY: Duration = Duration::from_secs(1);

/// No transaction runs longer (D432): its locks are dead by then, and old
/// versions may be collected (§35.6).
pub const MAX_AGE: Duration = Duration::from_secs(600);

/// A reader's wait for a lock whose transaction lives (§35.4).
const WAIT: Duration = Duration::from_millis(50);

/// A lock's slot.
const LOCK: u64 = 0;

/// The format of a version's record.
const VERSION_V1: u8 = 1;

/// The format of a lock's record.
const LOCK_V1: u8 = 1;

fn us(d: Duration) -> u64 {
    d.as_micros() as u64
}

/// The slot past a transaction's own: `[LOCK, through(s))` holds a key's
/// lock, the versions committed after `s`, and the `rollback` of the
/// transaction that started at `s`, which its prewrite must not pass
/// (I538).
fn through(s: u64) -> u64 {
    // Timestamps are never 0, so `!s` is below the largest slot.
    (!s) + 1
}

/// A key of a transaction: table id, row and column.
pub type Key = (u64, Vec<u8>, Vec<u8>);

/// What a version records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Put = 1,
    Delete = 2,
    /// The key was locked, not changed: readers look past it, writers
    /// conflict with it as with a write (§35.4).
    Lock = 3,
    /// A transaction undone: readers look past it, and its prewrite, if
    /// late, fails on it.
    Rollback = 4,
}

impl Kind {
    fn from_u8(k: u8) -> Option<Kind> {
        Some(match k {
            1 => Kind::Put,
            2 => Kind::Delete,
            3 => Kind::Lock,
            4 => Kind::Rollback,
            _ => return None,
        })
    }
}

/// A committed version (§35.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    /// Its transaction's start timestamp.
    pub start: u64,
    pub kind: Kind,
    /// Empty but for [`Kind::Put`].
    pub value: Vec<u8>,
}

impl Version {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(VERSION_V1)
            .u64(self.start)
            .u8(self.kind as u8)
            .bytes(&self.value);
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Version, KvError> {
        let mut d = Dec::new(b);
        if d.u8()? != VERSION_V1 {
            return Err(KvError::Corrupt("a version's format".into()));
        }
        let start = d.u64()?;
        let k = d.u8()?;
        let kind = Kind::from_u8(k).ok_or_else(|| KvError::Corrupt(format!("version kind {k}")))?;
        let value = d.bytes()?.to_vec();
        d.finish()?;
        Ok(Version { start, kind, value })
    }
}

fn rollback(start: u64) -> Vec<u8> {
    Version {
        start,
        kind: Kind::Rollback,
        value: Vec::new(),
    }
    .encode()
}

/// A lock (§35.2): a transaction across ranges in flight on a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lock {
    /// The transaction's primary key, whose cell says what became of it.
    pub primary: Key,
    /// The transaction's start timestamp.
    pub start: u64,
    /// Microseconds past `start` it lives, unless renewed (D432).
    pub ttl: u64,
    /// What the key's version will be.
    pub kind: Kind,
    pub value: Vec<u8>,
    /// On the primary, the transaction's other keys (for async commit,
    /// K4); empty on the others.
    pub secondaries: Vec<Key>,
}

fn key_to(e: &mut Enc, k: &Key) {
    e.u64(k.0).bytes(&k.1).bytes(&k.2);
}

fn key_from(d: &mut Dec) -> Result<Key, KvError> {
    Ok((d.u64()?, d.bytes()?.to_vec(), d.bytes()?.to_vec()))
}

impl Lock {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(LOCK_V1);
        key_to(&mut e, &self.primary);
        e.u64(self.start)
            .u64(self.ttl)
            .u8(self.kind as u8)
            .bytes(&self.value)
            .u32(self.secondaries.len() as u32);
        for k in &self.secondaries {
            key_to(&mut e, k);
        }
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Lock, KvError> {
        let mut d = Dec::new(b);
        if d.u8()? != LOCK_V1 {
            return Err(KvError::Corrupt("a lock's format".into()));
        }
        let primary = key_from(&mut d)?;
        let start = d.u64()?;
        let ttl = d.u64()?;
        let k = d.u8()?;
        let kind = Kind::from_u8(k).ok_or_else(|| KvError::Corrupt(format!("lock kind {k}")))?;
        let value = d.bytes()?.to_vec();
        let n = d.u32()?;
        let mut secondaries = Vec::new();
        for _ in 0..n {
            secondaries.push(key_from(&mut d)?);
        }
        d.finish()?;
        Ok(Lock {
            primary,
            start,
            ttl,
            kind,
            value,
            secondaries,
        })
    }

    /// Whether it is dead at timestamp `now`: past its time-to-live, or
    /// past the longest a transaction runs.
    pub fn expired(&self, now: u64) -> bool {
        now > self.start.saturating_add(self.ttl) || now > self.start.saturating_add(us(MAX_AGE))
    }

    fn version(&self) -> Vec<u8> {
        Version {
            start: self.start,
            kind: self.kind,
            value: self.value.clone(),
        }
        .encode()
    }
}

/// The keys of `column` in `row` begin with this: the row, then the
/// column, both encoded as rows are.
pub fn cell(row: &[u8], column: &[u8]) -> Vec<u8> {
    let mut k = row_start(row);
    k.extend_from_slice(&encode_row(column));
    k
}

/// The key of `slot` of `column` in `row`.
pub fn slot_key(row: &[u8], column: &[u8], slot: u64) -> Vec<u8> {
    let mut k = cell(row, column);
    k.extend_from_slice(&slot.to_be_bytes());
    k
}

/// The key of the version committed at `ts`.
pub fn version_key(row: &[u8], column: &[u8], ts: u64) -> Vec<u8> {
    slot_key(row, column, !ts)
}

/// A key's row, column and slot; none if it isn't a transactional key.
pub fn parse(k: &[u8]) -> Option<(Vec<u8>, Vec<u8>, u64)> {
    let at = k.len().checked_sub(8)?;
    let (body, slot) = k.split_at(at);
    let (row, rest) = split_key(body)?;
    let mut c = vec![USER];
    c.extend_from_slice(rest);
    let (column, tail) = split_key(&c)?;
    tail.is_empty()
        .then(|| (row, column, u64::from_be_bytes(slot.try_into().unwrap())))
}

/// A lock a read met: row, column, its record as stored, and the lock.
type Met = (Vec<u8>, Vec<u8>, Vec<u8>, Lock);

/// What a snapshot at `s` reads from keys fed in order: per column, the
/// newest version at or before `s` that puts or deletes, and the locks of
/// transactions that started at or before `s`, which must be resolved
/// before the read stands.
struct Fold {
    s: u64,
    /// The column being read, by its keys' prefix.
    cell: Vec<u8>,
    /// Its value is known: its older versions are skipped.
    settled: bool,
    rows: Vec<Row>,
    /// The row of the last key fed.
    last: Option<Vec<u8>>,
    locks: Vec<Met>,
}

impl Fold {
    fn new(s: u64) -> Fold {
        Fold {
            s,
            cell: Vec::new(),
            settled: false,
            rows: Vec::new(),
            last: None,
            locks: Vec::new(),
        }
    }

    fn feed(&mut self, k: &[u8], v: &[u8]) -> Result<(), KvError> {
        let (row, column, slot) =
            parse(k).ok_or_else(|| KvError::Corrupt("a transactional key".into()))?;
        self.last = Some(row.clone());
        let cell = &k[..k.len() - 8];
        if cell != self.cell.as_slice() {
            self.cell = cell.to_vec();
            self.settled = false;
        }
        if self.settled {
            return Ok(());
        }
        if slot == LOCK {
            // A transaction that started later commits after `s`: its
            // lock doesn't matter to this read.
            let l = Lock::decode(v)?;
            if l.start <= self.s {
                self.locks.push((row, column, v.to_vec(), l));
            }
            return Ok(());
        }
        if !slot > self.s {
            return Ok(());
        }
        let v = Version::decode(v)?;
        match v.kind {
            Kind::Put => {
                self.settled = true;
                match self.rows.last_mut() {
                    Some(r) if r.row == row => r.columns.push((column, v.value)),
                    _ => self.rows.push(Row {
                        row,
                        columns: vec![(column, v.value)],
                    }),
                }
            }
            Kind::Delete => self.settled = true,
            Kind::Lock | Kind::Rollback => {}
        }
        Ok(())
    }
}

/// A write kept until commit.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Pending {
    Put(Vec<u8>),
    Delete,
    Lock,
}

/// What became of a transaction, by its primary key's cell.
enum Status {
    Committed(u64),
    Undone,
    /// Its lock, as stored, and decoded.
    Locked(Vec<u8>, Lock),
    /// Neither lock nor version: its prewrite hasn't landed, or never will.
    Absent,
}

/// What an operation on a range came to.
/// Which of a cell's versions, newest first as (commit timestamp, kind),
/// a sweep removes at collection point `s` (§35.6, D430): the newest that
/// puts or deletes at or before `s` stays, unless it deletes; everything
/// older than `s` but that goes, `rollback`s included. One at `s` exactly
/// that isn't the newest put or delete stays: a transaction that started
/// at `s` may still be refused by its `rollback` (I538).
pub fn collectable(versions: &[(u64, Kind)], s: u64) -> Vec<usize> {
    let mut out = Vec::new();
    let mut kept = false;
    for (i, &(c, kind)) in versions.iter().enumerate() {
        if c > s {
            continue;
        }
        let value = matches!(kind, Kind::Put | Kind::Delete);
        if value && !kept {
            kept = true;
            // A delete at or before `s` reads as no version at all.
            if kind == Kind::Delete {
                out.push(i);
            }
        } else if c < s {
            out.push(i);
        }
    }
    out
}

/// What a sweep of one range did (§35.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Swept {
    /// Its safe mark now.
    pub safe: u64,
    /// Locks below the mark resolved.
    pub resolved: usize,
    /// Versions and `rollback`s removed.
    pub removed: usize,
    /// Whether a later sweep, at a later collection point, may find more:
    /// a cell kept more than one version, or a lock.
    pub more: bool,
    /// A lock below the mark whose transaction still lives (a clock that
    /// jumped, or a test's short safe point): left, and the range not
    /// reported swept (D516).
    pub unresolved: bool,
}

/// Keys a sweep removes in one operation.
const SWEEP_DELS: usize = 256;

enum Outcome {
    Applied,
    /// An assertion failed, the range as it was.
    Failed,
    /// The range changed, or doesn't hold every row: route again.
    Moved,
}

/// Why a write's assertions failed, by its keys' cells.
enum Blocked {
    /// Every key has this transaction's lock: an earlier try applied.
    Ours,
    /// Locks of transactions that ended were resolved, or nothing blocks
    /// any more: try again.
    Retry,
    /// A version at or after the start, or a lock of a transaction alive.
    Conflict,
}

/// Where a commit stops short, as a client that stops would (tests of
/// K2's resolution).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopAfter {
    /// Every key locked; nothing committed.
    Prewrite,
    /// The primary committed; the other keys' locks left.
    Primary,
    /// As `Primary`, but the commit answers [`KvError::Stopped`], as a
    /// client that lost the answer would see it (D473).
    Lost,
}

/// A transaction (§35.4): reads at its start, writes kept until
/// [`Txn::commit`].
pub struct Txn<'a> {
    store: &'a Store,
    start: u64,
    began: Instant,
    /// By table id, row and column.
    writes: BTreeMap<Key, Pending>,
    tables: HashMap<u64, Table>,
    /// The first key written: the primary, if it commits in two phases.
    first: Option<Key>,
    stop: Option<StopAfter>,
    /// Begun at a timestamp given ([`Store::begin_at`]): reads only.
    read_only: bool,
    /// Count deltas to put at commit (§28.9, §35.4): the table's id and
    /// their sum.
    counts: Option<(u64, Vec<i64>)>,
}

fn transactional(t: &Table) -> Result<(), KvError> {
    match t.transactional {
        true => Ok(()),
        false => Err(KvError::NotTransactional(shown(&t.name))),
    }
}

impl Store {
    /// Sweeps range `r` of a transactional table (§35.6; D514–D516):
    /// raises its safe mark to `safe`, resolves every lock below the mark,
    /// then removes what [`collectable`] says at `collect`, never above the
    /// mark. `None` if its table isn't transactional (nothing to do) or is
    /// gone; [`KvError::Conflict`] if the range changed under it (a split,
    /// a merge, another sweep): swept again later.
    pub async fn sweep(
        &self,
        r: &Range,
        safe: u64,
        collect: u64,
    ) -> Result<Option<Swept>, KvError> {
        let Some(t) = self.table_by_id(r.table).await? else {
            return Ok(None);
        };
        if !t.transactional || r.state != crate::State::Serving {
            return Ok(None);
        }
        let name = range_name(r.id);
        let pool = t.index_pool;
        // 1. The mark first: no transaction below it starts a lock after.
        let mark = r.safe.max(safe);
        if mark > r.safe {
            let mut ops = vec![r.epoch_assertion(), r.safe_assertion()];
            ops.extend(Range::safe_op(mark));
            match self.client.exec(pool, NS_KV, &name, &ops).await {
                Ok(()) => {}
                Err(e) if conflict(&e) => return Err(KvError::Conflict),
                Err(e) => return Err(e.into()),
            }
        }
        let s = collect.min(mark);
        let mut done = Swept {
            safe: mark,
            resolved: 0,
            removed: 0,
            more: false,
            unresolved: false,
        };
        // 2. Every cell, in pages; a cell may span two.
        let end = r.end_key();
        let mut from = row_start(&r.start);
        let mut cell: Vec<u8> = Vec::new();
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut dels: Vec<Vec<u8>> = Vec::new();
        loop {
            let Some(l) = self
                .client
                .lookup(pool, NS_KV, &name, &from, Some(&end), PAGE)
                .await?
            else {
                return Err(KvError::Conflict);
            };
            if crate::Range::from_attrs(r.id, &l.attrs)?.epoch != r.epoch {
                return Err(KvError::Conflict);
            }
            let full = l.kv.len() == PAGE as usize;
            for (k, v) in l.kv {
                from = k.clone();
                from.push(0);
                if k.len() < 8 || parse(&k).is_none() {
                    continue;
                }
                let c = &k[..k.len() - 8];
                if c != cell.as_slice() && !entries.is_empty() {
                    self.sweep_cell(&t, &entries, mark, s, &mut dels, &mut done)
                        .await?;
                    entries.clear();
                }
                cell = c.to_vec();
                entries.push((k, v));
                if dels.len() >= SWEEP_DELS {
                    self.sweep_dels(pool, &name, r, &mut dels, &mut done)
                        .await?;
                }
            }
            if !full {
                break;
            }
        }
        if !entries.is_empty() {
            self.sweep_cell(&t, &entries, mark, s, &mut dels, &mut done)
                .await?;
        }
        self.sweep_dels(pool, &name, r, &mut dels, &mut done)
            .await?;
        Ok(Some(done))
    }

    /// One cell's part of [`Self::sweep`]: its keys and records in order,
    /// the lock first.
    async fn sweep_cell(
        &self,
        t: &Table,
        entries: &[(Vec<u8>, Vec<u8>)],
        mark: u64,
        s: u64,
        dels: &mut Vec<Vec<u8>>,
        done: &mut Swept,
    ) -> Result<(), KvError> {
        let mut versions = Vec::new();
        for (k, v) in entries {
            let Some((row, column, slot)) = parse(k) else {
                continue;
            };
            if slot == LOCK {
                done.more = true;
                let lock = Lock::decode(v)?;
                if lock.start < mark {
                    // Dead long since (D432, D515): what it came to is
                    // written now; its cell is swept next time.
                    match self.resolve(t, &row, &column, v, &lock, false).await? {
                        true => done.resolved += 1,
                        false => done.unresolved = true,
                    }
                    return Ok(());
                }
                continue;
            }
            versions.push((!slot, Version::decode(v)?.kind));
        }
        let gone = collectable(&versions, s);
        let left = versions.len() - gone.len();
        if left > 1 || (left == 1 && gone.is_empty() && versions[0].1 != Kind::Put) {
            done.more = true;
        }
        // The lock, if any, came first: versions are the last keys.
        let first = entries.len() - versions.len();
        for i in gone {
            dels.push(entries[first + i].0.clone());
        }
        Ok(())
    }

    /// Removes `dels` from range `r`, under its epoch.
    async fn sweep_dels(
        &self,
        pool: u32,
        name: &[u8],
        r: &Range,
        dels: &mut Vec<Vec<u8>>,
        done: &mut Swept,
    ) -> Result<(), KvError> {
        if dels.is_empty() {
            return Ok(());
        }
        let mut ops = vec![r.epoch_assertion()];
        let n = dels.len();
        ops.extend(dels.drain(..).map(WireOp::KvDel));
        match self.client.exec(pool, NS_KV, name, &ops).await {
            Ok(()) => {
                done.removed += n;
                Ok(())
            }
            Err(e) if conflict(&e) => Err(KvError::Conflict),
            Err(e) => Err(e.into()),
        }
    }

    /// Begins a transaction: its start timestamp from the leader (D428).
    pub async fn begin(&self) -> Result<Txn<'_>, KvError> {
        let start = self.client.timestamp().await?;
        Ok(Txn {
            store: self,
            start,
            began: Instant::now(),
            writes: BTreeMap::new(),
            tables: HashMap::new(),
            first: None,
            stop: None,
            read_only: false,
            counts: None,
        })
    }

    /// A transaction that reads at `at`, a timestamp the oracle gave
    /// already (a filesystem snapshot's, 29-hsfs.md §32.7, D510): it sees
    /// what was committed by then, and may not write
    /// ([`KvError::ReadOnly`]). Versions are kept until K3's collection,
    /// which a snapshot's timestamp holds back (D430).
    pub fn begin_at(&self, at: u64) -> Txn<'_> {
        Txn {
            store: self,
            start: at,
            began: Instant::now(),
            writes: BTreeMap::new(),
            tables: HashMap::new(),
            first: None,
            stop: None,
            read_only: true,
            counts: None,
        }
    }

    /// Keys of `t` in `[from, to)` read at `s`, folded, from the range
    /// that holds `row`, every page; `settle` stops at the first column
    /// settled.
    async fn fold_at(
        &self,
        t: &Table,
        row: &[u8],
        from: &[u8],
        to: &[u8],
        s: u64,
        settle: bool,
    ) -> Result<Fold, KvError> {
        let mut fold = Fold::new(s);
        let mut from = from.to_vec();
        loop {
            let (_, _, kv) = self.read_keys(t, row, &from, to, PAGE, s).await?;
            let full = kv.len() == PAGE as usize;
            for (k, v) in kv {
                fold.feed(&k, &v)?;
                if settle && fold.settled {
                    return Ok(fold);
                }
                from = k;
                from.push(0);
            }
            if !full {
                return Ok(fold);
            }
        }
    }

    /// The table with id `id`, if it exists.
    async fn table_by_id(&self, id: u64) -> Result<Option<Table>, KvError> {
        if let Some(t) = self.by_id.borrow().get(&id) {
            return Ok(Some(t.clone()));
        }
        let mut from = Vec::new();
        loop {
            let ts = self.tables(&from, PAGE as usize).await?;
            let full = ts.len() == PAGE as usize;
            for t in ts {
                from = t.name.clone();
                from.push(0);
                self.by_id.borrow_mut().insert(t.id, t);
            }
            if !full {
                break;
            }
        }
        Ok(self.by_id.borrow().get(&id).cloned())
    }

    /// Applies `ops` to the range of `t` that holds every one of `rows`,
    /// under its epoch.
    async fn exec_on(&self, t: &Table, rows: &[&[u8]], ops: &[WireOp]) -> Result<Outcome, KvError> {
        let r = self.range_for(t, rows[0], Use::Write).await?;
        if !rows[1..].iter().all(|row| r.writes(row)) {
            return Ok(Outcome::Moved);
        }
        let mut all = vec![r.epoch_assertion()];
        all.extend(ops.iter().cloned());
        match self
            .client
            .exec(t.index_pool, NS_KV, &range_name(r.id), &all)
            .await
        {
            Ok(()) => Ok(Outcome::Applied),
            Err(e) if conflict(&e) => match self.read_range(t, r.id).await? {
                Some(now) if now.epoch == r.epoch => Ok(Outcome::Failed),
                _ => Ok(Outcome::Moved),
            },
            Err(e) => Err(e.into()),
        }
    }

    /// Applies `ops` to the range that holds `row` of `t`: whether its
    /// assertions held.
    async fn on_row(&self, t: &Table, row: &[u8], ops: &[WireOp]) -> Result<bool, KvError> {
        for _ in 0..ATTEMPTS {
            match self.exec_on(t, &[row], ops).await? {
                Outcome::Applied => return Ok(true),
                Outcome::Failed => return Ok(false),
                Outcome::Moved => continue,
            }
        }
        Err(KvError::Exhausted(
            ATTEMPTS,
            "the range kept changing".into(),
        ))
    }

    /// The slots in `[from, to)` of `column` in `row`, with their records,
    /// every page.
    async fn cell_keys(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        from: u64,
        to: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>, KvError> {
        let end = slot_key(row, column, to);
        let mut k = slot_key(row, column, from);
        let mut out = Vec::new();
        loop {
            let (_, _, kv) = self.read_keys(t, row, &k, &end, PAGE, 0).await?;
            let full = kv.len() == PAGE as usize;
            for (key, v) in kv {
                let (_, _, slot) =
                    parse(&key).ok_or_else(|| KvError::Corrupt("a transactional key".into()))?;
                k = key;
                k.push(0);
                out.push((slot, v));
            }
            if !full {
                return Ok(out);
            }
        }
    }

    /// What became of the transaction that started at `start`, whose
    /// primary is `column` of `row` in `t`.
    async fn status(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        start: u64,
    ) -> Result<Status, KvError> {
        for (slot, v) in self.cell_keys(t, row, column, LOCK, through(start)).await? {
            if slot == LOCK {
                let l = Lock::decode(&v)?;
                if l.start == start {
                    return Ok(Status::Locked(v, l));
                }
                continue;
            }
            let ver = Version::decode(&v)?;
            if ver.start == start {
                return Ok(match ver.kind {
                    Kind::Rollback => Status::Undone,
                    _ => Status::Committed(!slot),
                });
            }
        }
        Ok(Status::Absent)
    }

    /// Undoes the transaction that started at `start` on its primary key:
    /// removes its lock `held`, or, given none, asserts there is no lock;
    /// writes its `rollback` either way, so neither a late prewrite nor a
    /// late commit of the primary lands (§35.4).
    async fn undo_primary(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        start: u64,
        held: Option<&[u8]>,
    ) -> Result<bool, KvError> {
        let lock = slot_key(row, column, LOCK);
        let mut ops = vec![WireOp::AssertKv {
            key: lock.clone(),
            value: held.map(<[u8]>::to_vec),
        }];
        if held.is_some() {
            ops.push(WireOp::KvDel(lock));
        }
        ops.push(WireOp::KvPut(
            version_key(row, column, start),
            rollback(start),
        ));
        self.on_row(t, row, &ops).await
    }

    /// Replaces the lock `held` on `column` of `row` by what its
    /// transaction came to: its version at `commit`, or its `rollback`.
    /// False if the lock was gone: another got there first.
    async fn settle(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        held: &[u8],
        lock: &Lock,
        commit: Option<u64>,
    ) -> Result<bool, KvError> {
        let put = match commit {
            Some(c) => WireOp::KvPut(version_key(row, column, c), lock.version()),
            None => WireOp::KvPut(version_key(row, column, lock.start), rollback(lock.start)),
        };
        let k = slot_key(row, column, LOCK);
        let ops = [
            WireOp::AssertKv {
                key: k.clone(),
                value: Some(held.to_vec()),
            },
            WireOp::KvDel(k),
            put,
        ];
        self.on_row(t, row, &ops).await
    }

    /// Resolves `lock` (stored as `held`), found on `column` of `row` in
    /// `t` (§35.4): rolled forward if its transaction committed, removed
    /// if it was undone, and its transaction undone if its primary's lock
    /// is dead or its primary never got one. While the transaction lives,
    /// a reader (`wait`) waits for it; a writer is answered false and
    /// conflicts, so writers never wait on each other.
    async fn resolve(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        held: &[u8],
        lock: &Lock,
        wait: bool,
    ) -> Result<bool, KvError> {
        let pt = match lock.primary.0 == t.id {
            true => Some(t.clone()),
            false => self.table_by_id(lock.primary.0).await?,
        };
        let Some(pt) = pt else {
            // Its primary's table is gone, and with it what it said.
            self.settle(t, row, column, held, lock, None).await?;
            return Ok(true);
        };
        let (_, prow, pcol) = &lock.primary;
        let began = Instant::now();
        loop {
            let undone = match self.status(&pt, prow, pcol, lock.start).await? {
                Status::Committed(c) => {
                    self.settle(t, row, column, held, lock, Some(c)).await?;
                    return Ok(true);
                }
                Status::Undone => {
                    self.settle(t, row, column, held, lock, None).await?;
                    return Ok(true);
                }
                Status::Absent => self.undo_primary(&pt, prow, pcol, lock.start, None).await?,
                Status::Locked(pheld, plock) => {
                    let now = self.client.timestamp().await?;
                    if plock.expired(now) {
                        self.undo_primary(&pt, prow, pcol, lock.start, Some(&pheld))
                            .await?
                    } else if !wait {
                        return Ok(false);
                    } else {
                        false
                    }
                }
            };
            if !undone {
                // Alive, or another transaction's lock on the primary
                // keeps the rollback out for now.
                if began.elapsed() > MAX_AGE {
                    return Err(KvError::Exhausted(
                        ATTEMPTS,
                        "a lock outlived the longest transaction".into(),
                    ));
                }
                sleep(WAIT).await;
            }
        }
    }

    async fn resolve_all(&self, t: &Table, locks: Vec<Met>) -> Result<(), KvError> {
        for (row, column, held, lock) in locks {
            self.resolve(t, &row, &column, &held, &lock, true).await?;
        }
        Ok(())
    }

    /// What became of the transaction that started at `start`, whose
    /// primary key is `column` of `row` in `t`: its commit timestamp, or
    /// none if undone. One still in flight is waited for, or undone once
    /// its lock is dead; one whose prewrite never landed is undone. For
    /// clients that lost a commit's answer, and for tests.
    pub async fn outcome(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        start: u64,
    ) -> Result<Option<u64>, KvError> {
        transactional(t)?;
        loop {
            let undone = match self.status(t, row, column, start).await? {
                Status::Committed(c) => return Ok(Some(c)),
                Status::Undone => return Ok(None),
                Status::Absent => self.undo_primary(t, row, column, start, None).await?,
                Status::Locked(held, l) => {
                    let now = self.client.timestamp().await?;
                    l.expired(now)
                        && self
                            .undo_primary(t, row, column, start, Some(&held))
                            .await?
                }
            };
            if !undone {
                sleep(WAIT).await;
            }
        }
    }
}

/// Renews a transaction's primary lock every second until `stop`
/// (D432): its time-to-live counted from the transaction's start.
async fn renew(
    store: Store,
    t: Table,
    lock: Lock,
    began: Instant,
    held: Rc<RefCell<Vec<u8>>>,
    stop: Rc<Cell<bool>>,
) {
    let (_, row, column) = &lock.primary;
    let k = slot_key(row, column, LOCK);
    loop {
        sleep(RENEW_EVERY).await;
        if stop.get() {
            return;
        }
        let new = Lock {
            ttl: us(began.elapsed() + TTL),
            ..lock.clone()
        }
        .encode();
        let old = held.borrow().clone();
        let ops = [
            WireOp::AssertKv {
                key: k.clone(),
                value: Some(old),
            },
            WireOp::KvPut(k.clone(), new.clone()),
        ];
        match store.on_row(&t, row, &ops).await {
            Ok(true) if !stop.get() => *held.borrow_mut() = new,
            Ok(true) => {
                // Stopped meanwhile: the commit reads the lock again.
                *held.borrow_mut() = new;
                return;
            }
            // Committed or undone meanwhile.
            _ => return,
        }
    }
}

/// A key to commit, its lock as stored, and the lock.
type Locked = (Key, Vec<u8>, Lock);

/// Commits `keys`' locks, whose transaction committed at `c`: by range,
/// one operation each; a key whose lock is gone was settled by a reader.
async fn commit_rest(store: Store, tables: HashMap<u64, Table>, keys: Vec<Locked>, c: u64) {
    let mut todo = keys;
    for _ in 0..ATTEMPTS {
        if todo.is_empty() {
            return;
        }
        let mut groups: BTreeMap<u128, Vec<Locked>> = BTreeMap::new();
        for k in todo.drain(..) {
            let t = &tables[&k.0.0];
            let Ok(r) = store.range_for(t, &k.0.1, Use::Write).await else {
                return;
            };
            groups.entry(r.id).or_default().push(k);
        }
        for (_, g) in groups {
            let t = &tables[&g[0].0.0];
            let rows: Vec<&[u8]> = g.iter().map(|(k, _, _)| k.1.as_slice()).collect();
            let mut ops = Vec::new();
            for ((_, row, column), held, lock) in &g {
                let lk = slot_key(row, column, LOCK);
                ops.push(WireOp::AssertKv {
                    key: lk.clone(),
                    value: Some(held.clone()),
                });
                ops.push(WireOp::KvDel(lk));
                ops.push(WireOp::KvPut(version_key(row, column, c), lock.version()));
            }
            match store.exec_on(t, &rows, &ops).await {
                Ok(Outcome::Applied) => {}
                Ok(Outcome::Moved) => todo.extend(g),
                // A reader settled one of them: each on its own.
                Ok(Outcome::Failed) => {
                    for ((_, row, column), held, lock) in &g {
                        let _ = store.settle(t, row, column, held, lock, Some(c)).await;
                    }
                }
                // Left for readers to roll forward.
                Err(_) => return,
            }
        }
    }
}

impl<'a> Txn<'a> {
    /// Its start timestamp: what it reads.
    pub fn start(&self) -> u64 {
        self.start
    }

    /// The first key it wrote, by table, row and column: what
    /// [`Store::outcome`] asks after when its commit's outcome is unknown
    /// (D473). None if it wrote nothing.
    pub fn primary(&self) -> Option<(&Table, &[u8], &[u8])> {
        let (id, row, column) = self.first.as_ref()?;
        Some((&self.tables[id], row, column))
    }

    /// Stops its commit short, as a client that stops would.
    #[doc(hidden)]
    pub fn stop_after(&mut self, at: StopAfter) {
        self.stop = Some(at);
    }

    fn own(&self, t: &Table, row: &[u8], column: &[u8]) -> Option<&Pending> {
        self.writes
            .get(&(t.id, row.to_vec(), column.to_vec()))
            .filter(|p| **p != Pending::Lock)
    }

    /// The value of `column` in `row`: its own write, else the snapshot's.
    pub async fn get(
        &self,
        t: &Table,
        row: &[u8],
        column: &[u8],
    ) -> Result<Option<Vec<u8>>, KvError> {
        transactional(t)?;
        match self.own(t, row, column) {
            Some(Pending::Put(v)) => return Ok(Some(v.clone())),
            Some(_) => return Ok(None),
            None => {}
        }
        let cell = cell(row, column);
        let to = prefix_end(&cell).expect("a cell ends with 0x01");
        loop {
            let fold = self
                .store
                .fold_at(t, row, &slot_key(row, column, LOCK), &to, self.start, true)
                .await?;
            if !fold.locks.is_empty() {
                self.store.resolve_all(t, fold.locks).await?;
                continue;
            }
            return Ok(fold
                .rows
                .into_iter()
                .next()
                .and_then(|r| r.columns.into_iter().next())
                .map(|(_, v)| v));
        }
    }

    /// Every column of `row`, in order, with its own writes.
    pub async fn row(&self, t: &Table, row: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        transactional(t)?;
        let fold = loop {
            let fold = self
                .store
                .fold_at(t, row, &row_start(row), &row_end(row), self.start, false)
                .await?;
            if fold.locks.is_empty() {
                break fold;
            }
            self.store.resolve_all(t, fold.locks).await?;
        };
        let mut columns: BTreeMap<Vec<u8>, Vec<u8>> =
            fold.rows.into_iter().flat_map(|r| r.columns).collect();
        for (_, column, p) in self.own_writes(t, |r| r == row) {
            match p {
                Pending::Put(v) => {
                    columns.insert(column.to_vec(), v.clone());
                }
                Pending::Delete => {
                    columns.remove(column);
                }
                Pending::Lock => {}
            }
        }
        Ok(columns.into_iter().collect())
    }

    /// Its writes to rows of `t` that `within` selects: row, column and
    /// write.
    fn own_writes<'s>(
        &'s self,
        t: &Table,
        within: impl Fn(&[u8]) -> bool + 's,
    ) -> impl Iterator<Item = (&'s [u8], &'s [u8], &'s Pending)> + 's {
        let id = t.id;
        self.writes
            .iter()
            .filter(move |((i, row, _), _)| *i == id && within(row))
            .map(|((_, row, column), p)| (row.as_slice(), column.as_slice(), p))
    }

    /// The rows of `t` that `scan` selects, as of its start, with its own
    /// writes: across ranges, one snapshot (§35.4). A page may hold fewer
    /// rows than the limit where its own deletes removed some.
    pub async fn scan(&self, t: &Table, scan: &Scan<'_>) -> Result<Page, KvError> {
        transactional(t)?;
        let limit = scan.limit.max(1);
        let page = loop {
            match self.scan_at(t, scan, limit).await? {
                Ok(page) => break page,
                Err(locks) => self.store.resolve_all(t, locks).await?,
            }
        };
        let mut rows: BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, Vec<u8>>> = page
            .rows
            .into_iter()
            .map(|r| (r.row, r.columns.into_iter().collect()))
            .collect();
        let within = |row: &[u8]| {
            row >= scan.from
                && row.starts_with(scan.prefix)
                && scan.to.is_none_or(|to| row < to)
                && page.more.as_deref().is_none_or(|m| row < m)
        };
        for (row, column, p) in self.own_writes(t, within) {
            match p {
                Pending::Put(v) => {
                    rows.entry(row.to_vec())
                        .or_default()
                        .insert(column.to_vec(), v.clone());
                }
                Pending::Delete => {
                    if let Some(r) = rows.get_mut(row) {
                        r.remove(column);
                    }
                }
                Pending::Lock => {}
            }
        }
        let mut rows: Vec<Row> = rows
            .into_iter()
            .filter(|(_, c)| !c.is_empty())
            .map(|(row, c)| Row {
                row,
                columns: c.into_iter().collect(),
            })
            .collect();
        let more = match rows.len() > limit {
            true => Some(rows[limit].row.clone()),
            false => page.more,
        };
        rows.truncate(limit);
        Ok(Page { rows, more })
    }

    /// The snapshot's rows that `scan` selects, up to `limit`; else the
    /// locks met, to resolve before reading again.
    async fn scan_at(
        &self,
        t: &Table,
        scan: &Scan<'_>,
        limit: usize,
    ) -> Result<Result<Page, Vec<Met>>, KvError> {
        let first = scan.from.max(scan.prefix);
        let mut row = first.to_vec();
        let mut from = row_start(first);
        let mut to = prefix_end(&prefix_start(scan.prefix)).expect("user keys begin with r");
        if let Some(t) = scan.to {
            to = to.min(row_start(t));
        }
        let mut fold = Fold::new(self.start);
        // Until a row past the limit shows the last one is whole.
        while fold.rows.len() <= limit && from < to {
            let (r, cut, kv) = self
                .store
                .read_keys(t, &row, &from, &to, PAGE, self.start)
                .await?;
            let full = kv.len() == PAGE as usize;
            for (k, v) in kv {
                fold.feed(&k, &v)?;
                from = k;
                from.push(0);
            }
            if let Some(last) = &fold.last {
                row = last.clone();
            }
            if !full {
                // The range had nothing more before `cut`: on to the next.
                match &r.end {
                    Some(e) if cut < to => {
                        row = e.clone();
                        from = row_start(e);
                    }
                    _ => break,
                }
            }
        }
        if !fold.locks.is_empty() {
            return Ok(Err(fold.locks));
        }
        let mut rows = fold.rows;
        let more = (rows.len() > limit).then(|| rows[limit].row.clone());
        rows.truncate(limit);
        Ok(Ok(Page { rows, more }))
    }

    fn write(&mut self, t: &Table, row: &[u8], column: &[u8], p: Pending) -> Result<(), KvError> {
        transactional(t)?;
        if self.read_only {
            return Err(KvError::ReadOnly);
        }
        self.tables.entry(t.id).or_insert_with(|| t.clone());
        let k = (t.id, row.to_vec(), column.to_vec());
        if self.first.is_none() {
            self.first = Some(k.clone());
        }
        if p == Pending::Lock && self.writes.contains_key(&k) {
            // Written already, which conflicts as the lock would.
            return Ok(());
        }
        self.writes.insert(k, p);
        Ok(())
    }

    /// Puts `value` in `column` of `row` at commit.
    pub fn put(
        &mut self,
        t: &Table,
        row: &[u8],
        column: &[u8],
        value: &[u8],
    ) -> Result<(), KvError> {
        if value.len() > MAX_VALUE {
            return Err(KvError::TooLarge(value.len()));
        }
        self.write(t, row, column, Pending::Put(value.to_vec()))
    }

    /// Deletes `column` of `row` at commit.
    pub fn delete(&mut self, t: &Table, row: &[u8], column: &[u8]) -> Result<(), KvError> {
        self.write(t, row, column, Pending::Delete)
    }

    /// Locks `column` of `row`, which it may only have read: another
    /// transaction that writes it after this one started then conflicts
    /// with this one, as if this one had written it (D425).
    pub fn lock(&mut self, t: &Table, row: &[u8], column: &[u8]) -> Result<(), KvError> {
        self.write(t, row, column, Pending::Lock)
    }

    /// Adds `delta` to table `t`'s counts at commit (25-kv-ranges.md
    /// §28.9), as a batch's [`crate::Batch::count`] does: a delta under a
    /// random key, put in the operation that commits, in the range of its
    /// first write (the primary, if it commits in two phases), which must
    /// be in `t`. Which range holds a delta doesn't change the table's
    /// sum. Nothing is put if no key is written.
    pub fn count(&mut self, t: &Table, delta: &[i64]) -> Result<(), KvError> {
        transactional(t)?;
        if self.read_only {
            return Err(KvError::ReadOnly);
        }
        // Known already: its first write's table.
        if self.first.as_ref().is_some_and(|f| f.0 != t.id) {
            return Err(KvError::CountsElsewhere);
        }
        let (id, sum) = self.counts.get_or_insert_with(|| (t.id, Vec::new()));
        if *id != t.id {
            return Err(KvError::CountsElsewhere);
        }
        crate::add_counts(sum, delta, 1);
        Ok(())
    }

    /// The put of its count delta, if any: under `id`, one key for every
    /// attempt of one commit.
    fn count_put(&self, id: u128) -> Result<Option<WireOp>, KvError> {
        let Some((t, sum)) = &self.counts else {
            return Ok(None);
        };
        if self.first.as_ref().is_some_and(|f| f.0 != *t) {
            return Err(KvError::CountsElsewhere);
        }
        Ok(sum
            .iter()
            .any(|&v| v != 0)
            .then(|| WireOp::KvPut(count_key(id), crate::encode_counts(sum))))
    }

    /// Its writes' keys, grouped by the range that holds them now.
    async fn by_range(&self, keys: Vec<Key>) -> Result<BTreeMap<u128, Vec<Key>>, KvError> {
        let mut groups: BTreeMap<u128, Vec<Key>> = BTreeMap::new();
        for k in keys {
            let r = self
                .store
                .range_for(&self.tables[&k.0], &k.1, Use::Write)
                .await?;
            groups.entry(r.id).or_default().push(k);
        }
        Ok(groups)
    }

    /// Commits: its commit timestamp, or [`KvError::Conflict`] if another
    /// transaction wrote a key it writes since it started, or holds a lock
    /// on one, and nothing is changed; callers retry from the start. A
    /// transaction that wrote nothing commits at its start. Any other
    /// error leaves its outcome unknown until a reader resolves it
    /// ([`Store::outcome`] with its first key written).
    pub async fn commit(self) -> Result<u64, KvError> {
        if self.writes.is_empty() {
            return Ok(self.start);
        }
        if self.began.elapsed() > MAX_AGE {
            return Err(KvError::TooLong);
        }
        let keys: Vec<Key> = self.writes.keys().cloned().collect();
        match self.by_range(keys).await?.len() {
            1 => self.commit_one().await,
            _ => self.commit_two().await,
        }
    }

    /// Why the operation on `keys` failed (§35.4): a lock of a transaction
    /// that ended is resolved, and the write tried again.
    async fn blocked(&self, keys: &[Key]) -> Result<Blocked, KvError> {
        let (mut ours, mut retry) = (true, false);
        for (id, row, column) in keys {
            let t = &self.tables[id];
            let mut mine = false;
            for (slot, v) in self
                .store
                .cell_keys(t, row, column, LOCK, through(self.start))
                .await?
            {
                if slot != LOCK {
                    // Committed since it started, or undone by a reader.
                    return Ok(Blocked::Conflict);
                }
                let l = Lock::decode(&v)?;
                if l.start == self.start {
                    mine = true;
                } else if self.store.resolve(t, row, column, &v, &l, false).await? {
                    retry = true;
                } else {
                    return Ok(Blocked::Conflict);
                }
            }
            ours &= mine;
        }
        Ok(match (ours, retry) {
            (true, false) => Blocked::Ours,
            _ => Blocked::Retry,
        })
    }

    /// One range: one operation (D35, D446).
    async fn commit_one(self) -> Result<u64, KvError> {
        let ((id, first, _), _) = self.writes.first_key_value().expect("writes");
        let (t, first) = (self.tables[id].clone(), first.clone());
        let t = &t;
        let s = self.start;
        let store = self.store;
        let mut c = store.client.timestamp().await?;
        let mut token = 0;
        let keys: Vec<Key> = self.writes.keys().cloned().collect();
        let mut rows: Vec<&[u8]> = keys.iter().map(|(_, r, _)| r.as_slice()).collect();
        rows.dedup();
        let counted = self.count_put(crate::random_u128())?;
        for _ in 0..ATTEMPTS {
            let r = store.range_for(t, &first, Use::Write).await?;
            if !rows.iter().all(|row| r.writes(row)) {
                // Split since: two phases.
                if self.by_range(keys.clone()).await?.len() > 1 {
                    drop(rows);
                    return self.commit_two().await;
                }
                continue;
            }
            let mut ops = vec![
                r.epoch_assertion(),
                WireOp::AssertReadsBefore { ts: c, token },
                // Not below the range's safe mark (D514).
                WireOp::AssertAttrAtMost {
                    name: crate::attr::SAFE.into(),
                    max: s,
                },
            ];
            for ((_, row, column), p) in &self.writes {
                ops.push(WireOp::AssertKvEmpty {
                    from: slot_key(row, column, LOCK),
                    to: slot_key(row, column, through(s)),
                });
                let (kind, value) = match p {
                    Pending::Put(v) => (Kind::Put, v.clone()),
                    Pending::Delete => (Kind::Delete, Vec::new()),
                    Pending::Lock => (Kind::Lock, Vec::new()),
                };
                let v = Version {
                    start: s,
                    kind,
                    value,
                };
                ops.push(WireOp::KvPut(version_key(row, column, c), v.encode()));
            }
            ops.extend(counted.clone());
            match store
                .client
                .exec(t.index_pool, NS_KV, &range_name(r.id), &ops)
                .await
            {
                Ok(()) => return Ok(c),
                // A read at `c` or later was served, or the primary
                // doesn't know: a new timestamp, past them (D446).
                Err(ClientError::Server {
                    code: Code::ReadAfter,
                    detail,
                }) => {
                    token = detail.parse().unwrap_or(0);
                    c = store.client.timestamp().await?;
                }
                Err(e) if conflict(&e) => match store.read_range(t, r.id).await? {
                    Some(now) if now.safe > s => return Err(KvError::TooOld),
                    // The range is as it was: a key's assertion, unless
                    // an earlier try applied and its answer was lost.
                    Some(now) if now.epoch == r.epoch => {
                        if self.applied(t, c).await? {
                            return Ok(c);
                        }
                        match self.blocked(&keys).await? {
                            Blocked::Conflict => return Err(KvError::Conflict),
                            Blocked::Ours | Blocked::Retry => continue,
                        }
                    }
                    _ => continue,
                },
                Err(e) => return Err(e.into()),
            }
        }
        Err(KvError::Exhausted(
            ATTEMPTS,
            "the range kept changing".into(),
        ))
    }

    /// Whether the range of `t` holding `row` is marked above its start
    /// (D514).
    async fn too_old(&self, t: &Table, row: &[u8]) -> Result<bool, KvError> {
        let r = self.store.range_for(t, row, Use::Read).await?;
        Ok(match self.store.read_range(t, r.id).await? {
            Some(now) => now.safe > self.start,
            None => false,
        })
    }

    /// Whether its first write's version at `c` is there.
    async fn applied(&self, t: &Table, c: u64) -> Result<bool, KvError> {
        let Some(((_, row, column), _)) = self.writes.first_key_value() else {
            return Ok(false);
        };
        let k = version_key(row, column, c);
        let mut to = k.clone();
        to.push(0);
        let (_, _, kv) = self.store.read_keys(t, row, &k, &to, 1, 0).await?;
        Ok(match kv.first() {
            Some((_, v)) => Version::decode(v)?.start == self.start,
            None => false,
        })
    }

    /// Locks `keys`, by range, one operation each (the prewrite, §35.4).
    /// False on a conflict; `written` gets the keys locked.
    async fn prewrite(
        &self,
        keys: Vec<Key>,
        locks: &HashMap<Key, (Vec<u8>, Lock)>,
        written: &mut Vec<Key>,
    ) -> Result<bool, KvError> {
        let mut todo = keys;
        for _ in 0..ATTEMPTS {
            if todo.is_empty() {
                return Ok(true);
            }
            let groups = self.by_range(std::mem::take(&mut todo)).await?;
            for (_, g) in groups {
                let t = &self.tables[&g[0].0];
                let rows: Vec<&[u8]> = g.iter().map(|k| k.1.as_slice()).collect();
                // Not below the range's safe mark (D514).
                let mut ops = vec![WireOp::AssertAttrAtMost {
                    name: crate::attr::SAFE.into(),
                    max: self.start,
                }];
                for k in &g {
                    let (_, row, column) = k;
                    ops.push(WireOp::AssertKvEmpty {
                        from: slot_key(row, column, LOCK),
                        to: slot_key(row, column, through(self.start)),
                    });
                    ops.push(WireOp::KvPut(
                        slot_key(row, column, LOCK),
                        locks[k].0.clone(),
                    ));
                }
                match self.store.exec_on(t, &rows, &ops).await? {
                    Outcome::Applied => written.extend(g),
                    Outcome::Moved => todo.extend(g),
                    Outcome::Failed if self.too_old(t, rows[0]).await? => {
                        return Err(KvError::TooOld);
                    }
                    Outcome::Failed => match self.blocked(&g).await? {
                        Blocked::Ours => written.extend(g),
                        Blocked::Retry => todo.extend(g),
                        Blocked::Conflict => return Ok(false),
                    },
                }
            }
        }
        Err(KvError::Exhausted(
            ATTEMPTS,
            "the ranges kept changing".into(),
        ))
    }

    /// Undoes what its prewrite locked: the primary first, so no reader
    /// rolls the others forward (§35.4).
    async fn abort(
        &self,
        primary: &Key,
        held: &[u8],
        written: &[Key],
        locks: &HashMap<Key, (Vec<u8>, Lock)>,
    ) -> Result<(), KvError> {
        let (pid, prow, pcol) = primary;
        if written.contains(primary) {
            self.store
                .undo_primary(&self.tables[pid], prow, pcol, self.start, Some(held))
                .await?;
        }
        for k in written.iter().filter(|k| *k != primary) {
            let (b, l) = &locks[k];
            self.store
                .settle(&self.tables[&k.0], &k.1, &k.2, b, l, None)
                .await?;
        }
        Ok(())
    }

    /// Several ranges: two phases (D427).
    async fn commit_two(self) -> Result<u64, KvError> {
        let s = self.start;
        let primary = self.first.clone().expect("a key written");
        let ttl = us(self.began.elapsed() + TTL);
        let others: Vec<Key> = self
            .writes
            .keys()
            .filter(|k| **k != primary)
            .cloned()
            .collect();
        let mut locks: HashMap<Key, (Vec<u8>, Lock)> = HashMap::new();
        for (k, p) in &self.writes {
            let (kind, value) = match p {
                Pending::Put(v) => (Kind::Put, v.clone()),
                Pending::Delete => (Kind::Delete, Vec::new()),
                Pending::Lock => (Kind::Lock, Vec::new()),
            };
            let l = Lock {
                primary: primary.clone(),
                start: s,
                ttl,
                kind,
                value,
                secondaries: match *k == primary {
                    true => others.clone(),
                    false => Vec::new(),
                },
            };
            locks.insert(k.clone(), (l.encode(), l));
        }
        let pt = self.tables[&primary.0].clone();
        let (_, prow, pcol) = &primary;
        let held = Rc::new(RefCell::new(locks[&primary].0.clone()));
        let stop = Rc::new(Cell::new(false));
        let mut written = Vec::new();
        // The primary first, with the keys in its range then.
        let mut groups = self.by_range(self.writes.keys().cloned().collect()).await?;
        let first = groups
            .iter()
            .find(|(_, g)| g.contains(&primary))
            .map(|(id, _)| *id)
            .expect("the primary's range");
        let phase = groups.remove(&first).expect("the primary's range");
        let rest: Vec<Key> = groups.into_values().flatten().collect();
        match self.prewrite(phase, &locks, &mut written).await {
            Ok(true) => {}
            r @ (Ok(false) | Err(KvError::TooOld)) => {
                let h = held.borrow().clone();
                self.abort(&primary, &h, &written, &locks).await?;
                return Err(r.err().unwrap_or(KvError::Conflict));
            }
            Err(e) => return Err(e),
        }
        hyperstor_reactor::spawn(renew(
            Store::open(self.store.client.clone(), self.store.id),
            pt.clone(),
            locks[&primary].1.clone(),
            self.began,
            held.clone(),
            stop.clone(),
        ));
        match self.prewrite(rest, &locks, &mut written).await {
            Ok(true) => {}
            r @ (Ok(false) | Err(KvError::TooOld)) => {
                stop.set(true);
                let h = held.borrow().clone();
                self.abort(&primary, &h, &written, &locks).await?;
                return Err(r.err().unwrap_or(KvError::Conflict));
            }
            Err(e) => {
                stop.set(true);
                return Err(e);
            }
        }
        if self.stop == Some(StopAfter::Prewrite) {
            stop.set(true);
            return Err(KvError::Stopped);
        }
        let mut c = match self.store.client.timestamp().await {
            Ok(c) => c,
            Err(e) => {
                stop.set(true);
                return Err(e.into());
            }
        };
        // Commit the primary: the transaction commits with it.
        let version = locks[&primary].1.version();
        let lk = slot_key(prow, pcol, LOCK);
        // Its counts with the primary's commit, which commits it: no
        // reader commits a primary, so they are put once (§28.9).
        let counted = self.count_put(crate::random_u128())?;
        let mut done = false;
        for _ in 0..ATTEMPTS {
            let h = held.borrow().clone();
            let mut ops = vec![
                WireOp::AssertKv {
                    key: lk.clone(),
                    value: Some(h),
                },
                WireOp::KvDel(lk.clone()),
                WireOp::KvPut(version_key(prow, pcol, c), version.clone()),
            ];
            ops.extend(counted.clone());
            let outcome = self.store.exec_on(&pt, &[prow], &ops).await;
            match outcome {
                Ok(Outcome::Applied) => {}
                Ok(Outcome::Moved) => continue,
                Ok(Outcome::Failed) => match self.store.status(&pt, prow, pcol, s).await {
                    // An earlier try applied, its answer lost.
                    Ok(Status::Committed(at)) => c = at,
                    // Renewed meanwhile.
                    Ok(Status::Locked(h, _)) => {
                        *held.borrow_mut() = h;
                        continue;
                    }
                    // A reader found it dead and undid it.
                    Ok(Status::Undone | Status::Absent) => {
                        stop.set(true);
                        let h = held.borrow().clone();
                        let rest: Vec<Key> =
                            written.iter().filter(|k| **k != primary).cloned().collect();
                        self.abort(&primary, &h, &rest, &locks).await?;
                        return Err(KvError::Conflict);
                    }
                    Err(e) => {
                        stop.set(true);
                        return Err(e);
                    }
                },
                Err(e) => {
                    stop.set(true);
                    return Err(e);
                }
            }
            done = true;
            break;
        }
        stop.set(true);
        if !done {
            return Err(KvError::Exhausted(
                ATTEMPTS,
                "the primary's range kept changing".into(),
            ));
        }
        match self.stop {
            Some(StopAfter::Primary) => return Ok(c),
            Some(StopAfter::Lost) => return Err(KvError::Stopped),
            _ => {}
        }
        let rest: Vec<Locked> = others
            .into_iter()
            .map(|k| {
                let (b, l) = locks[&k].clone();
                (k, b, l)
            })
            .collect();
        hyperstor_reactor::spawn(commit_rest(
            Store::open(self.store.client.clone(), self.store.id),
            self.tables.clone(),
            rest,
            c,
        ));
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sweep_keeps_the_newest_value_at_or_before_the_point_and_whats_after() {
        use Kind::*;
        // Newest first.
        let v = [
            (90, Put),
            (60, Put),
            (50, Lock),
            (40, Delete),
            (30, Put),
            (20, Rollback),
        ];
        assert_eq!(collectable(&v, 10), Vec::<usize>::new());
        assert_eq!(collectable(&v, 35), vec![5], "older than 30's put");
        assert_eq!(
            collectable(&v, 45),
            vec![3, 4, 5],
            "40 deletes: nothing kept"
        );
        assert_eq!(collectable(&v, 55), vec![2, 3, 4, 5]);
        assert_eq!(
            collectable(&v, 70),
            vec![2, 3, 4, 5],
            "60 stays, 50's lock goes"
        );
        assert_eq!(collectable(&v, 100), vec![1, 2, 3, 4, 5]);
        // A key whose newest version deletes goes entirely.
        assert_eq!(collectable(&[(40, Delete), (30, Put)], 50), vec![0, 1]);
        // At the point exactly: the put stays; a rollback there stays too,
        // for a transaction that started there (I538).
        assert_eq!(collectable(&[(50, Put), (40, Put)], 50), vec![1]);
        assert_eq!(
            collectable(&[(50, Rollback), (40, Put)], 50),
            Vec::<usize>::new()
        );
        assert_eq!(
            collectable(&[(50, Rollback), (40, Put), (30, Put)], 50),
            vec![2]
        );
    }

    #[test]
    fn keys_sort_by_row_column_then_newest_first() {
        let lock = slot_key(b"r\0w", b"c", LOCK);
        let new = version_key(b"r\0w", b"c", 9);
        let old = version_key(b"r\0w", b"c", 3);
        assert!(lock < new && new < old);
        // Another column, even one that extends this one, sorts apart.
        let longer = slot_key(b"r\0w", b"c\0", LOCK);
        assert!(old < longer);
        assert!(old < row_end(b"r\0w") && row_start(b"r\0w") <= lock);
        assert_eq!(parse(&old), Some((b"r\0w".to_vec(), b"c".to_vec(), !3)));
        assert_eq!(parse(b"r\0\x01c"), None);
        // An empty slot span is what a prewrite or commit asserts: no
        // lock and no version after the start.
        assert!(slot_key(b"r", b"c", LOCK) < version_key(b"r", b"c", 5));
    }

    #[test]
    fn a_snapshot_reads_the_newest_version_at_or_before_it() {
        let put = |s, v: &[u8]| {
            Version {
                start: s,
                kind: Kind::Put,
                value: v.to_vec(),
            }
            .encode()
        };
        let other = |s, kind| {
            Version {
                start: s,
                kind,
                value: Vec::new(),
            }
            .encode()
        };
        let keys = [
            (version_key(b"a", b"x", 30), put(25, b"x30")),
            (version_key(b"a", b"x", 20), other(15, Kind::Lock)),
            (version_key(b"a", b"x", 10), put(5, b"x10")),
            (version_key(b"a", b"y", 12), other(11, Kind::Delete)),
            (version_key(b"a", b"y", 8), put(7, b"y8")),
            (version_key(b"b", b"z", 40), other(40, Kind::Rollback)),
        ];
        let read = |s| {
            let mut f = Fold::new(s);
            for (k, v) in &keys {
                f.feed(k, v).unwrap();
            }
            f.rows
        };
        let row = |r: &[u8], c: &[(&[u8], &[u8])]| Row {
            row: r.to_vec(),
            columns: c.iter().map(|(c, v)| (c.to_vec(), v.to_vec())).collect(),
        };
        assert_eq!(read(5), vec![]);
        assert_eq!(read(9), vec![row(b"a", &[(b"y", b"y8")])]);
        // A lock version is looked past; a delete hides what is older.
        assert_eq!(read(25), vec![row(b"a", &[(b"x", b"x10")])]);
        assert_eq!(read(99), vec![row(b"a", &[(b"x", b"x30")])]);
        // A lock of a transaction that started at or before the read is
        // met, to be resolved; a later one's is looked past.
        let lock = |start| {
            Lock {
                primary: (1, b"a".to_vec(), b"x".to_vec()),
                start,
                ttl: 3,
                kind: Kind::Put,
                value: b"l".to_vec(),
                secondaries: Vec::new(),
            }
            .encode()
        };
        let mut f = Fold::new(50);
        f.feed(&slot_key(b"a", b"x", LOCK), &lock(60)).unwrap();
        assert!(f.locks.is_empty());
        f.feed(&slot_key(b"a", b"y", LOCK), &lock(50)).unwrap();
        assert_eq!(f.locks.len(), 1);
        assert_eq!(f.locks[0].1, b"y".to_vec());
        assert!(f.feed(&slot_key(b"a", b"z", LOCK), b"").is_err());
        assert_eq!(Version::decode(&put(3, b"v")).unwrap().value, b"v".to_vec());
        assert!(Version::decode(&[9]).is_err());
    }

    #[test]
    fn a_lock_round_trips_and_dies_with_its_time_to_live() {
        let l = Lock {
            primary: (7, b"row".to_vec(), b"col".to_vec()),
            start: 1_000_000,
            ttl: us(TTL),
            kind: Kind::Delete,
            value: Vec::new(),
            secondaries: vec![
                (7, b"other".to_vec(), b"c".to_vec()),
                (8, b"r".to_vec(), b"".to_vec()),
            ],
        };
        assert_eq!(Lock::decode(&l.encode()).unwrap(), l);
        assert!(Lock::decode(&[2]).is_err());
        assert!(!l.expired(l.start + us(TTL)));
        assert!(l.expired(l.start + us(TTL) + 1));
        // Renewed past the longest a transaction runs: dead all the same.
        let long = Lock {
            ttl: u64::MAX,
            ..l.clone()
        };
        assert!(!long.expired(l.start + us(MAX_AGE)));
        assert!(long.expired(l.start + us(MAX_AGE) + 1));
        // A prewrite's span takes in the transaction's own rollback, not
        // older versions.
        let s = 500;
        let span = slot_key(b"r", b"c", LOCK)..slot_key(b"r", b"c", through(s));
        assert!(span.contains(&version_key(b"r", b"c", s)));
        assert!(span.contains(&version_key(b"r", b"c", s + 1)));
        assert!(!span.contains(&version_key(b"r", b"c", s - 1)));
    }
}
