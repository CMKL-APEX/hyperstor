//! Transactions on transactional tables (32-kv-transactions.md §35):
//! snapshot isolation (D425), each key's versions kept by commit
//! timestamp (D426, D429), timestamps from the map service's leader
//! (D428).
//!
//! A [`Txn`] reads a snapshot at its start timestamp and keeps its writes
//! until [`Txn::commit`]. This stage (K1) commits a transaction whose
//! writes are all in one range, in one operation on it (D35): the range's
//! primary checks that no read at the commit's timestamp or later was
//! served (D446) and that no key written has a version after the start or
//! a lock (D431), then puts the versions. Transactions across ranges, and
//! the locks they leave, come with K2.
//!
//! A column's keys are its row and column, both encoded as rows are
//! (§28.2), then a slot: 0 for a lock, else a version's timestamp's
//! bitwise complement, so versions sort newest first (D429).

use crate::keys::*;
use crate::{
    ATTEMPTS, KvError, PAGE, Page, Row, Scan, Store, Table, Use, conflict, range_name, shown,
};
use hyperstor_client::ClientError;
use hyperstor_codec::{Dec, Enc};
use hyperstor_proto::{Code, WireOp};
use std::collections::{BTreeMap, HashMap};

/// The largest value a transactional table keeps (D429): a lock carries
/// it, so a reader that finishes another's transaction has it.
pub const MAX_VALUE: usize = 64 << 10;

/// A lock's slot.
const LOCK: u64 = 0;

/// The format of a version's record.
const VERSION_V1: u8 = 1;

/// What a version records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Put = 1,
    Delete = 2,
    /// The key was locked, not changed: readers look past it, writers
    /// conflict with it as with a write (§35.4).
    Lock = 3,
    /// A transaction undone (K2): readers look past it.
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

/// What a snapshot at `s` reads from keys fed in order: per column, the
/// newest version at or before `s` that puts or deletes.
struct Fold {
    s: u64,
    /// The column being read, by its keys' prefix.
    cell: Vec<u8>,
    /// Its value is known: its older versions are skipped.
    settled: bool,
    rows: Vec<Row>,
    /// The row of the last key fed.
    last: Option<Vec<u8>>,
}

impl Fold {
    fn new(s: u64) -> Fold {
        Fold {
            s,
            cell: Vec::new(),
            settled: false,
            rows: Vec::new(),
            last: None,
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
            // Only transactions across ranges lock (K2).
            return Err(KvError::Locked);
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

/// A transaction (§35.4): reads at its start, writes kept until
/// [`Txn::commit`].
pub struct Txn<'a> {
    store: &'a Store,
    start: u64,
    /// By table id, row and column.
    writes: BTreeMap<(u64, Vec<u8>, Vec<u8>), Pending>,
    tables: HashMap<u64, Table>,
}

fn transactional(t: &Table) -> Result<(), KvError> {
    match t.transactional {
        true => Ok(()),
        false => Err(KvError::NotTransactional(shown(&t.name))),
    }
}

impl Store {
    /// Begins a transaction: its start timestamp from the leader (D428).
    pub async fn begin(&self) -> Result<Txn<'_>, KvError> {
        Ok(Txn {
            store: self,
            start: self.client.timestamp().await?,
            writes: BTreeMap::new(),
            tables: HashMap::new(),
        })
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
}

impl<'a> Txn<'a> {
    /// Its start timestamp: what it reads.
    pub fn start(&self) -> u64 {
        self.start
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
        let fold = self
            .store
            .fold_at(t, row, &slot_key(row, column, LOCK), &to, self.start, true)
            .await?;
        Ok(fold
            .rows
            .into_iter()
            .next()
            .and_then(|r| r.columns.into_iter().next())
            .map(|(_, v)| v))
    }

    /// Every column of `row`, in order, with its own writes.
    pub async fn row(&self, t: &Table, row: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        transactional(t)?;
        let fold = self
            .store
            .fold_at(t, row, &row_start(row), &row_end(row), self.start, false)
            .await?;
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
        let page = self.scan_at(t, scan, limit).await?;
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

    /// The snapshot's rows that `scan` selects, up to `limit`.
    async fn scan_at(&self, t: &Table, scan: &Scan<'_>, limit: usize) -> Result<Page, KvError> {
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
        let mut rows = fold.rows;
        let more = (rows.len() > limit).then(|| rows[limit].row.clone());
        rows.truncate(limit);
        Ok(Page { rows, more })
    }

    fn write(&mut self, t: &Table, row: &[u8], column: &[u8], p: Pending) -> Result<(), KvError> {
        transactional(t)?;
        self.tables.entry(t.id).or_insert_with(|| t.clone());
        let k = (t.id, row.to_vec(), column.to_vec());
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

    /// Commits: its commit timestamp, or [`KvError::Conflict`] if another
    /// transaction wrote a key it writes since it started, and nothing is
    /// changed; callers retry from the start. A transaction that wrote
    /// nothing commits at its start. Its writes must be in one range
    /// ([`KvError::SeveralRanges`] otherwise, until K2).
    pub async fn commit(self) -> Result<u64, KvError> {
        let Some(((id, first, _), _)) = self.writes.first_key_value() else {
            return Ok(self.start);
        };
        if self.tables.len() > 1 {
            return Err(KvError::SeveralRanges);
        }
        let t = &self.tables[id];
        let s = self.start;
        let store = self.store;
        let mut c = store.client.timestamp().await?;
        let mut token = 0;
        let mut rows: Vec<&[u8]> = self.writes.keys().map(|(_, r, _)| r.as_slice()).collect();
        rows.dedup();
        for _ in 0..ATTEMPTS {
            let r = store.range_for(t, first, Use::Write).await?;
            let mut moved = false;
            for row in &rows[1..] {
                let other = store.range_for(t, row, Use::Write).await?;
                if other.id != r.id {
                    return Err(KvError::SeveralRanges);
                }
                moved |= other.epoch != r.epoch;
            }
            if moved {
                continue;
            }
            let mut ops = vec![
                r.epoch_assertion(),
                WireOp::AssertReadsBefore { ts: c, token },
            ];
            for ((_, row, column), p) in &self.writes {
                ops.push(WireOp::AssertKvEmpty {
                    from: slot_key(row, column, LOCK),
                    to: slot_key(row, column, !s),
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
            match store
                .client
                .exec(t.index_pool, crate::NS_KV, &range_name(r.id), &ops)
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
                    // The range is as it was: a key's assertion, unless
                    // an earlier try applied and its answer was lost.
                    Some(now) if now.epoch == r.epoch => {
                        return match self.applied(t, c).await? {
                            true => Ok(c),
                            false => Err(KvError::Conflict),
                        };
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let mut f = Fold::new(99);
        assert_eq!(
            f.feed(&slot_key(b"a", b"x", LOCK), b""),
            Err(KvError::Locked)
        );
        assert_eq!(Version::decode(&put(3, b"v")).unwrap().value, b"v".to_vec());
        assert!(Version::decode(&[9]).is_err());
    }
}
