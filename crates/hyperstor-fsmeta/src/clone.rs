//! Cloning a filesystem from one of its snapshots (H3; 29-hsfs.md §32.7;
//! D509, D528, D529).
//!
//! A clone is a new filesystem on a new branch of its origin's lineage.
//! Its metadata is a copy of the origin's table as of the snapshot's
//! timestamp, made in the background; its files' data is shared: reads
//! go through its own branch, then each parent's up to the epoch it was
//! cloned at. Its own epochs begin one past its snapshot's, so a mask's
//! epoch means the same all along the chain.
//!
//! 1. [`Fs::make_clone`] numbers the branch in the lineage's first
//!    filesystem's table ([`BRANCHES`]), records the clone in its
//!    origin's table ([`CLONES`], which keeps the snapshot from being
//!    deleted), and makes the clone's table with its head past the
//!    snapshot's epoch and the copy marked ([`COPYING`]). Each step is
//!    safe to repeat.
//! 2. [`Fs::copy_clone`] copies the origin's inodes, entries, orphans,
//!    pending cuts and inode counter, a page per transaction, the cursor
//!    kept in the mark; then the mark goes, and the clone mounts.
//!
//! Sessions, open files, locks, snapshots, rollbacks and deletions are
//! not copied: the clone starts with none.

use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::{KvError, Scan, Store};

use crate::Fs;
use crate::errno::{self, Errno, FsError, Result};
use crate::info::{CHAIN_MAX, CloneOf, FsInfo, table_name};
use crate::snapshot::{HEAD, HEAD_COPIES, HEAD_COPY, Head, Snapshot, head_copy, snapshot_row};

/// The row (and column) in a lineage's first filesystem's table of the
/// next branch number to hand out.
pub const BRANCHES: &[u8] = b"B";
/// Rows of a filesystem's clones: `C` and the clone's id; the column is
/// the same byte. Each holds the clone's branch and the snapshot's name.
pub const CLONES: &[u8] = b"C";
/// The row (and column) of a clone whose copy isn't done: its cursor.
pub const COPYING: &[u8] = b"M";

/// Rows copied at a time.
const PAGE: usize = 64;

const V1: u8 = 1;

fn clone_row(id: u128) -> Vec<u8> {
    let mut k = CLONES.to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// A clone, as its origin records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Clone {
    pub id: u128,
    pub branch: u32,
    /// The origin's snapshot it was cloned from.
    pub snapshot: Vec<u8>,
}

fn encode_clone(branch: u32, snapshot: &[u8]) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(V1).u32(branch).bytes(snapshot);
    e.into_vec()
}

fn decode_clone(row: &[u8], v: &[u8]) -> Result<Clone> {
    let id = row
        .strip_prefix(CLONES)
        .and_then(|b| b.try_into().ok())
        .map(u128::from_be_bytes)
        .ok_or_else(|| errno::corrupt("a bad clone row"))?;
    let mut d = Dec::new(v);
    if d.u8()? != V1 {
        return Err(errno::corrupt("a clone record of an unknown version"));
    }
    Ok(Clone {
        id,
        branch: d.u32()?,
        snapshot: d.bytes()?.to_vec(),
    })
}

/// Whether a row of the origin's table is copied into a clone: inodes,
/// entries, orphans, pending cuts and the inode counter.
fn copied(row: &[u8]) -> bool {
    matches!(row.first(), Some(b'i' | b'd' | b'o' | b'c' | b'n'))
}

/// What a new clone is to be: its id, name and place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewClone {
    pub id: u128,
    pub name: String,
    pub tenant: u32,
    pub project: u32,
    pub created_ms: u64,
}

impl<'s> Fs<'s> {
    /// Its clones, as recorded here: those made from its snapshots.
    pub async fn clones(&self) -> Result<Vec<Clone>> {
        let x = self.begin().await?;
        self.clones_in(&x).await
    }

    pub(crate) async fn clones_in(&self, x: &hyperstor_kv::txn::Txn<'_>) -> Result<Vec<Clone>> {
        let mut out = Vec::new();
        let mut from = CLONES.to_vec();
        loop {
            let scan = Scan {
                from: &from,
                to: None,
                prefix: CLONES,
                limit: 256,
            };
            let page = x.scan(&self.table, &scan).await?;
            for r in &page.rows {
                if let Some((_, v)) = r.columns.iter().find(|(c, _)| c == CLONES) {
                    out.push(decode_clone(&r.row, v)?);
                }
            }
            match page.more {
                Some(m) => from = m,
                None => return Ok(out),
            }
        }
    }

    /// Forgets clone `id`, gone: its snapshot may be deleted again.
    pub async fn forget_clone(&self, id: u128) -> Result<()> {
        self.run(async |x| {
            x.delete(&self.table, &clone_row(id), CLONES)?;
            Ok(())
        })
        .await
    }

    /// Whether its copy, as a clone, is still being made (D509): it
    /// doesn't mount until it is done.
    pub async fn copying(&self) -> Result<bool> {
        if self.info.clone.is_none() {
            return Ok(false);
        }
        let x = self.begin().await?;
        Ok(x.get(&self.table, COPYING, COPYING).await?.is_some())
    }

    /// Makes clone `new` of this filesystem's snapshot `snapshot` (D509,
    /// D529), its table's ranges in `index_pool`, to be copied with
    /// [`Self::copy_clone`]. Asked again, the same clone. `ENOENT` for no
    /// such snapshot (or one being deleted), `EINVAL` past
    /// [`CHAIN_MAX`] clones deep.
    pub async fn make_clone(
        &self,
        snapshot: &[u8],
        new: &NewClone,
        index_pool: u32,
    ) -> Result<Fs<'s>> {
        let store = self.store;
        if let Some(fs) = Fs::open(store, new.id).await? {
            return match &fs.info.clone {
                Some(c) if c.origin == self.info.id && c.snapshot == snapshot => Ok(fs),
                _ => Err(Errno::Exist.into()),
            };
        }
        if self.info.chain().len() + 1 > CHAIN_MAX {
            return Err(Errno::Inval.into());
        }
        let Some(s) = self.snapshot(snapshot).await? else {
            return Err(Errno::NoEnt.into());
        };
        let branch = match self.clone_branch(new.id).await? {
            Some(b) => b,
            None => {
                let b = self.new_branch().await?;
                self.record_clone(new.id, b, &s).await?;
                b
            }
        };
        let mut chain = vec![(self.info.branch(), s.epoch)];
        chain.extend_from_slice(self.info.chain());
        let info = FsInfo {
            id: new.id,
            name: new.name.clone(),
            tenant: new.tenant,
            project: new.project,
            lineage: self.info.lineage,
            created_ms: new.created_ms,
            layout: self.info.layout,
            clone: Some(Box::new(CloneOf {
                origin: self.info.id,
                snapshot: snapshot.to_vec(),
                root: self.info.root(),
                branch,
                chain,
            })),
        };
        let t = match store
            .create_transactional_table(
                &table_name(info.id),
                index_pool,
                info.layout.pool,
                &info.encode(),
            )
            .await
        {
            Ok(t) => t,
            // Made by an earlier try that stopped after.
            Err(KvError::TableExists(_)) => match store.table(&table_name(info.id)).await? {
                Some(t) => t,
                None => return Err(Errno::Again.into()),
            },
            Err(e) => return Err(e.into()),
        };
        let fs = Fs::with(store, t, info);
        let head = Head {
            epoch: s.epoch + 1,
            pending: None,
            group: Vec::new(),
        };
        fs.run(async |x| {
            let t = &fs.table;
            if x.get(t, HEAD, HEAD).await?.is_some() {
                return Ok(());
            }
            x.put(t, COPYING, COPYING, &encode_cursor(s.ts, &[]))?;
            x.put(t, HEAD, HEAD, &head.encode())?;
            // Its copy counts each inode it copies (D557).
            x.put(t, crate::keys::COUNTED, crate::keys::COUNTED, &[])?;
            for k in 0..HEAD_COPIES {
                x.put(t, &head_copy(k), HEAD_COPY, &head.epoch.to_be_bytes())?;
            }
            Ok(())
        })
        .await?;
        Ok(fs)
    }

    /// The branch already recorded for clone `id`, if an earlier try got
    /// that far.
    async fn clone_branch(&self, id: u128) -> Result<Option<u32>> {
        let x = self.begin().await?;
        match x.get(&self.table, &clone_row(id), CLONES).await? {
            Some(v) => Ok(Some(decode_clone(&clone_row(id), &v)?.branch)),
            None => Ok(None),
        }
    }

    /// A branch number no other filesystem of the lineage has: counted in
    /// the lineage's first filesystem's table.
    async fn new_branch(&self) -> Result<u32> {
        let root_id = self.info.root();
        let root = if root_id == self.info.id {
            None
        } else {
            Some(
                Fs::open(self.store, root_id)
                    .await?
                    .ok_or_else(|| FsError::from(Errno::NoEnt))?,
            )
        };
        let root = root.as_ref().unwrap_or(self);
        root.run(async |x| {
            let t = &root.table;
            let next = match x.get(t, BRANCHES, BRANCHES).await? {
                Some(v) => u32::from_be_bytes(
                    v.as_slice()
                        .try_into()
                        .map_err(|_| errno::corrupt("a bad branch counter"))?,
                ),
                None => 1,
            };
            let after = next
                .checked_add(1)
                .ok_or_else(|| FsError::from(Errno::NoSpc))?;
            x.put(t, BRANCHES, BRANCHES, &after.to_be_bytes())?;
            Ok(next)
        })
        .await
    }

    /// Records clone `id` on branch `branch` of snapshot `s`, unless the
    /// snapshot is being deleted (or is gone) by now.
    async fn record_clone(&self, id: u128, branch: u32, s: &Snapshot) -> Result<()> {
        self.run(async |x| {
            let t = &self.table;
            let still = x
                .get(t, &snapshot_row(&s.name), crate::snapshot::SNAPSHOT)
                .await?;
            let deleting = self
                .deleting_in(x)
                .await?
                .is_some_and(|d| d.snapshot.epoch == s.epoch);
            if still.is_none() || deleting {
                return Err(Errno::NoEnt.into());
            }
            x.put(t, &clone_row(id), CLONES, &encode_clone(branch, &s.name))?;
            Ok(())
        })
        .await
    }

    /// Copies its origin's metadata as of its snapshot (D509), from where
    /// the copy got to, a page per transaction; then the mark goes. Does
    /// nothing once done. Rows copied so far, for progress, by `progress`.
    pub async fn copy_clone(&self, mut progress: impl FnMut(u64)) -> Result<()> {
        let Some(c) = &self.info.clone else {
            return Ok(());
        };
        let store: &Store = self.store;
        let Some(origin) = store.table(&table_name(c.origin)).await? else {
            return Err(Errno::NoEnt.into());
        };
        let mut copied_rows = 0;
        loop {
            let x = self.begin().await?;
            let Some(v) = x.get(&self.table, COPYING, COPYING).await? else {
                return Ok(());
            };
            let (ts, from) = decode_cursor(&v)?;
            let then = store.begin_at(ts);
            let scan = Scan {
                from: &from,
                to: None,
                prefix: b"",
                limit: PAGE,
            };
            let page = then.scan(&origin, &scan).await?;
            let rows: Vec<_> = page.rows.into_iter().filter(|r| copied(&r.row)).collect();
            let next = page.more;
            self.run(async |x| {
                let t = &self.table;
                // Another copier went past: nothing to do here.
                match x.get(t, COPYING, COPYING).await? {
                    Some(v) if decode_cursor(&v)? == (ts, from.clone()) => {}
                    _ => return Ok(()),
                }
                let mut files = 0;
                for r in &rows {
                    for (col, val) in &r.columns {
                        x.put(t, &r.row, col, val)?;
                        files +=
                            i64::from(r.row.first() == Some(&b'i') && col == crate::keys::ATTR);
                    }
                }
                self.count_files(x, files)?;
                match &next {
                    Some(n) => x.put(t, COPYING, COPYING, &encode_cursor(ts, n))?,
                    None => x.delete(t, COPYING, COPYING)?,
                }
                Ok(())
            })
            .await?;
            copied_rows += rows.len() as u64;
            progress(copied_rows);
            if next.is_none() {
                return Ok(());
            }
        }
    }
}

fn encode_cursor(ts: u64, from: &[u8]) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(V1).u64(ts).bytes(from);
    e.into_vec()
}

fn decode_cursor(b: &[u8]) -> Result<(u64, Vec<u8>)> {
    let mut d = Dec::new(b);
    if d.u8()? != V1 {
        return Err(errno::corrupt("a clone's copy of an unknown version"));
    }
    Ok((d.u64()?, d.bytes()?.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let r = clone_row(0xabc);
        let c = decode_clone(&r, &encode_clone(7, b"monday")).unwrap();
        assert_eq!(
            c,
            Clone {
                id: 0xabc,
                branch: 7,
                snapshot: b"monday".to_vec()
            }
        );
        assert_eq!(
            decode_cursor(&encode_cursor(9, b"d\x01")).unwrap(),
            (9, b"d\x01".to_vec())
        );
        assert!(decode_clone(b"Cxx", &encode_clone(1, b"a")).is_err());
    }

    #[test]
    fn only_the_namespace_is_copied() {
        for r in [&b"i\0\0\0\0\0\0\0\x01"[..], b"d\0", b"o\0", b"c\0", b"n"] {
            assert!(copied(r), "{r:?}");
        }
        for r in [
            &b"s\0"[..],
            b"p\0",
            b"q\0",
            b"l\0",
            b"m\0",
            b"E",
            b"h\x01",
            b"Smonday",
            b"D",
            b"K",
            b"R",
            b"J",
            b"g\0",
            b"B",
            b"C\0",
            b"M",
            b"F",
        ] {
            assert!(!copied(r), "{r:?}");
        }
    }
}
