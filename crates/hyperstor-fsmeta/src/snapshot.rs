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
//! The head epoch is kept in [`HEAD_COPIES`] rows as well: a cut reads
//! and locks the one for its inode ([`Fs::cut_epoch`]), so it conflicts
//! with a snapshot ending (which writes them all) and not with other
//! cuts but one time in [`HEAD_COPIES`].

use hyperstor_client::Client;
use hyperstor_codec::{Dec, Enc};
use hyperstor_kv::Scan;
use hyperstor_kv::txn::Txn;

use crate::Fs;
use crate::errno::{self, Errno, Result};
use crate::session::now_ms;

/// The head row (and its column): the head epoch and a pending snapshot.
pub const HEAD: &[u8] = b"E";
/// Copies of the head epoch, one row each: `h` and a byte.
pub const HEAD_COPY: &[u8] = b"h";
/// How many copies of the head epoch there are.
pub const HEAD_COPIES: u64 = 64;
/// Snapshots' rows begin with this, then the name; their column.
pub const SNAPSHOT: &[u8] = b"S";
/// The longest snapshot name, in bytes.
pub const NAME_MAX: usize = 255;

const V1: u8 = 1;

/// A filesystem's head: the epoch its files are written under, and a
/// snapshot being taken, if one is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Head {
    pub epoch: u64,
    /// A snapshot's name and when it was asked for (Unix ms): it closes
    /// `epoch` and opens `epoch + 1`.
    pub pending: Option<(Vec<u8>, u64)>,
}

impl Head {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1).u64(self.epoch);
        match &self.pending {
            Some((name, at)) => e.bool(true).bytes(name).u64(*at),
            None => e.bool(false),
        };
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Head> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(errno::corrupt("a filesystem head of an unknown version"));
        }
        let epoch = d.u64()?;
        let pending = match d.bool()? {
            true => Some((d.bytes()?.to_vec(), d.u64()?)),
            false => None,
        };
        Ok(Head { epoch, pending })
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

/// Whether `name` may name a snapshot: 1 to [`NAME_MAX`] bytes, no `/`,
/// `@` or NUL, and not `.` or `..`.
pub fn valid_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name.len() <= NAME_MAX
        && !name.iter().any(|b| matches!(b, b'/' | b'@' | 0))
        && name != b"."
        && name != b".."
}

fn snapshot_row(name: &[u8]) -> Vec<u8> {
    let mut k = SNAPSHOT.to_vec();
    k.extend_from_slice(name);
    k
}

fn head_copy(ino: u64) -> Vec<u8> {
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
    async fn head_in(&self, x: &Txn<'_>) -> Result<Head> {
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

    /// The head epoch as a cut of `ino` commits (D508), read from its
    /// copy and locked: a snapshot that ends meanwhile conflicts with the
    /// cut, which then reads the new one.
    pub(crate) async fn cut_epoch(&self, x: &mut Txn<'_>, ino: u64) -> Result<u64> {
        let row = head_copy(ino);
        let e = epoch_of(x.get(&self.table, &row, HEAD_COPY).await?)?;
        x.lock(&self.table, &row, HEAD_COPY)?;
        Ok(e)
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
        self.run(async |x| {
            let t = &self.table;
            let mut head = self.head_in(x).await?;
            let Some((name, at)) = head.pending.take() else {
                return Ok(None);
            };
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
    /// by the floor asks for. Ends one a server left part way.
    pub async fn settle_snapshot(&self, c: &Client) -> Result<Head> {
        let head = self.head().await?;
        if head.pending.is_none() {
            return Ok(head);
        }
        self.floor(c, head.epoch + 1).await?;
        self.finish_snapshot().await?;
        self.head().await
    }

    /// Holds snapshot `s`'s timestamp at the map service (D513), named by
    /// the filesystem and the epoch. A map service from before holds
    /// collects nothing: nothing to hold.
    async fn hold(&self, s: &Snapshot) -> Result<()> {
        let name = format!("fs/{:032x}/{}", self.info.id, s.epoch);
        match self.store.client().kv_hold(&name, s.ts).await {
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

    async fn floor(&self, c: &Client, epoch: u64) -> Result<()> {
        c.fs_floor(self.info.lineage, 0, epoch).await.map_err(|e| {
            eprintln!(
                "hyperstor-fsmeta: filesystem {:032x}: write floor {epoch}: {e}",
                self.info.id
            );
            Errno::Io.into()
        })
    }

    /// Snapshot `name`, if there is one.
    pub async fn snapshot(&self, name: &[u8]) -> Result<Option<Snapshot>> {
        let x = self.begin().await?;
        match x.get(&self.table, &snapshot_row(name), SNAPSHOT).await? {
            Some(v) => Ok(Some(Snapshot::decode(&v)?)),
            None => Ok(None),
        }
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

    /// Every snapshot, oldest first.
    pub async fn snapshots(&self) -> Result<Vec<Snapshot>> {
        let x = self.begin().await?;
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
        assert!(Head::decode(&[2]).is_err());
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
