//! Long operations (19-administration.md §23.5, 04-decisions.md D120, D121):
//! drains, flattens, copies, moves, scrubs and purges, as rows of the
//! replicated store, so every member answers for them, they survive
//! restarts, and a new leader resumes those still running. Without a store
//! (a map service of one, without `--data`) they are kept in memory.
//!
//! A row is glidex-ops' record (I474; glidex's long-operations spec):
//! `meta` (id, creator, start, tenant), `spec` (the work, which is what is
//! needed to run it again, and a cancel the API asks for) and `status`
//! (state, progress, message, end), written by the runner. Each kind
//! restarts safely: a drain is followed from the map, a flatten copies
//! what is left, a copy starts over, a move starts over or finishes, a
//! purge deletes what is left. Finished operations are kept [`KEEP_SECS`].
//!
//! Rows written before I474 are flat ([`Flat`]); they are read as such
//! and written as records when they change. While a roll may still have
//! map service members from before, every row also carries the flat
//! fields, which those members read (they skip what they can't decode).

use crate::store::{Db, MapSchema, Origin, Table};
use crate::tokens::TokenError as Error;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

pub use glidex_ops::State;

/// Finished operations are kept a week.
pub const KEEP_SECS: u64 = 7 * 86400;

/// An operation: its tenant (D283), whose realm's people see it, is
/// `meta.scope`; `None` for the cluster's own (drains, scrubs, pools,
/// devices).
pub type Op = glidex_ops::Op<Work, Option<u32>>;

/// What an operation does, with what it needs to run again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Work {
    /// A node's devices out, followed until no PG lives on it.
    Drain {
        node: u32,
        devices: Vec<u32>,
        /// The PGs that move: (pool, PG).
        pgs: Vec<(u32, u32)>,
    },
    /// A device out, followed until no PG lives on it, then removed from
    /// the map (24-pools-and-devices.md §27.2.5, D186).
    RemoveDevice {
        device: u32,
        /// The PGs that move: (pool, PG).
        pgs: Vec<(u32, u32)>,
    },
    /// A clone made independent of its parents.
    Flatten {
        #[serde(with = "hex_id")]
        volume: u128,
    },
    /// A pool deleted with what it holds (D176): its volumes to the trash
    /// and purged, then the pool.
    DeletePool { pool: u32 },
    /// A volume, or its snapshot at `epoch`, copied into new volume
    /// `new_id` of `pool` (10-volumes.md §10.6, D214).
    Copy {
        #[serde(with = "hex_id")]
        volume: u128,
        epoch: Option<u64>,
        pool: u32,
        #[serde(with = "hex_id")]
        new_id: u128,
        name: String,
    },
    /// A volume moved to `pool`, keeping its id (D214).
    Move {
        #[serde(with = "hex_id")]
        volume: u128,
        pool: u32,
    },
    /// A pool's PGs scrubbed now (28-scrub.md §31.6, D229), deep or
    /// light: done once each reported a scrub started at or after `since`
    /// (Unix seconds).
    Scrub {
        pool: u32,
        pgs: Vec<u32>,
        deep: bool,
        since: u64,
    },
    /// A volume, or one of its snapshots, deleted from the trash.
    Purge {
        #[serde(with = "hex_id")]
        volume: u128,
        epoch: Option<u64>,
    },
    /// A project moved from tenant `from` to tenant `to` (20-tenants.md
    /// §24.9.1, D303): its buckets renamed, then its record. Not
    /// cancelled: it ends moved, or undone if it can't.
    MoveProject { project: u32, from: u32, to: u32 },
    /// Filesystem `clone` made from snapshot `snapshot` of `origin`, its
    /// metadata copied (29-hsfs.md §32.7, D509): its name claimed in
    /// project `named_in` (`project` resolved: 0 is the tenant's
    /// default) before it starts, freed if it fails. Restarts where the
    /// copy got to.
    CloneFilesystem {
        #[serde(with = "hex_id")]
        origin: u128,
        snapshot: String,
        #[serde(with = "hex_id")]
        clone: u128,
        name: String,
        tenant: u32,
        project: u32,
        index_pool: u32,
        created_ms: u64,
        named_in: u32,
    },
    /// Clone `fs` flattened (29-hsfs.md §32.7, D532): marked, then done
    /// by the metadata servers; followed until it ends. Not cancelled:
    /// a flatten goes on to its end once begun.
    FlattenFilesystem {
        #[serde(with = "hex_id")]
        fs: u128,
        name: String,
    },
    /// A pool's deduplicated blocks given back blocks of their own
    /// (34-dedup.md §37.10.7, D555): done once no PG's reference runs
    /// name any; stops, failed, once the pool is nearfull. `rate_mib`,
    /// the undo's own budget, MiB/s of writes in the whole pool, copies
    /// counted (D566, D567); without it, the default per device.
    DedupUndo {
        pool: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rate_mib: Option<u16>,
    },
    /// A pool's dedup sweep `sweep` (34-dedup.md §37.10.6, D586): done
    /// when it completes; cancelled, it is abandoned (D587).
    DedupSweep { pool: u32, sweep: u64 },
    /// Freeing after `pool`'s sweep `sweep` completed (D588): done once
    /// every PG freed for it or a later one; cancelled, each node stops
    /// after the PG it is on.
    DedupFree { pool: u32, sweep: u64 },
}

/// Volume ids as 32 hex digits: serde can't buffer a `u128` in a tagged
/// enum's content (and JSON numbers that large aren't portable anyway).
mod hex_id {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(id: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format!("{id:032x}"))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        let s = String::deserialize(d)?;
        u128::from_str_radix(&s, 16).map_err(serde::de::Error::custom)
    }
}

impl Work {
    /// Whether `other` asks for what this does, so that a retried request
    /// is answered with the operation already running (I472): the same
    /// node drained, the same device removed (the PGs that move are found
    /// when asked, so they differ); the same PGs scrubbed as deep, whenever
    /// asked; any other kind with the same fields.
    pub fn same(&self, other: &Work) -> bool {
        match (self, other) {
            (Work::Drain { node: a, .. }, Work::Drain { node: b, .. }) => a == b,
            (Work::RemoveDevice { device: a, .. }, Work::RemoveDevice { device: b, .. }) => a == b,
            (
                Work::Scrub {
                    pool: a,
                    pgs: p,
                    deep: x,
                    ..
                },
                Work::Scrub {
                    pool: b,
                    pgs: q,
                    deep: y,
                    ..
                },
            ) => a == b && p == q && x == y,
            // One undo a pool, whatever its rate.
            (Work::DedupUndo { pool: a, .. }, Work::DedupUndo { pool: b, .. }) => a == b,
            (a, b) => a == b,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Work::Drain { .. } => "drain",
            Work::Flatten { .. } => "flatten",
            Work::Copy { .. } => "copy",
            Work::Move { .. } => "move",
            Work::Purge { .. } => "purge",
            Work::Scrub { .. } => "scrub",
            Work::DeletePool { .. } => "delete-pool",
            Work::RemoveDevice { .. } => "remove-device",
            Work::MoveProject { .. } => "move-project",
            Work::CloneFilesystem { .. } => "clone-filesystem",
            Work::FlattenFilesystem { .. } => "flatten-filesystem",
            Work::DedupUndo { .. } => "dedup-undo",
            Work::DedupSweep { .. } => "dedup-sweep",
            Work::DedupFree { .. } => "dedup-free",
        }
    }
}

impl glidex_ops::Work for Work {
    fn kind(&self) -> &'static str {
        Work::kind(self)
    }

    fn same(&self, other: &Work) -> bool {
        Work::same(self, other)
    }
}

/// A row as written before I474, and the fields every row still carries
/// for map service members from before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Flat {
    pub id: String,
    pub work: Work,
    pub target: String,
    pub state: State,
    pub done: u32,
    pub total: u32,
    pub message: String,
    pub started_unix: u64,
    /// 0 in rows written before it was kept.
    #[serde(default)]
    pub started_ms: u64,
    pub finished_unix: u64,
    pub created_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<u32>,
}

fn clamp(n: u64) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

impl Flat {
    fn of(o: &Op) -> Flat {
        Flat {
            id: o.meta.id.clone(),
            work: o.spec.work.clone(),
            target: o.spec.target.clone(),
            state: o.status.state,
            done: clamp(o.status.done),
            total: clamp(o.status.total),
            message: o.status.message.clone(),
            started_unix: o.meta.created_ms / 1000,
            started_ms: o.meta.created_ms,
            finished_unix: o.status.finished_ms / 1000,
            created_by: o.meta.created_by.clone(),
            tenant: o.meta.scope,
        }
    }

    fn op(self) -> Op {
        let created_ms = if self.started_ms > 0 {
            self.started_ms
        } else {
            self.started_unix * 1000
        };
        let mut o = Op::new(
            self.id,
            self.work,
            self.target,
            self.created_by,
            self.tenant,
            created_ms,
        );
        o.status.state = self.state;
        o.status.done = self.done.into();
        o.status.total = self.total.into();
        o.status.message = self.message;
        o.status.finished_ms = self.finished_unix * 1000;
        o
    }
}

fn decode_flat(b: &[u8]) -> Option<Op> {
    serde_json::from_slice::<Flat>(b).ok().map(Flat::op)
}

fn flat_fields(o: &Op) -> serde_json::Map<String, serde_json::Value> {
    match serde_json::to_value(Flat::of(o)) {
        Ok(serde_json::Value::Object(m)) => m,
        _ => serde_json::Map::new(),
    }
}

/// When an operation started, in Unix seconds.
pub fn started_unix(o: &Op) -> u64 {
    o.meta.created_ms / 1000
}

/// When it finished, in Unix seconds; 0 while running.
pub fn finished_unix(o: &Op) -> u64 {
    o.status.finished_ms / 1000
}

fn error(e: glidex_ops::Error) -> Error {
    match e {
        glidex_ops::Error::Store(e) => e.into(),
        e => Error::Store(e.to_string()),
    }
}

/// The operations of the map service.
pub struct Ops(glidex_ops::Ops<MapSchema, Work, Option<u32>>);

impl Ops {
    pub fn replicated(db: Arc<Db>) -> Ops {
        Ops(
            glidex_ops::Ops::replicated(db, Table::Operations, Origin::Leader)
                .with_legacy(decode_flat)
                .also_writing(flat_fields),
        )
    }

    pub fn in_memory() -> Ops {
        Ops(glidex_ops::Ops::in_memory()
            .with_legacy(decode_flat)
            .also_writing(flat_fields))
    }

    pub fn get(&self, id: &str) -> Result<Option<Op>, Error> {
        self.0.get(id).map_err(error)
    }

    /// Every operation kept, newest first.
    pub fn list(&self) -> Result<Vec<Op>, Error> {
        self.0.list().map_err(error)
    }

    /// The running ones: what a new leader resumes.
    pub fn running(&self) -> Result<Vec<Op>, Error> {
        self.0.running().map_err(error)
    }

    /// Records `op`, unless one that does the [same](Work::same) is
    /// running: that one, and `false` (I472). Only the leader, with a store.
    pub fn begin(&self, op: &Op) -> Result<(Op, bool), Error> {
        self.0.begin(op).map_err(error)
    }

    /// Changes operation `id` with `f`, in one transaction: its new self,
    /// or `None` if there is none. Only the leader, with a store.
    pub fn update(&self, id: &str, f: impl FnOnce(&mut Op)) -> Result<Option<Op>, Error> {
        self.0.update(id, f).map_err(error)
    }

    /// Asks running operation `id` to stop (I474): its runner undoes what it
    /// can and ends it. Its new self; `None` if there is none.
    pub fn cancel(&self, id: &str, by: &str) -> Result<Option<Op>, Error> {
        self.0.cancel(id, by, glidex_ops::now_ms()).map_err(error)
    }

    /// Removes operations finished more than [`KEEP_SECS`] ago. Only the
    /// leader.
    pub fn prune(&self) -> Result<usize, Error> {
        self.0
            .prune(Duration::from_secs(KEEP_SECS), glidex_ops::now_ms())
            .map_err(error)
    }
}

#[cfg(test)]
mod tests;
