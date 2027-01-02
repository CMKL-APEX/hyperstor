//! The map service (spec/06-metadata.md §4.1), and the cluster map, which
//! lives in `hyperstor-map` and is re-exported here.
//!
//! [`serve`] answers the map service's requests. A map service is one
//! member, or a group of 3 or 5 that replicate the published map with Raft
//! ([`replica`], [`store`]; 04-decisions.md D2, D20, D71–D74): one leader
//! keeps liveness, leases and fencing and publishes; every member serves
//! the map. Each device records the address its reactor listens on.

pub mod api;
pub mod audit_log;
pub mod backup;
pub mod certs;
pub mod datasets;
pub mod fabric;
pub mod fullness;
pub mod health;
pub mod idowners;
pub mod member_maps;
pub mod mgmt_store;
pub mod operations;
pub mod oracle;
pub mod perf;
pub mod quotas;
pub mod raft_log;
pub mod realms;
pub mod replica;
pub mod s3keys;
pub mod safe_point;
pub mod scrubs;
pub mod sealkeys;
pub mod settings;
pub mod slow;
pub mod space;
pub mod store;
pub mod sweeps;
pub mod tenancy;
pub mod tokens;
pub mod transfer;
pub mod trust;

use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

pub use hyperstor_map::*;

/// A request from the cluster API's thread to the map service's reactor
/// (`Meta::admin`). Replies go back on one-shot channels that work across
/// threads and runtimes.
/// A pool to make (`CreatePool`, 24-pools-and-devices.md §27.3.1).
#[derive(Debug, Clone)]
pub struct NewPool {
    pub name: String,
    pub kind: PoolKind,
    pub size: u8,
    pub min_size: u8,
    /// None: [`default_pg_count`].
    pub pg_count: Option<u32>,
    pub chunk_size: u32,
    pub domain: hyperstor_placement::Domain,
    pub classes: Vec<String>,
    /// Allow classes of hard disks and flash both (D172).
    pub force: bool,
    /// Whether the map service grows its PG count (D174, D184).
    pub autoscale: bool,
    /// Cache pools: seconds a PG waits for a down member (D189); None:
    /// [`CACHE_GRACE_SECS`].
    pub cache_grace: Option<u32>,
}

/// What `SetPool` changes (24-pools-and-devices.md §27.3.2); `None`
/// leaves a field as it is.
#[derive(Debug, Clone, Default)]
pub struct PoolChange {
    /// The class set; empty: every device (D164).
    pub classes: Option<Vec<String>>,
    pub name: Option<String>,
    /// PGs move, as for the classes.
    pub domain: Option<hyperstor_placement::Domain>,
    /// Twice the PG count: the pool splits (24-pools-and-devices.md
    /// §27.5, D187).
    pub pg_count: Option<u32>,
    /// Whether the map service grows its PG count (D174, D184).
    pub autoscale: Option<bool>,
    /// Cache pools: seconds a PG waits for a down member (D189).
    pub cache_grace: Option<u32>,
    /// Whether clients need a sealed capability for what they ask of the
    /// pool (D371).
    pub capabilities: Option<bool>,
    /// Dedup on or off (34-dedup.md §37.10.7, D503, D546).
    pub dedup: Option<DedupChange>,
}

/// How `SetPool` changes a pool's dedup (34-dedup.md §37.10.7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupChange {
    /// Off; with `rate_mib`, the rate its sweeps write at while content
    /// objects are left (D570), else the pool's own rate kept.
    Off { rate_mib: Option<u16> },
    /// On, with the settings given; those not given keep the pool's own
    /// if dedup is on already, else the defaults (D503, D546), the rate
    /// kept while it was off (D570) first.
    On {
        cold_after: Option<u32>,
        every_hours: Option<u16>,
        rate_mib: Option<u16>,
    },
}

impl DedupChange {
    /// The settings, and the rate kept with dedup off, this makes of a
    /// pool's `now` and `off_rate` (D570): turned off, the pool keeps the
    /// rate it had, or the one given; a rate that is the default isn't
    /// kept, so the map needn't carry it.
    pub fn apply(
        self,
        now: Option<hyperstor_map::DedupSettings>,
        off_rate: Option<u16>,
    ) -> Result<(Option<hyperstor_map::DedupSettings>, Option<u16>), String> {
        use hyperstor_map::DedupSettings;
        match self {
            DedupChange::Off { rate_mib } => {
                let rate = rate_mib.or(now.map(|d| d.rate_mib)).or(off_rate);
                if let Some(r) = rate_mib {
                    DedupSettings {
                        rate_mib: r,
                        ..DedupSettings::new(DedupSettings::COLD_AFTER)
                    }
                    .check()?;
                }
                Ok((None, rate.filter(|r| *r != DedupSettings::RATE_MIB)))
            }
            DedupChange::On {
                cold_after,
                every_hours,
                rate_mib,
            } => {
                let base = now.unwrap_or(DedupSettings {
                    rate_mib: off_rate.unwrap_or(DedupSettings::RATE_MIB),
                    ..DedupSettings::new(DedupSettings::COLD_AFTER)
                });
                let s = DedupSettings {
                    cold_after: cold_after.unwrap_or(base.cold_after),
                    every_hours: every_hours.unwrap_or(base.every_hours),
                    rate_mib: rate_mib.unwrap_or(base.rate_mib),
                };
                s.check()?;
                Ok((Some(s), None))
            }
        }
    }
}

/// What `SetScrubSettings` changes (28-scrub.md §31.2, D224); `None`
/// leaves a setting as it is.
#[derive(Debug, Clone, Copy, Default)]
pub struct ScrubChange {
    pub hours: Option<u16>,
    pub deep_every: Option<u8>,
    pub hole_repair: Option<bool>,
    pub deep_rate_mib: Option<u16>,
}

/// Why a scrub change was refused.
#[derive(Debug, Clone, PartialEq)]
pub enum ScrubRefused {
    /// Not the leader, no such pool, out of range: the message says.
    Invalid(String),
    /// It weakens scrub (D226), and the caller didn't ask to: what it
    /// weakens.
    Weakens(Vec<String>),
}

/// The longest a cache pool's PGs may wait for a down member (D189).
/// Why: past an hour, the node is better taken out, and its PGs' reads
/// keep missing meanwhile.
/// The on-device index's final layout (D449, D451, D452): devices asked
/// with `--index tree` convert until they report it.
const INDEX_FORMAT: u8 = 6;

pub const CACHE_GRACE_MAX: u32 = 3600;

/// Checks a cache grace (D189) for a pool of `kind`.
fn check_cache_grace(kind: PoolKind, grace: Option<u32>) -> Result<(), String> {
    match grace {
        Some(_) if kind != PoolKind::Cache => Err(
            "a grace is for cache pools: other pools keep their data while a node is down".into(),
        ),
        Some(g) if g > CACHE_GRACE_MAX => Err(format!(
            "a cache grace is at most {CACHE_GRACE_MAX} s, not {g}"
        )),
        _ => Ok(()),
    }
}

/// One PG of a promotion (D359): what each live member of its `up` holds
/// (objects, `None` if it didn't answer), how many objects the members
/// that hold some disagree on, and the member promoted (or, dry, to be),
/// or why none is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Promotion {
    pub pg: u32,
    pub candidates: Vec<(u32, Option<usize>)>,
    pub differ: usize,
    pub device: Result<u32, String>,
}

/// What each acting member of a PG answered for [`Admin::PgObjects`]: the
/// map epoch asked at, and per member, in acting order, its digests of
/// the PG's objects and the blocks it holds of each (`None` from a node
/// that doesn't answer the map service's `Holds`), or why it didn't
/// answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgCopies {
    pub epoch: u64,
    pub members: Vec<(u32, Result<MemberHolds, String>)>,
}

/// One member's answer in [`PgCopies`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberHolds {
    pub digests: Vec<(hyperstor_proto::WireKey, u64)>,
    pub blocks: Option<Vec<(hyperstor_proto::WireKey, u64)>>,
}

/// One member's copy of an object, as [`compare_copies`] finds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyState {
    /// The member didn't answer.
    Unknown,
    Missing,
    Damaged,
    Present(u64),
}

/// One object of a PG and each member's copy of it ([`compare_copies`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComparedObject {
    pub key: hyperstor_proto::WireKey,
    /// Per member, in acting order: its copy and the blocks it holds.
    pub copies: Vec<(CopyState, Option<u64>)>,
    pub differ: bool,
}

/// Every object any member holds, in key order, with each member's copy
/// (#535). Copies differ when a member that answered is missing it, holds
/// it damaged, or holds another digest; a member that didn't answer
/// doesn't count either way.
pub fn compare_copies(members: &[(u32, Result<MemberHolds, String>)]) -> Vec<ComparedObject> {
    use hyperstor_proto::WireKey;
    use std::collections::{BTreeMap, HashMap};
    type Key = (u8, Vec<u8>, u64);
    /// A member's digests and blocks by key.
    type ByKey = (HashMap<Key, u64>, Option<HashMap<Key, u64>>);
    let key = |k: &WireKey| -> Key { (k.ns, k.name.clone(), k.version) };
    let mut all: BTreeMap<Key, WireKey> = BTreeMap::new();
    let maps: Vec<Option<ByKey>> = members
        .iter()
        .map(|(_, m)| {
            m.as_ref().ok().map(|m| {
                for (k, _) in &m.digests {
                    all.entry(key(k)).or_insert_with(|| k.clone());
                }
                (
                    m.digests.iter().map(|(k, d)| (key(k), *d)).collect(),
                    m.blocks
                        .as_ref()
                        .map(|b| b.iter().map(|(k, n)| (key(k), *n)).collect()),
                )
            })
        })
        .collect();
    all.into_iter()
        .map(|(k, wire)| {
            let copies: Vec<(CopyState, Option<u64>)> = maps
                .iter()
                .map(|m| match m {
                    None => (CopyState::Unknown, None),
                    Some((d, b)) => {
                        let state = match d.get(&k) {
                            None => CopyState::Missing,
                            Some(&hyperstor_proto::DAMAGED) => CopyState::Damaged,
                            Some(&v) => CopyState::Present(v),
                        };
                        (state, b.as_ref().and_then(|b| b.get(&k).copied()))
                    }
                })
                .collect();
            let known: Vec<CopyState> = copies
                .iter()
                .map(|c| c.0)
                .filter(|c| *c != CopyState::Unknown)
                .collect();
            let differ = known
                .iter()
                .any(|c| !matches!(c, CopyState::Present(_)) || *c != known[0]);
            ComparedObject {
                key: wire,
                copies,
                differ,
            }
        })
        .collect()
}

/// A candidate for promotion and what it holds of the PG, `(key, digest)`
/// as it answered `Digests`; `None` if it didn't answer.
pub type Held = (u32, Option<Vec<(hyperstor_proto::WireKey, u64)>>);

/// Chooses the member to promote from what each candidate holds of the PG
/// (D359): the one named, if it answered and holds something; else the
/// only one holding anything, or the first of those holding the same.
/// Refused when none holds anything (it would serve zeros), when one
/// didn't answer, and when they hold different copies: with no PG log
/// (09-replication.md §8.3), nothing says which is newer. Also returns
/// how many objects differ among those holding some.
pub fn choose_promoted(held: &[Held], named: Option<u32>) -> (usize, Result<u32, String>) {
    // Each member holding some, with its objects' digests by key.
    type Digested<'a> = (u32, BTreeMap<(u8, &'a [u8], u64), u64>);
    let some: Vec<Digested> = held
        .iter()
        .filter_map(|(d, h)| {
            let h = h.as_ref()?;
            (!h.is_empty()).then(|| {
                (
                    *d,
                    h.iter()
                        .map(|(k, dg)| ((k.ns, k.name.as_slice(), k.version), *dg))
                        .collect(),
                )
            })
        })
        .collect();
    let mut keys: BTreeSet<(u8, &[u8], u64)> = BTreeSet::new();
    for (_, m) in &some {
        keys.extend(m.keys().copied());
    }
    let differ = keys
        .iter()
        .filter(|k| some.iter().any(|(_, m)| m.get(*k) != some[0].1.get(*k)))
        .count();
    let silent: Vec<u32> = held
        .iter()
        .filter(|(_, h)| h.is_none())
        .map(|(d, _)| *d)
        .collect();
    let r = if let Some(d) = named {
        match held.iter().find(|(x, _)| *x == d) {
            None => Err(format!("device {d} isn't a live member of its up set")),
            Some((_, None)) => Err(format!("device {d} didn't say what it holds")),
            Some((_, Some(h))) if h.is_empty() => {
                Err(format!("device {d} holds none of its objects"))
            }
            Some(_) => Ok(d),
        }
    } else if some.is_empty() && silent.is_empty() {
        Err("no live member holds any of its objects".into())
    } else if !silent.is_empty() {
        Err(format!(
            "device {} didn't say what it holds; name one with --device",
            silent[0]
        ))
    } else if differ > 0 {
        Err(format!(
            "its members hold different copies ({differ} objects differ); name one with --device"
        ))
    } else {
        Ok(some[0].0)
    };
    (differ, r)
}

/// What `UpgradeDevices` did (D274): the working map's epoch, the devices
/// now asked to convert, and those already converted.
pub type Upgraded = (u64, Vec<u32>, Vec<u32>);

/// How [`Meta::change_network`]'s refusal begins while a storage node is
/// too old for the transport asked (D582).
pub(crate) const NOT_CARRIED: &str = "not every node is ready: network ";

/// How a network's sessions go, as `SetNetwork` names it (13-protocol.md
/// §13.2, D31): what isn't named stays as the network has it, so a change
/// of its kind, trust or match leaves its transports alone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Carriage {
    /// `tcp`, `tcp,roce` or `tcp,ib`; None: as it is, `tcp` for a new
    /// network.
    pub transports: Option<String>,
    /// The InfiniBand service level; None: as it is, 0 for a new network
    /// or one whose transports become `tcp`.
    pub service_level: Option<u32>,
    /// The DSCP value on RoCE; None: as it is, 0 for a new network or
    /// one whose transports stop listing `roce`.
    pub dscp: Option<u32>,
    /// The PFC priority on RoCE; None: as the DSCP value.
    pub priority: Option<u32>,
}

impl Carriage {
    /// `def` with its transports and traffic class: those named, else
    /// `was`'s (the network as the map has it, if it does).
    pub fn onto(
        &self,
        def: hyperstor_map::NetworkDef,
        was: Option<&hyperstor_map::NetworkDef>,
    ) -> Result<hyperstor_map::NetworkDef, String> {
        let transports = match &self.transports {
            Some(t) => hyperstor_map::Transports::parse(t)?,
            None => was.map_or(hyperstor_map::Transports::TCP, |w| w.transports),
        };
        let level = match self.service_level {
            Some(l) => l,
            // A level is only for a network that lists ib.
            None if transports.ib() => was.map_or(0, |w| u32::from(w.service_level)),
            None => 0,
        };
        // A DSCP value and a priority are only for one that lists roce.
        let kept = |named: Option<u32>, had: fn(&hyperstor_map::NetworkDef) -> u8| match named {
            Some(v) => v,
            None if transports.roce() => was.map_or(0, |w| u32::from(had(w))),
            None => 0,
        };
        let (dscp, priority) = (
            kept(self.dscp, |w| w.dscp),
            kept(self.priority, |w| w.priority),
        );
        def.carried_by(transports.names(), level)?
            .in_class(dscp, priority)
    }
}

pub enum Admin {
    /// The published map, what clients and storage nodes see, how long
    /// ago each node was last heard from (absent: not since start), the
    /// PGs scrub couldn't repair, and the nodes flapping (D149).
    Published(
        hyperstor_reactor::chan::OneSender<(
            ClusterMap,
            BTreeMap<u32, Duration>,
            Inconsistent,
            Flapping,
        )>,
    ),
    /// What only the leader knows (I197): this member's own if it leads,
    /// else the leader's, asked over the map protocol and kept a second;
    /// `None` when there is no leader or it doesn't answer.
    LeaderView(hyperstor_reactor::chan::OneSender<Option<LeaderView>>),
    /// Each PG's last scrubs (D227): the leader's, else this member's copy.
    ScrubRecords(hyperstor_reactor::chan::OneSender<scrubs::Records>),
    /// Each pool's dedup sweeps, with what the last measured (D555), as
    /// this member's copy of the store has them.
    DedupSweeps(hyperstor_reactor::chan::OneSender<BTreeMap<u32, sweeps::Sweep>>),
    /// One round of `UndoDedup` (D555, 34-dedup.md §37.10.7): the
    /// primaries of `pool`'s PGs with references left each rewrite a
    /// batch, unless the pool is nearfull. Only the leader.
    DedupUndo {
        pool: u32,
        /// The undo's own budget, MiB/s of writes in the whole pool,
        /// copies counted (D567).
        rate_mib: Option<u16>,
        reply: hyperstor_reactor::chan::OneSender<Result<UndoRound, String>>,
    },
    /// `StartDedupSweep` (D571): starts `pool`'s next dedup sweep now;
    /// answers the sweep running and whether it was started (false: it
    /// already ran). Only the leader.
    DedupSweepNow {
        pool: u32,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, bool), String>>,
    },
    /// A `dedup-sweep` operation's progress (D586): `pool`'s sweeps and
    /// the PGs that reported `sweep`; abandons it first if `abandon` and
    /// it runs (D587). Only the leader.
    DedupSweepProgress {
        pool: u32,
        sweep: u64,
        abandon: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<SweepProgress, String>>,
    },
    /// The pools whose last complete sweep is due a `dedup-free` operation
    /// (D588), with that sweep: none unless this member leads.
    DedupFreesDue(hyperstor_reactor::chan::OneSender<Vec<(u32, u64)>>),
    /// A `dedup-free` operation's progress (D588): the PGs of `pool` that
    /// freed for `sweep`; cancels it first if `cancel`. Only the leader.
    DedupFreeProgress {
        pool: u32,
        sweep: u64,
        cancel: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<FreeProgress, String>>,
    },
    /// `StartScrub`'s progress (D229): asks the primaries of `pool`'s
    /// `pgs` (every PG if empty) not yet scrubbed since `since` (Unix
    /// seconds; deep if `deep`) to scrub them now, and answers how many
    /// are done of how many; with `cancel`, asks them to drop them.
    ScrubNow {
        pool: u32,
        pgs: Vec<u32>,
        deep: bool,
        since: u64,
        cancel: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<(u32, u32), String>>,
    },
    SetDeviceIn {
        device: u32,
        up_in: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Sets a device's weight, or (`None`) lets it follow the device's
    /// capacity again (D158). Replies with the working map's epoch and the
    /// weight now.
    SetDeviceWeight {
        device: u32,
        weight: Option<f64>,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, f64), String>>,
    },
    /// Sets the fullness ratios (D27, D182), in thousandths; one not given
    /// stays as it is. Replies with the working map's epoch and the ratios
    /// now.
    /// Changes a pool's scrub settings (D224); weakening them only with
    /// `weaken` (D226). Replies with the working map's epoch and the
    /// settings before and after.
    SetScrub {
        pool: u32,
        change: ScrubChange,
        weaken: bool,
        reply: hyperstor_reactor::chan::OneSender<
            Result<(u64, ScrubSettings, ScrubSettings), ScrubRefused>,
        >,
    },
    /// The safe point and the holds (D513).
    ListKvHolds {
        reply: hyperstor_reactor::chan::OneSender<Result<safe_point::Kept, String>>,
    },
    SetKvHold {
        name: String,
        ts: u64,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, safe_point::Refused>>,
    },
    ReleaseKvHold {
        name: String,
        reply: hyperstor_reactor::chan::OneSender<Result<bool, String>>,
    },
    SetFullRatios {
        nearfull: Option<u16>,
        backfillfull: Option<u16>,
        full: Option<u16>,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, FullRatios), String>>,
    },
    /// Volume operations (04-decisions.md D77), run on this reactor as a
    /// client of `.meta` (06-metadata.md §4.2).
    /// A pool's volumes; with `trash`, those in the trash too (D54).
    ListVolumes {
        pool: u32,
        trash: bool,
        reply: VolumeReply<Vec<Volume>>,
    },
    CreateVolume {
        pool: u32,
        size: u64,
        name: String,
        id: Option<u128>,
        /// D258; 0: none.
        tenant: u32,
        /// D300; 0: the tenant's default project.
        project: u32,
        reply: VolumeReply<Volume>,
    },
    ExpandVolume {
        id: u128,
        size: u64,
        reply: VolumeReply<Volume>,
    },
    /// Moves a volume to the trash (D54): replies with it as trashed.
    DeleteVolume {
        id: u128,
        /// Even if attached: preempts the holder (D80).
        force: bool,
        reply: VolumeReply<Volume>,
    },
    /// Reads the audit log in `.meta` (D112): the lines, and where to go on.
    AuditRead {
        query: audit_log::Query,
        reply: VolumeReply<(Vec<String>, Option<String>)>,
    },
    /// Buckets, read from the key-value store as a client (D254).
    Buckets {
        op: BucketOp,
        reply: VolumeReply<BucketDone>,
    },
    /// Datasets' names in their projects, read and claimed as a client
    /// of the key-value store (D424).
    Names {
        op: NameOp,
        reply: VolumeReply<NameDone>,
    },
    /// Filesystems, made, read and deleted as a client of the key-value
    /// store (D472, D474).
    Filesystems {
        op: FsOp,
        reply: VolumeReply<FsDone>,
    },
    /// The trash: what's in it, restore, purge (19-administration.md §23.9.3).
    Trash {
        op: TrashOp,
        reply: VolumeReply<TrashDone>,
    },
    /// Snapshots, clones, rollback, flatten and groups (10-volumes.md §10.3,
    /// §10.4), as a client of `.meta`.
    Snapshots {
        op: SnapOp,
        reply: VolumeReply<SnapDone>,
    },
    /// Adds a device to a pool, or removes it (D180). Replies with the
    /// working map's epoch and whether the pool's devices mix kinds.
    SetPoolDevice {
        pool: u32,
        device: u32,
        member: bool,
        force: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, bool), String>>,
    },
    /// Promotes a live member of each of `pool`'s `pgs` (every PG whose
    /// copies are lost if empty) to hold the PG alone (D359), choosing it
    /// by what each holds unless `device` is named; with `dry_run` only
    /// says what it would do. Replies once the map that has them is
    /// published, with its epoch.
    PromotePgs {
        pool: u32,
        pgs: Vec<u32>,
        device: Option<u32>,
        dry_run: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, Vec<Promotion>), String>>,
    },
    /// Asks each acting member of `pool`.`pg` for its digests of the PG's
    /// objects, and the blocks it holds of each (#535); changes nothing.
    PgObjects {
        pool: u32,
        pg: u32,
        deep: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<PgCopies, String>>,
    },
    /// Takes a device out to remove it (24-pools-and-devices.md §27.2.5,
    /// D175), or with `dry_run` only works out what that would do.
    RemoveDevice {
        device: u32,
        force: bool,
        dry_run: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<Removal, String>>,
    },
    /// Takes a device being removed out of the acting set of each PG that
    /// has nothing left to backfill but still lists it
    /// ([`ClusterMap::release`]); nothing for a device that is in. Replies
    /// with how many PGs changed.
    Release {
        device: u32,
        reply: hyperstor_reactor::chan::OneSender<usize>,
    },
    /// Removes a device that no PG lists from the map, its node with it if
    /// it was the last (D186). Replies with whether the node went, and the
    /// working map's epoch; `None` if the map hasn't the device.
    FinishRemoval {
        device: u32,
        reply: hyperstor_reactor::chan::OneSender<Result<Option<(bool, u64)>, String>>,
    },
    /// Deletes a pool from the map (D176, D181), once the caller has seen
    /// it hold nothing. Replies with the working map's epoch.
    DeletePool {
        pool: u32,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Makes a pool (D163, D171). Replies with its id, PG count, the
    /// working map's epoch and whether its classes mix kinds (forced).
    CreatePool {
        new: NewPool,
        reply: hyperstor_reactor::chan::OneSender<Result<(u32, u32, u64, bool), String>>,
    },
    /// Changes a pool: its class set (D164), name or failure domain.
    /// Replies with the working map's epoch and whether its devices mix
    /// hard disks and flash (forced).
    SetPool {
        pool: u32,
        change: PoolChange,
        force: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, bool), String>>,
    },
    /// Sets a replicated pool's copies and `min` (D287), or with
    /// `dry_run` says what that would do.
    SetPoolCopies {
        pool: u32,
        size: u8,
        min: u8,
        dry_run: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<Copies, String>>,
    },
    /// Asks for devices (`all`, or those listed) to be converted to v0.0.8's
    /// shard format (D274). Replies with the working map's epoch, the
    /// devices now asked and those already converted.
    UpgradeDevices {
        devices: Vec<u32>,
        all: bool,
        /// To the on-device index (HS22 X4c) rather than v0.0.8's format.
        tree: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<Upgraded, String>>,
    },
    /// Sets a device's class, or lets it follow its kind (D178). Replies
    /// with the working map's epoch and the class now.
    SetDeviceClass {
        device: u32,
        class: Option<String>,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, String), String>>,
    },
    /// Replaces a device's endpoints (D215). Replies with the working
    /// map's epoch.
    SetEndpoints {
        device: u32,
        endpoints: Vec<(String, SocketAddr)>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Adds or changes a network, or (`None`) removes it (D284). Replies
    /// with the working map's epoch.
    SetNetwork {
        name: String,
        def: Option<hyperstor_map::NetworkDef>,
        carriage: Carriage,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Sets a port's role, or returns it to the default (D237). Replies
    /// with the working map's epoch.
    SetPortRole {
        port: String,
        role: Option<hyperstor_map::PortRole>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Sets the data path's TLS mode (D373). Replies with the working
    /// map's epoch and the mode before.
    SetDataTls {
        mode: DataTls,
        /// Whether sessions stay encrypted off trusted networks (D405);
        /// None leaves it.
        encrypt: Option<bool>,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, DataTls, bool), String>>,
    },
    /// Sets the lending of a port, or with `port` `None` of the cluster
    /// (D209). Replies with the working map's epoch.
    SetLending {
        port: Option<String>,
        lending: Option<hyperstor_map::Lending>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Mirrors the revoked certificates into the map (D384), answered
    /// once storage nodes hold them. `revoked` is the cluster API's list
    /// where this member keeps no replicated store. Replies with where
    /// the list is now.
    SyncRevoked {
        revoked: Vec<certs::Revoked>,
        reply: hyperstor_reactor::chan::OneSender<Result<RevokedOn, String>>,
    },
    /// Sets the read-only volumes (D420), by lineage and branch, and
    /// buckets, by tenant and name, answered once published. Replies with
    /// the working map's epoch.
    SyncReadonly {
        readonly: std::collections::BTreeSet<(u128, u32)>,
        buckets: std::collections::BTreeSet<(u32, String)>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Sets the filesystems over a quota (D558), by dataset id, and what
    /// `df` shows in each filesystem's mounts (D561), for metadata
    /// servers' heartbeats: the leader's, every 30 s. The set waits for
    /// every storage node that is up to read the map's format 33. Replies
    /// with the working map's epoch.
    SyncQuotas {
        over: std::collections::BTreeSet<u128>,
        rooms: Vec<hyperstor_proto::space::FsRoom>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Mirrors the realm rows' host bindings and tenants' realms into the
    /// map (D259), answered once published. Replies with the working
    /// map's epoch.
    SyncRealms {
        realms: realms::Realms,
        /// Moved projects' tenants now (D303).
        projects: std::collections::BTreeMap<u32, u32>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Claims or renews a port for `holder` (D205); `renew` only an
    /// existing claim of its holder's. Replies with the claim's expiry
    /// (Unix ms) and the working map's epoch.
    ClaimPort {
        port: String,
        holder: String,
        exclusive: Option<bool>,
        ttl: Duration,
        reply: hyperstor_reactor::chan::OneSender<Result<(u64, bool, u64), String>>,
    },
    /// Ends a claim: `holder`'s, or with `any` whoever's.
    ReleaseClaim {
        port: String,
        holder: String,
        any: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// The addresses storage nodes serve without a certificate (§33.4),
    /// as the leader holds their reports; only the leader has them.
    Unauthenticated(hyperstor_reactor::chan::OneSender<Result<Vec<UnauthenticatedPeer>, String>>),
    /// The ports nodes reported, as the leader holds them, with the
    /// published map; only the leader has them.
    Ports(hyperstor_reactor::chan::OneSender<Result<PortsView, String>>),
    /// Appends a device to a node (D167). Replies with the device's id
    /// and the working map's epoch.
    AddDevice {
        node: u32,
        addr: SocketAddr,
        class: Option<String>,
        reply: hyperstor_reactor::chan::OneSender<Result<(u32, u64), String>>,
    },
    /// Adds a storage host that joined with a token (19-administration.md
    /// §23.4.2): one device per address. Replies with its node number.
    AddNode {
        rack: u32,
        addrs: Vec<SocketAddr>,
        reply: hyperstor_reactor::chan::OneSender<Result<u32, String>>,
    },
    /// Whether this member leads: `Ok`, or why not (with the leader's
    /// map service address when known).
    Leads(hyperstor_reactor::chan::OneSender<Result<(), String>>),
    /// The bytes on each of the pool's PGs' primaries (D155), unless the
    /// reports are still at version `since` (`None`); only the leader has
    /// them.
    PgUsage {
        pool: u32,
        since: u64,
        reply: hyperstor_reactor::chan::OneSender<Result<PoolUsage, String>>,
    },
    /// The space volumes use (20-tenants.md §24.4, D335): only the leader
    /// has it.
    Space(hyperstor_reactor::chan::OneSender<Result<space::SpaceView, String>>),
    /// The devices' load and drives as the leader holds them (D218), with
    /// the published map; only the leader has them.
    Perf(hyperstor_reactor::chan::OneSender<Result<(perf::Perf, ClusterMap), String>>),
    /// The volumes whose chunks are under these (lineage, branch) pairs,
    /// as (id, name, pool), for naming the load's top volumes.
    VolumesOf {
        keys: Vec<(u128, u32)>,
        reply: hyperstor_reactor::chan::OneSender<Vec<(perf::VolumeKey, perf::VolumeName)>>,
    },
    /// How long the leader has failed to commit map changes, if it has.
    Uncommitted(hyperstor_reactor::chan::OneSender<Option<Duration>>),
    /// This member's role, and the client instance its volume work uses
    /// now (D125).
    Lead(hyperstor_reactor::chan::OneSender<Lead>),
    /// Blocklists client instances or lease identities (D150): the map
    /// epoch that has them, once every storage node holds it or its lease
    /// has run out ([`Meta::blocklist`]).
    Blocklist {
        ids: Vec<u64>,
        reply: hyperstor_reactor::chan::OneSender<Result<u64, String>>,
    },
    /// Takes every device of `node` out (or, with `dry_run`, only works
    /// out what that would do). Replies with each PG that moves: pool, PG,
    /// acting before, up after.
    Drain {
        node: u32,
        dry_run: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<Vec<PgMove>, String>>,
    },
}

/// What removing a device does, or would (24-pools-and-devices.md
/// §27.2.5): the PGs that move, the pools left with fewer failure domains
/// than copies (pool, domains, copies), and the devices that take data,
/// with their bytes used after and their size.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Removal {
    pub moves: Vec<PgMove>,
    pub short: Vec<(u32, u32, u8)>,
    pub space: Vec<(u32, u64, u64)>,
}

/// What setting a pool's copies does, or would (24-pools-and-devices.md
/// §27.3.5, D287): the PGs whose members change, the devices that take
/// copies with their bytes used after and their size, and the working
/// map's epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Copies {
    pub moves: Vec<PgMove>,
    pub space: Vec<(u32, u64, u64)>,
    pub epoch: u64,
}

/// Each marked PG's split reports: the PG epoch they name, and who sent
/// them (D187).
type SplitReports = HashMap<(u32, u32), (u64, BTreeSet<u32>)>;

/// PGs of one pool split at a time (D187): each pauses its I/O briefly.
pub const SPLITS_AT_ONCE: usize = 4;

/// A PG a drain moves: its acting set before, where it goes after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgMove {
    pub pool: u32,
    pub pg: u32,
    pub before: Vec<u32>,
    pub after: Vec<u32>,
}

pub use hyperstor_client::volume::{Snapshot, Volume, VolumeState};

/// A snapshot operation of the cluster API ([`Admin::Snapshots`]).
#[derive(Debug, Clone)]
pub enum SnapOp {
    List {
        id: u128,
    },
    /// The volume's header, whatever its state (a long operation's check).
    Get {
        id: u128,
    },
    Create {
        id: u128,
        name: String,
        /// Return the one of this name if there is one (D398).
        once: bool,
    },
    Delete {
        id: u128,
        epoch: u64,
    },
    Clone {
        id: u128,
        epoch: u64,
        name: String,
        new_id: Option<u128>,
        /// The clone's (tenant, project) when not its parent's (D300).
        owner: Option<(u32, u32)>,
    },
    Rollback {
        id: u128,
        epoch: u64,
    },
    Flatten {
        id: u128,
    },
    /// Its snapshot at `epoch`, or its head, into new volume `new_id` of
    /// `pool` (D214).
    Copy {
        id: u128,
        epoch: Option<u64>,
        pool: u32,
        new_id: u128,
        name: String,
        progress: std::sync::Arc<hyperstor_client::copy::Progress>,
    },
    /// To `pool`, keeping its id (D214).
    Move {
        id: u128,
        pool: u32,
        progress: std::sync::Arc<hyperstor_client::copy::Progress>,
    },
    Group {
        ids: Vec<u128>,
        name: String,
    },
    DeleteGroup {
        group: u128,
    },
}

/// What administrators do with buckets (D246, D255).
#[derive(Debug)]
pub enum BucketOp {
    /// Every tenant's, or one tenant's.
    List {
        tenant: Option<u32>,
    },
    Get {
        tenant: u32,
        name: String,
    },
    /// Only one with no object and no upload under way.
    Delete {
        tenant: u32,
        name: String,
    },
    /// Moves bucket `name`, table `table`, from tenant `from` to `to`
    /// (D303).
    Move {
        from: u32,
        to: u32,
        name: String,
        table: u64,
    },
}

/// A bucket as the store has it: its tenant and name, when it was made
/// (Unix ms), its pools' ids (index, data), and its objects and their
/// bytes (none if not known: made before buckets were counted, or the
/// count failed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketRow {
    /// Its table's id: the bucket itself, whatever its name (D303).
    pub table: u64,
    pub tenant: u32,
    /// Its project as its record names it (D300); 0: none.
    pub project: u32,
    pub name: String,
    pub created_ms: u64,
    pub index_pool: u32,
    pub data_pool: u32,
    pub counts: Option<(u64, u64)>,
}

#[derive(Debug)]
pub enum BucketDone {
    List(Vec<BucketRow>),
    Deleted,
    Moved(hyperstor_s3::Moved),
}

/// Runs a bucket operation as a client of the cluster (D254).
async fn run_bucket_op(
    c: std::rc::Rc<hyperstor_client::Client>,
    op: BucketOp,
) -> Result<BucketDone, (VolumeFault, String)> {
    use hyperstor_s3::{S3, S3Error};
    let s3 = S3::open(c, hyperstor_s3::Config::default());
    let fault = |e: S3Error| {
        let kind = match &e {
            S3Error::NoSuchBucket(_) => VolumeFault::NotFound,
            S3Error::BucketNotEmpty(_) => VolumeFault::InUse,
            S3Error::InvalidBucketName(_) => VolumeFault::Invalid,
            S3Error::BucketExists(_) => VolumeFault::Exists,
            _ => VolumeFault::Unavailable,
        };
        (kind, e.to_string())
    };
    let row = async |b: hyperstor_s3::Bucket| BucketRow {
        counts: s3.counts(&b).await.ok().flatten(),
        table: b.table.id,
        tenant: b.info.tenant,
        project: b.info.project,
        name: b.name,
        created_ms: b.info.created,
        index_pool: b.table.index_pool,
        data_pool: b.table.data_pool,
    };
    Ok(match op {
        BucketOp::List { tenant } => {
            let all = match tenant {
                Some(t) => s3.buckets(t).await,
                None => s3.all_buckets().await,
            }
            .map_err(fault)?;
            let mut rows = Vec::with_capacity(all.len());
            for b in all {
                rows.push(row(b).await);
            }
            BucketDone::List(rows)
        }
        BucketOp::Get { tenant, name } => {
            let b = s3.bucket(tenant, &name).await.map_err(fault)?;
            BucketDone::List(vec![row(b).await])
        }
        BucketOp::Delete { tenant, name } => {
            s3.delete_bucket(tenant, &name).await.map_err(fault)?;
            BucketDone::Deleted
        }
        BucketOp::Move {
            from,
            to,
            name,
            table,
        } => BucketDone::Moved(
            s3.move_bucket(from, to, &name, table)
                .await
                .map_err(fault)?,
        ),
    })
}

/// What the API does with datasets' names ([`Admin::Names`], D424).
#[derive(Debug)]
pub enum NameOp {
    Holder {
        project: u32,
        name: String,
    },
    /// Claims the name if no one holds it, or `replace` still does.
    Claim {
        project: u32,
        name: String,
        new: hyperstor_s3::names::Holder,
        replace: Option<hyperstor_s3::names::Holder>,
    },
    Release {
        project: u32,
        name: String,
        owner: hyperstor_s3::names::Owner,
    },
    /// Whether every dataset made before the index has its row.
    Complete,
    MarkComplete,
    /// Filesystem `id`, named `name`, being destroyed (D540): marked,
    /// unmarked, or asked.
    MarkDestroying {
        project: u32,
        name: String,
        id: u128,
    },
    Unmark {
        project: u32,
        name: String,
        id: u128,
    },
    Destroying {
        project: u32,
        name: String,
        id: u128,
    },
    /// Names claimed below `name/` lately: children that may be being made.
    ClaimedBelow {
        project: u32,
        name: String,
    },
}

#[derive(Debug)]
pub enum NameDone {
    Holder(Option<hyperstor_s3::names::Holder>),
    Claim(hyperstor_s3::names::Claim),
    /// The row changed between the claim and its reading: ask again.
    Raced,
    Released(bool),
    Complete(bool),
    Marked(bool),
    Below(Vec<String>),
}

/// Runs a name operation as a client of the cluster (D424).
async fn run_name_op(
    c: std::rc::Rc<hyperstor_client::Client>,
    op: NameOp,
) -> Result<NameDone, (VolumeFault, String)> {
    use hyperstor_kv::KvError;
    let names = hyperstor_s3::names::Names::open(c);
    let fault = |e: KvError| (VolumeFault::Unavailable, format!("the name index: {e}"));
    Ok(match op {
        NameOp::Holder { project, name } => {
            NameDone::Holder(names.holder(project, &name).await.map_err(fault)?)
        }
        NameOp::Claim {
            project,
            name,
            new,
            replace,
        } => match names.claim(project, &name, new, replace).await {
            Ok(c) => NameDone::Claim(c),
            Err(KvError::Conflict) => NameDone::Raced,
            Err(e) => return Err(fault(e)),
        },
        NameOp::Release {
            project,
            name,
            owner,
        } => NameDone::Released(names.release(project, &name, owner).await.map_err(fault)?),
        NameOp::Complete => NameDone::Complete(names.complete().await.map_err(fault)?),
        NameOp::MarkComplete => {
            names.mark_complete().await.map_err(fault)?;
            NameDone::Complete(true)
        }
        NameOp::MarkDestroying { project, name, id } => NameDone::Marked(
            names
                .mark_destroying(project, &name, id, hyperstor_s3::now_ms())
                .await
                .map_err(fault)?,
        ),
        NameOp::Unmark { project, name, id } => {
            NameDone::Released(names.unmark(project, &name, id).await.map_err(fault)?)
        }
        NameOp::Destroying { project, name, id } => NameDone::Marked(
            names
                .destroying(project, &name, id, hyperstor_s3::now_ms())
                .await
                .map_err(fault)?,
        ),
        NameOp::ClaimedBelow { project, name } => NameDone::Below(
            names
                .claimed_below(project, &name, hyperstor_s3::now_ms())
                .await
                .map_err(fault)?,
        ),
    })
}

/// How [`FsOp::Delete`]'s refusal starts while a deleted snapshot's data
/// is still being freed.
pub const FS_FREEING: &str = "a deleted snapshot is still being freed";

/// What the API does with filesystems ([`Admin::Filesystems`], D474).
#[derive(Debug)]
pub enum FsOp {
    /// Makes it, its table's ranges in `index_pool`, its root directory
    /// owned by `uid` and `gid` with permissions `mode`.
    Create {
        info: hyperstor_fsmeta::FsInfo,
        index_pool: u32,
        uid: u32,
        gid: u32,
        mode: u16,
    },
    List,
    Get(u128),
    /// Deletes it if it holds nothing but its root.
    Delete(u128),
    /// Takes snapshot `name` of it (D508).
    Snapshot {
        id: u128,
        name: Vec<u8>,
    },
    /// Takes snapshot `name` of each of them together (D539): a
    /// filesystem and its children, parents first.
    SnapshotAll {
        ids: Vec<u128>,
        name: Vec<u8>,
    },
    /// Its snapshots, oldest first.
    Snapshots(u128),
    /// Deletes its snapshot `name` (D519): marked, its data freed by the
    /// metadata servers after.
    DeleteSnapshot {
        id: u128,
        name: Vec<u8>,
    },
    /// Rolls it back to its snapshot `name` (D511): marked, done by the
    /// metadata servers.
    Rollback {
        id: u128,
        name: Vec<u8>,
    },
    /// Its rollback running, if one is.
    Rolling(u128),
    /// Makes clone `new` of its snapshot `snapshot` and copies its
    /// metadata (D509, D529): an operation's work, safe to repeat.
    Clone {
        origin: u128,
        snapshot: Vec<u8>,
        new: hyperstor_fsmeta::clone::NewClone,
        index_pool: u32,
    },
    /// The clones made from its snapshots.
    Clones(u128),
    /// Flattens clone `id` (D532): marked, done by the metadata servers.
    Flatten(u128),
    /// Its flatten under way, if one is, and whether it is flattened.
    Flattening(u128),
}

#[derive(Debug)]
pub enum FsDone {
    Made(hyperstor_fsmeta::FsInfo),
    List(Vec<hyperstor_fsmeta::FsInfo>),
    Got(Option<hyperstor_fsmeta::FsInfo>),
    Deleted,
    Snapshot(hyperstor_fsmeta::snapshot::Snapshot),
    Snapshots(Vec<hyperstor_fsmeta::snapshot::Snapshot>),
    SnapshotDeleted(hyperstor_fsmeta::snapshot::Snapshot),
    Rollback(hyperstor_fsmeta::rollback::Begun),
    Rolling(Option<hyperstor_fsmeta::rollback::Rolling>),
    Cloned(hyperstor_fsmeta::FsInfo),
    Clones(Vec<hyperstor_fsmeta::clone::Clone>),
    Flatten(hyperstor_fsmeta::flatten::Begun),
    Flattening {
        now: Option<hyperstor_fsmeta::flatten::Flattening>,
        flattened: bool,
    },
}

/// Runs a filesystem operation as a client of the cluster (D474).
async fn run_fs_op(
    c: std::rc::Rc<hyperstor_client::Client>,
    op: FsOp,
) -> Result<FsDone, (VolumeFault, String)> {
    use hyperstor_fsmeta::{Creds, Errno, Fs, FsError};
    use hyperstor_kv::KvError;
    let store = hyperstor_kv::Store::open(c.clone(), hyperstor_kv::FS_STORE);
    let fault = |e: FsError| {
        let kind = match &e {
            FsError::Errno(Errno::NotEmpty) => VolumeFault::InUse,
            FsError::Errno(Errno::Exist) => VolumeFault::Exists,
            FsError::Errno(Errno::Inval) => VolumeFault::Invalid,
            FsError::Errno(Errno::Again) => VolumeFault::InUse,
            FsError::Errno(Errno::Busy) => VolumeFault::InUse,
            FsError::Errno(Errno::NoEnt) => VolumeFault::NotFound,
            FsError::Kv(KvError::TableExists(_)) => VolumeFault::Exists,
            FsError::Kv(KvError::NoTable(_)) => VolumeFault::NotFound,
            _ => VolumeFault::Unavailable,
        };
        (kind, format!("filesystems: {e}"))
    };
    Ok(match op {
        FsOp::Create {
            info,
            index_pool,
            uid,
            gid,
            mode,
        } => {
            let owner = Creds {
                uid,
                gid,
                groups: Vec::new(),
                checked: false,
                map: None,
            };
            let fs = Fs::make(&store, &info, index_pool, &owner, mode)
                .await
                .map_err(fault)?;
            FsDone::Made(fs.info().clone())
        }
        FsOp::List => FsDone::List(Fs::list(&store).await.map_err(fault)?),
        FsOp::Get(id) => FsDone::Got(
            Fs::open(&store, id)
                .await
                .map_err(fault)?
                .map(|f| f.info().clone()),
        ),
        FsOp::Delete(id) => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => {
                let clone_of = fs.info().clone.clone();
                // A deleted snapshot's data is freed by a metadata server
                // first, else it would be left on the storage nodes.
                if let Some(d) = fs.deleting().await.map_err(fault)? {
                    return Err((
                        VolumeFault::InUse,
                        format!(
                            "{FS_FREEING}: {} (a metadata server frees it)",
                            String::from_utf8_lossy(&d.snapshot.name)
                        ),
                    ));
                }
                fs.destroy().await.map_err(fault)?;
                // Gone, a clone no longer keeps its snapshot (D528).
                if let Some(c) = &clone_of
                    && let Some(origin) = Fs::open(&store, c.origin).await.map_err(fault)?
                {
                    origin.forget_clone(id).await.map_err(fault)?;
                }
                FsDone::Deleted
            }
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::Snapshot { id, name } => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Snapshot(fs.take_snapshot(&c, &name).await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::SnapshotAll { ids, name } => {
            let mut all = Vec::new();
            for id in ids {
                match Fs::open(&store, id).await.map_err(fault)? {
                    Some(fs) => all.push(fs),
                    None => {
                        return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
                    }
                }
            }
            FsDone::Snapshots(Fs::take_snapshots(&c, &all, &name).await.map_err(fault)?)
        }
        FsOp::Snapshots(id) => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Snapshots(fs.snapshots().await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::DeleteSnapshot { id, name } => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::SnapshotDeleted(fs.delete_snapshot(&name).await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::Rollback { id, name } => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Rollback(fs.begin_rollback(&name).await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::Rolling(id) => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Rolling(fs.rolling().await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::Clone {
            origin,
            snapshot,
            new,
            index_pool,
        } => match Fs::open(&store, origin).await.map_err(fault)? {
            Some(fs) => {
                let clone = fs
                    .make_clone(&snapshot, &new, index_pool)
                    .await
                    .map_err(fault)?;
                clone.copy_clone(|_| {}).await.map_err(fault)?;
                FsDone::Cloned(clone.info().clone())
            }
            None => {
                return Err((
                    VolumeFault::NotFound,
                    format!("no filesystem {origin:032x}"),
                ));
            }
        },
        FsOp::Clones(id) => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Clones(fs.clones().await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::Flatten(id) => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Flatten(fs.begin_flatten().await.map_err(fault)?),
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
        FsOp::Flattening(id) => match Fs::open(&store, id).await.map_err(fault)? {
            Some(fs) => FsDone::Flattening {
                now: fs.flattening().await.map_err(fault)?,
                flattened: fs.info().flattened(),
            },
            None => {
                return Err((VolumeFault::NotFound, format!("no filesystem {id:032x}")));
            }
        },
    })
}

/// A trash operation of the cluster API ([`Admin::Trash`]); `epoch`
/// names a snapshot, none the volume itself.
#[derive(Debug, Clone)]
pub enum TrashOp {
    /// What's in the trash, in `pool` or every data pool.
    List {
        pool: Option<u32>,
    },
    Restore {
        id: u128,
        epoch: Option<u64>,
        name: Option<String>,
    },
    Purge {
        id: u128,
        epoch: Option<u64>,
    },
}

/// What a [`TrashOp`] gives back.
#[derive(Debug, Clone)]
pub enum TrashDone {
    Items(Vec<hyperstor_client::trash::Trashed>),
    Volume(Volume),
    Snapshot(Snapshot),
    Done,
}

async fn run_trash_op(
    c: std::rc::Rc<hyperstor_client::Client>,
    op: TrashOp,
) -> Result<TrashDone, hyperstor_client::ClientError> {
    Ok(match op {
        TrashOp::List { pool } => {
            let pools: Vec<u32> = match pool {
                Some(p) => vec![p],
                None => c
                    .map()
                    .pools
                    .keys()
                    .copied()
                    .filter(|p| *p != META_POOL)
                    .collect(),
            };
            let mut items = Vec::new();
            for p in pools {
                items.extend(hyperstor_client::trash::trash_of(&c.list_volumes(p).await?));
            }
            TrashDone::Items(items)
        }
        TrashOp::Restore {
            id,
            epoch: None,
            name,
        } => TrashDone::Volume(c.restore_volume(id, name.as_deref()).await?),
        TrashOp::Restore {
            id, epoch: Some(e), ..
        } => TrashDone::Snapshot(c.restore_snapshot(id, e).await?),
        TrashOp::Purge { id, epoch: None } => {
            c.purge_volume(id).await?;
            TrashDone::Done
        }
        TrashOp::Purge { id, epoch: Some(e) } => {
            c.purge_snapshot(id, e).await?;
            TrashDone::Done
        }
    })
}

/// What a [`SnapOp`] gives back.
#[derive(Debug, Clone)]
pub enum SnapDone {
    Snapshots(Vec<Snapshot>),
    /// Moved to the trash: each (pool, volume, snapshot).
    Trashed(Vec<(u32, u128, Snapshot)>),
    Snapshot(Snapshot),
    Volume(Volume),
    Group(u128, Vec<(u128, Snapshot)>),
    Done,
}

async fn run_snap_op(
    c: std::rc::Rc<hyperstor_client::Client>,
    op: SnapOp,
) -> Result<SnapDone, hyperstor_client::ClientError> {
    use hyperstor_client::ClientError;
    Ok(match op {
        // What's in the trash isn't listed (D54).
        SnapOp::List { id } => SnapDone::Snapshots(
            c.volume(id)
                .await?
                .filter(|v| v.state != VolumeState::Trashed)
                .ok_or(ClientError::NoVolume(id))?
                .snapshots
                .into_iter()
                .filter(|s| s.trashed_unix == 0)
                .collect(),
        ),
        SnapOp::Create {
            id,
            name,
            once: false,
        } => SnapDone::Snapshot(c.snapshot(id, &name).await?),
        SnapOp::Create { id, name, .. } => SnapDone::Snapshot(c.snapshot_once(id, &name).await?),
        // To the trash (D54); purged later.
        SnapOp::Delete { id, epoch } => {
            let s = c.trash_snapshot(id, epoch).await?;
            let pool = c.volume(id).await?.map_or(0, |v| v.pool);
            SnapDone::Trashed(vec![(pool, id, s)])
        }
        SnapOp::Clone {
            id,
            epoch,
            name,
            new_id,
            owner,
        } => SnapDone::Volume(
            c.clone_snapshot_for(id, epoch, &name, new_id, owner)
                .await?,
        ),
        SnapOp::Rollback { id, epoch } => SnapDone::Volume(c.rollback(id, epoch).await?),
        SnapOp::Get { id } => {
            SnapDone::Volume(c.volume(id).await?.ok_or(ClientError::NoVolume(id))?)
        }
        SnapOp::Flatten { id } => SnapDone::Volume(c.flatten(id).await?),
        SnapOp::Copy {
            id,
            epoch,
            pool,
            new_id,
            name,
            progress,
        } => SnapDone::Volume(
            c.copy_volume(id, epoch, pool, new_id, &name, &progress)
                .await?,
        ),
        SnapOp::Move { id, pool, progress } => {
            SnapDone::Volume(c.move_volume(id, pool, &progress).await?)
        }
        SnapOp::Group { ids, name } => {
            let (g, s) = c.snapshot_group(&ids, &name).await?;
            SnapDone::Group(g, s)
        }
        SnapOp::DeleteGroup { group } => {
            let mut out = Vec::new();
            for (id, s) in c.trash_group(group).await? {
                let pool = c.volume(id).await?.map_or(0, |v| v.pool);
                out.push((pool, id, s));
            }
            SnapDone::Trashed(out)
        }
    })
}

/// The volume whose chunks are under `lineage`'s `branch`: the lineage's
/// own volume for branch 0 (if it still is on it), else the branch's
/// recorded owner.
async fn volume_of(
    c: &std::rc::Rc<hyperstor_client::Client>,
    lineage: u128,
    branch: u32,
) -> Option<Volume> {
    let id = if branch == 0 {
        lineage
    } else {
        c.branches(lineage)
            .await
            .ok()?
            .into_iter()
            .find(|b| b.branch == branch)?
            .volume
    };
    c.volume(id).await.ok().flatten()
}

/// Why a volume operation failed, for the API's error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VolumeFault {
    NotFound,
    Exists,
    Invalid,
    /// Attached by a client: detach it first.
    Attached,
    /// A clone or rollback depends on the snapshot; or the operation is
    /// refused as things stand.
    InUse,
    Unavailable,
    /// The pool is past `full` (04-decisions.md D27): nothing new in it.
    Full,
}

pub type VolumeReply<T> = hyperstor_reactor::chan::OneSender<Result<T, (VolumeFault, String)>>;

fn volume_fault(e: hyperstor_client::ClientError) -> (VolumeFault, String) {
    use hyperstor_client::ClientError as E;
    let kind = match &e {
        E::NoVolume(_) | E::NoPool(_) => VolumeFault::NotFound,
        E::VolumeExists(_) => VolumeFault::Exists,
        E::VolumeAttached(_) => VolumeFault::Attached,
        E::NoSnapshot(_) => VolumeFault::NotFound,
        E::SnapshotInUse(_) | E::Refused(_) => VolumeFault::InUse,
        E::Shrink { .. } | E::BadVolume(_) | E::Unaligned => VolumeFault::Invalid,
        _ => VolumeFault::Unavailable,
    };
    (kind, e.to_string())
}

/// The map service's state (06-metadata.md §4.1, 04-decisions.md D42).
///
/// - `map` is the working map: liveness and backfill change it.
/// - `published` is what nodes and clients see. A change is published only
///   after every device that loses a role in it has been fenced: it has
///   acknowledged a `Fence` (and answered every write it had accepted for
///   those PGs), or its last granted lease has run out. Then the map is
///   pushed to every live device.
/// - Heartbeats renew a node's map lease; a node may serve PG I/O only
///   while its lease is valid. A node that doesn't answer a fence gets no
///   new lease until the fence resolves.
pub struct Meta {
    pub map: RefCell<ClusterMap>,
    pub published: RefCell<ClusterMap>,
    role: Cell<Role>,
    /// Bumped each time this member gains or loses the lead: its volume
    /// work (operations among it) then gets a new client, with a new
    /// instance, so the next leader can blocklist what a former leader
    /// still runs (D125).
    lead_gen: Cell<u64>,
    /// Since when the leader's commits have failed or timed out, until one
    /// succeeds: with no majority of members answering, nothing changes.
    uncommitted: Cell<Option<Instant>>,
    /// Where the leader commits what it publishes (none: a map service
    /// of one, without a store).
    commits: Option<tokio::sync::mpsc::UnboundedSender<replica::Commit>>,
    /// The cluster file's map: merged into the stored map when leading.
    seed: Option<ClusterMap>,
    /// Whether the store holds a map yet.
    persisted: Cell<bool>,
    beats: RefCell<HashMap<u32, Instant>>,
    /// hsfs metadata servers' last heartbeats (D475), by id: the leader's,
    /// in memory, as `beats`.
    fs_beats: RefCell<HashMap<String, Instant>>,
    /// What `df` shows in each filesystem's mounts (D561), as the API last
    /// worked it out, and its version (0: none yet): sent to metadata
    /// servers with their heartbeats' answers when theirs is older.
    fs_rooms: RefCell<(u64, Vec<hyperstor_proto::space::FsRoom>)>,
    /// How long a metadata server may be silent before the map drops it.
    fsmeta_silent: Cell<Duration>,
    /// Devices' protocol versions, as a `Hello` of its own found them when
    /// their push connection said none (mode `off`), and when.
    probed: Rc<RefCell<HashMap<SocketAddr, (u16, Instant)>>>,
    space: RefCell<DeviceSpace>,
    /// Each device's fullness as last reported (D27, D182): a change is
    /// audited.
    fullness: RefCell<BTreeMap<u32, fullness::Level>>,
    /// Kinds devices reported (D178), kept here until every device of a
    /// node that is up has reported one: a map with kinds is format 5,
    /// which nodes from before can't read.
    kind_reports: RefCell<BTreeMap<u32, hyperstor_map::DeviceKind>>,
    /// The shard format each device reported (D274), kept out of the map:
    /// a device that reports one has a node of v0.0.8 or later, and a map
    /// that carried them would be a format older nodes can't read.
    formats: RefCell<BTreeMap<u32, u8>>,
    /// This member's identity on the data path (D25, D373): what it
    /// answers `StartTls` with and calls storage nodes with. None: it
    /// refuses `StartTls` and never asks.
    tls: RefCell<Option<hyperstor_rpc::TlsIdentity>>,
    /// The revoked certificates the cluster API last gave (D384), for a
    /// member without a replicated store to read them from.
    revoked_given: RefCell<Vec<certs::Revoked>>,
    /// Each device's last report of the addresses it serves without a
    /// certificate (§33.4), and when it came: the leader's, in memory.
    unauthenticated: RefCell<BTreeMap<u32, UnauthenticatedReport>>,
    /// Members' reports of marked PGs split (D187): the PG epoch they name
    /// and who reported.
    split_reports: RefCell<SplitReports>,
    /// A follower's last [`LeaderView`] from the leader, and when.
    leader_view: RefCell<Option<(Instant, LeaderView)>>,
    /// When each node was last granted a non-zero lease.
    granted: RefCell<HashMap<u32, Instant>>,
    /// Nodes that didn't answer a fence: no leases until it resolves.
    fencing: RefCell<std::collections::HashSet<u32>>,
    conns: RefCell<HashMap<SocketAddr, hyperstor_rpc::Conn>>,
    /// Connections that said `Hello`, kept for [`Meta::versioned_conn`]
    /// while the cluster's data TLS mode is `off` (the shared ones don't).
    vconns: RefCell<HashMap<SocketAddr, hyperstor_rpc::Conn>>,
    /// Peer reports (D40): peer -> reporter -> when last reported.
    reports: RefCell<HashMap<u32, HashMap<u32, Instant>>>,
    /// Nodes marked down on peer reports: no leases while reported.
    suspect: RefCell<std::collections::HashSet<u32>>,
    /// Peer reports about endpoints (D210): endpoint -> reporter -> when.
    endpoint_reports: RefCell<HashMap<SocketAddr, HashMap<u32, Instant>>>,
    /// Flap damping for endpoints, as for nodes (D149, D210).
    endpoint_damping: RefCell<HashMap<SocketAddr, Damping>>,
    lease: Duration,
    /// When this member started serving, or became the leader: nodes not
    /// heard from since get this much grace.
    started: Cell<Instant>,
    /// The newest map epoch each device acknowledged a push of.
    acked: RefCell<HashMap<u32, u64>>,
    /// How long a node stays down before its devices are marked out
    /// (07-placement.md §5.3), and since when each down node has been.
    down_out: Cell<Duration>,
    down_since: RefCell<HashMap<u32, Instant>>,
    /// Flap damping (D149): each node's recent downs and hold.
    damping: RefCell<HashMap<u32, Damping>>,
    /// PGs whose last scrub left objects it couldn't repair, with how many
    /// (their primaries' `ScrubReport`s, kept by the leader).
    pub inconsistent: RefCell<Inconsistent>,
    /// Each device's last stuck report (I276), with when it came.
    stuck: RefCell<BTreeMap<u32, (Instant, StuckPgs)>>,
    /// Devices reporting slow reads (D543): the leader fails one slow
    /// alone, and none while most are slow.
    slow: RefCell<slow::SlowDevices>,
    /// Each device's last [`hyperstor_proto::Msg::DedupBacklog`] and when
    /// (D589): memory for one lead, as nodes send them again.
    backlogs: RefCell<BTreeMap<u32, (Instant, Vec<hyperstor_proto::PoolBacklog>)>>,
    /// The bytes on each PG's primary, with the device that reported
    /// them (D155): the leader's, in memory only.
    usage: RefCell<BTreeMap<(u32, u32), (u32, u64)>>,
    /// Bumped with every change to `usage`, from the wall clock's
    /// nanoseconds, so a new leader's versions don't repeat an old one's.
    usage_version: Cell<u64>,
    /// What each branch holds in each PG, as its primary reported it, and
    /// the volumes' catalog (D335): the leader's, in memory only.
    volume_space: RefCell<space::Space>,
    /// The devices' load and drives (D218): the leader's, in memory only.
    perf: RefCell<perf::Perf>,
    /// Nodes' port reports and the fabric reconciler's idle times
    /// (26-networks.md §29.8): the leader's, in memory only.
    fabric: RefCell<fabric::Fabric>,
    /// Each PG's last light and deep scrub (D227): the leader's, loaded
    /// from the store when it takes over, with the PGs changed since its
    /// last write.
    scrubs: RefCell<scrubs::Records>,
    scrubs_changed: RefCell<BTreeSet<(u32, u32)>>,
    /// The replicated store, where the records are kept, and the thread
    /// that writes them: a write waits for the group, so not on the
    /// reactor. `None` without Raft: the records stay in memory.
    scrub_store: RefCell<Option<ScrubStore>>,
    /// Transaction timestamps (D428), and the thread that writes their
    /// reservations; `None` without Raft: reserved in memory only.
    oracle: oracle::Oracle,
    oracle_store: RefCell<Option<std::sync::mpsc::Sender<oracle::Job>>>,
    /// The safe point and holds (D512, D513): the thread that keeps them in
    /// the store, else (without Raft) in memory; and the last answer, in a
    /// lead term, with when.
    safe_store: RefCell<Option<std::sync::mpsc::Sender<safe_point::Job>>>,
    safe_mem: RefCell<safe_point::Kept>,
    safe_last: Cell<Option<(u64, u64, Instant)>>,
    /// How far the safe point trails the clock: [`safe_point::BEHIND`] but
    /// in tests.
    safe_behind: Cell<Duration>,
    /// Sweeps' reports (D516), in a lead term: per PG, the pool's PG count
    /// when swept and the lowest mark of its ranges. Memory only: a new
    /// leader pauses removal until every PG is reported again.
    safe_reports: RefCell<(u64, safe_point::Reports)>,
    /// Dedup's sweeps (34-dedup.md §37.10.6): the replicated store that
    /// keeps each pool's numbers, else (without Raft) memory alone.
    sweep_store: RefCell<Option<std::sync::Arc<store::Db>>>,
    /// In a lead term: each pool's sweeps and since when its last ended
    /// (or the lead began), and the PGs' reports for the running ones.
    sweep_state: RefCell<SweepState>,
    /// How often a pool is swept: [`sweeps::EVERY`] but in tests.
    sweep_every: Cell<Duration>,
    /// Tests: sweeps don't complete while set ([`Meta::hold_sweeps`]).
    sweeps_held: Cell<bool>,
    /// The map service's extra addresses (D457): this member's, recorded
    /// when it takes the lead, and the store the leader's are read from
    /// for redirects. `None` without Raft or without extra addresses.
    map_addrs: RefCell<Option<MapAddrs>>,
    /// When each PG's primary was last asked to scrub it now (D229, D230),
    /// and whether deep.
    scrub_asked: RefCell<HashMap<(u32, u32), (Instant, bool)>>,
    /// `UndoDedup`'s last word from each PG (D555): bytes its reference
    /// runs still name.
    undo_left: RefCell<BTreeMap<(u32, u32), u64>>,
    /// Where `UndoDedup`'s next round starts among the devices, when the
    /// pool's budget is too small to ask them all at once (D567).
    undo_turn: Cell<usize>,
}

/// Whether to ask PG `k`'s primary to scrub it now (`deep` or light),
/// given what it was last asked (D229, D230), and if so notes the ask: not
/// again within [`SCRUB_ASK_AGAIN`], unless deep after only light. A light
/// ask doesn't stand for a deep one, but a deep scrub counts as light too.
fn ask_scrub_now(
    asked: &mut HashMap<(u32, u32), (Instant, bool)>,
    k: (u32, u32),
    deep: bool,
    at: Instant,
) -> bool {
    let again = asked.get(&k).is_none_or(|(t, was_deep)| {
        at.duration_since(*t) >= SCRUB_ASK_AGAIN || (deep && !*was_deep)
    });
    if again {
        asked.insert(k, (at, deep));
    }
    again
}

/// A PG's scrub ask as [`ask_scrub_now`] noted it: when, and whether deep.
type NotedAsk = ((u32, u32), (Instant, bool));

/// After an ask to scrub `pgs` that their primary didn't wholly take (it
/// answered fewer queued, or didn't answer): each PG still noted as that
/// ask (`noted`, as [`ask_scrub_now`] left it) is asked again
/// [`SCRUB_RETRY`] after it rather than [`SCRUB_ASK_AGAIN`] (I471, #479).
/// A newer ask (deep after light) is left as it is.
fn retry_scrub_soon(asked: &mut HashMap<(u32, u32), (Instant, bool)>, noted: &[NotedAsk]) {
    for (k, n) in noted {
        if asked.get(k) != Some(n) {
            continue;
        }
        match n.0.checked_sub(SCRUB_ASK_AGAIN - SCRUB_RETRY) {
            Some(t) => {
                asked.insert(*k, (t, n.1));
            }
            // Too soon after the process started to date it back: asked
            // again at the next look.
            None => {
                asked.remove(k);
            }
        }
    }
}

/// How soon a PG its primary didn't take is asked for again (I471): a
/// node whose map hasn't caught up with the published one yet (the PG not
/// clean, or another primary, there) drops it.
pub const SCRUB_RETRY: Duration = Duration::from_secs(5);

/// How long before a primary is asked again to scrub a PG it was asked
/// to (D229, D230): it moved, or the scrub was cut short.
pub const SCRUB_ASK_AGAIN: Duration = Duration::from_secs(600);

/// How many times a recovered PG's primary is asked to scrub it before
/// giving up (one from before `ScrubNow` never does).
const RECOVERY_ASKS: u32 = 6;

/// Where members' extra map addresses are kept ([`Meta::keep_map_addresses`]).
struct MapAddrs {
    db: std::sync::Arc<store::Db>,
    /// Asks the writer thread to record this member's row.
    record: std::sync::mpsc::Sender<()>,
}

/// What a round of `UndoDedup` did ([`Admin::DedupUndo`], D555).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UndoRound {
    /// The pool's PGs whose reference runs name nothing, as their
    /// primaries last said, of how many.
    pub done: u32,
    pub total: u32,
    /// Bytes the PGs' reference runs still name, as last said (PGs not
    /// heard from yet not counted).
    pub left: u64,
    /// Bytes rewritten this round.
    pub rewritten: u64,
    /// Every PG said none is left in two rounds in a row: done.
    pub finished: bool,
    /// Why the round asked nothing: the pool is nearfull.
    pub nearfull: Option<String>,
}

/// About the most a device rewrites in one round of `UndoDedup` (asked of
/// each PG's primary, which stops past it): a second at the default rate,
/// so a pool past nearfull takes little more (about this much per device)
/// before the next round stops (D555).
pub const UNDO_BATCH: u64 = 64 << 20;

/// How long a node of [`hyperstor_proto::UNDO_PACE_VERSION`] rewrites for
/// one round of `UndoDedup` before it answers (D567): a node only writes
/// while a leader keeps asking, so with no leader (or a cancel) it stops
/// within about this long.
pub const UNDO_LEASE: Duration = Duration::from_secs(5);

/// The least share of an undo's budget a device is given, in KiB/s of
/// rewrites (D567): with a budget too small for every device at this, only
/// some are asked each round, in turn.
pub const UNDO_MIN_KIB: u64 = 16;

/// How many of `devices` primaries a round of `UndoDedup` asks, and each
/// one's rate in KiB/s, for a budget of `rate_mib` MiB/s of writes over
/// pool `p` (D567): every byte rewritten is written to each copy (`size`
/// for replicated, (k + m) / k for erasure coding).
pub fn undo_share(rate_mib: u16, p: &hyperstor_map::PoolInfo, devices: usize) -> (usize, u32) {
    let (num, den) = match p.kind {
        hyperstor_map::PoolKind::Ec { k, .. } => (u64::from(p.size), u64::from(k.max(1))),
        _ => (u64::from(p.size.max(1)), 1),
    };
    // KiB/s of rewrites the whole pool may do.
    let rewrites = (u64::from(rate_mib) << 10) * den / num;
    let asked = devices
        .min((rewrites / UNDO_MIN_KIB).max(1) as usize)
        .max(1);
    let each = (rewrites / asked as u64).max(1);
    (asked, each.min(u64::from(u32::MAX)) as u32)
}

/// The leader's dedup sweeps in one lead term ([`Meta::dedup_sweep`]).
#[derive(Default)]
struct SweepState {
    term: u64,
    pools: BTreeMap<u32, (sweeps::Sweep, Instant)>,
    reports: sweeps::Reports,
    counts: sweeps::Counts,
    /// The PGs freed, as their primaries told this lead (D588).
    freed: sweeps::Freed,
    /// How each pool's freeing last ended (D588).
    ends: BTreeMap<u32, sweeps::FreeEnd>,
}

/// Where the leader keeps scrub records ([`Meta::keep_scrubs`]).
struct ScrubStore {
    db: std::sync::Arc<store::Db>,
    /// Batches to write, each with the lead term it was made in.
    writes: std::sync::mpsc::Sender<(u64, scrubs::Changes)>,
    /// PGs of the batches the store refused, with their lead term, for
    /// [`Meta::scrub_writer`] to write again.
    refused: std::sync::Arc<std::sync::Mutex<RefusedScrubs>>,
}

/// PGs whose scrub record the store refused, each with the lead term.
type RefusedScrubs = Vec<(u64, (u32, u32))>;

/// PGs whose last scrub left objects unresolved, with how many.
pub type Inconsistent = BTreeMap<(u32, u32), u32>;

/// A `dedup-sweep` operation's progress, as
/// [`Admin::DedupSweepProgress`] answers it (D586): the pool's sweeps,
/// and how many of its `pgs` reported the sweep asked about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepProgress {
    pub sweep: sweeps::Sweep,
    pub reported: u32,
    pub pgs: u32,
}

/// A `dedup-free` operation's progress, as [`Admin::DedupFreeProgress`]
/// answers it (D588): how many of the pool's `pgs` freed for the sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreeProgress {
    pub freed: u32,
    pub pgs: u32,
    /// Every PG freed, or the pool holds nothing to free any more: its end
    /// is kept, so it isn't started again.
    pub done: bool,
    /// Cancelled, now or before: nodes stop after the PG each is on.
    pub cancelled: bool,
}

/// One device's stuck PGs, as `Stuck` reports them: (pool, PG, epoch).
type StuckPgs = Vec<(u32, u32, u64)>;

/// PGs devices report they can't serve (I276): (device, pool, PG,
/// epoch), the epoch a fence waits for, or 0 for a primary that can't
/// peer.
pub type Stuck = Vec<(u32, u32, u32, u64)>;

/// What a storage node did with an encrypted session the map service
/// asked it to keep, before encryption is turned on (D414, #515).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kept {
    /// Kept, and a ping answered through it.
    Yes,
    /// Dropped or kept plain: its kernel lacks the `tls` module.
    Dropped,
    /// Dropped or plain, but its map is older than the map service's: it
    /// may not be in `allow` yet, so it refused TLS for now.
    Behind,
    /// No answer in time: a slow node, not a sign of either.
    NoAnswer,
}

impl Kept {
    /// A drop by a node whose map is `behind` says nothing yet.
    fn or_behind(self, behind: bool) -> Kept {
        if self == Kept::Dropped && behind {
            Kept::Behind
        } else {
            self
        }
    }
}

/// How long a device's stuck report counts: devices send one about every
/// second while any PG is stuck.
const STUCK_FOR: Duration = Duration::from_secs(3);

/// A device's report of the addresses it serves without a certificate,
/// each with its connections, and when it came.
type UnauthenticatedReport = (Instant, Vec<(String, u32)>);

/// How many addresses one device's report may name: more is a flood,
/// and the count per node says so already.
pub const UNAUTHENTICATED_MAX: usize = 256;
/// How long a device's report counts: three of its periods.
const UNAUTHENTICATED_FOR: Duration = Duration::from_secs(30);

/// An address storage nodes serve without a certificate (D373;
/// 30-data-path-tls.md §33.4): who mode `require` would cut off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnauthenticatedPeer {
    pub addr: String,
    /// Connections from it served so, summed over the nodes.
    pub connections: u32,
    /// The storage nodes that served it.
    pub nodes: Vec<u32>,
}

/// Where a revocation is in force on the data path (D384).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevokedOn {
    /// In the map: storage nodes, the map service's data port and clients
    /// refuse the certificate.
    Nodes,
    /// The cluster's mode is `off`: no connection shows a certificate.
    Off,
    /// A storage node that is up runs a build from before the list, or
    /// hasn't said which it runs: the map doesn't carry it yet.
    OldNodes,
}

impl RevokedOn {
    pub fn as_str(self) -> &'static str {
        match self {
            RevokedOn::Nodes => "nodes",
            RevokedOn::Off => "off",
            RevokedOn::OldNodes => "old_nodes",
        }
    }
}

/// A pool's usage as [`Admin::PgUsage`] answers it: the reports' version
/// and, unless unchanged, the bytes of PG n at n (`None`: not reported).
pub type PoolUsage = (u64, Option<Vec<Option<u64>>>);

fn wall_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos() as u64)
}

/// Each device's data region and free bytes, as it last reported them
/// (D156): kept by the leader only, like heartbeats, and not in the map.
pub type DeviceSpace = BTreeMap<u32, (u64, u64)>;

/// Bytes in a TiB: a device's weight is its capacity in TiB (D158).
const TIB: f64 = (1u64 << 40) as f64;

/// What only the leader knows, for `GetStatus` (I197): how long ago each
/// node was last heard from, scrub's unrepaired PGs, flapping nodes,
/// each device's space and each device's shard format (#497).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LeaderView {
    pub heard: BTreeMap<u32, Duration>,
    pub inconsistent: Inconsistent,
    pub flapping: Flapping,
    pub space: DeviceSpace,
    pub stuck: Stuck,
    /// Devices whose drives aren't answering, with their notes (#369).
    pub drives: Vec<(u32, String)>,
    /// The shard format each device reported (D274, #497).
    pub formats: BTreeMap<u32, u8>,
    /// Devices reporting slow reads, and whether their failure is held
    /// because most devices are slow too (D543).
    pub slow: Vec<(u32, bool)>,
    /// What each device's dedup passes still have to read (D589).
    pub backlogs: Vec<(u32, hyperstor_proto::PoolBacklog)>,
}

/// How long a device's report of its dedup backlog counts (D589): sent
/// every few seconds while a pool has dedup on.
const BACKLOG_FOR: Duration = Duration::from_secs(60);

/// How long a follower keeps the leader's view: `GetStatus` is polled
/// every few seconds by each UI tab.
const LEADER_VIEW_FOR: Duration = Duration::from_secs(1);

/// How long the leader waits for the group to commit a map.
const COMMIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default down-out interval (07-placement.md §5.3).
pub const DOWN_OUT: Duration = Duration::from_secs(600);
/// How long an hsfs metadata server may go without a heartbeat before the
/// map stops listing it (D475): five of its 3 s heartbeats.
pub const FSMETA_SILENT: Duration = Duration::from_secs(15);
/// A metadata server's id: its certificate's, as a token names it.
fn valid_fsmeta_id(id: &str) -> bool {
    (1..=32).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// What a member that doesn't lead says while it knows no leader: nothing
/// can change the map until one is elected.
pub const NO_LEADER: &str = "this map service member isn't the leader, and no leader is known";

/// How a change to the map that isn't published in time begins (D236):
/// it is in the leader's working map, published if the leader keeps the
/// lead, lost if it doesn't.
pub const NOT_PUBLISHED: &str = "the change isn't published yet";

/// A member's role as [`Admin::Lead`] reports it (D125).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lead {
    /// The only member, without Raft: no other leader to fence.
    Standalone,
    /// Leads since `since`, its volume work as client `instance`.
    Leader {
        since: Instant,
        instance: u64,
    },
    Follower,
}

/// What a map service member does (04-decisions.md D72, D73).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The only member, without Raft: everything, at once.
    Standalone,
    /// Leads the group: grants leases and serves the map at once, changes
    /// roles from 1.25 leases after `since` (D73).
    Leader { since: Instant },
    /// Serves the map; redirects the rest to the leader, if known.
    Follower { leader: Option<SocketAddr> },
}

/// Default map lease (04-decisions.md D48).
pub const LEASE: Duration = Duration::from_millis(600);

/// Flap damping (04-decisions.md D149): a node marked down stays down at
/// least this long, doubled for each further down within
/// [`FLAP_WINDOW`], up to [`FLAP_HOLD_MAX`].
pub const FLAP_HOLD_MIN: Duration = Duration::from_secs(2);
pub const FLAP_HOLD_MAX: Duration = Duration::from_secs(60);
/// How long a node's down transitions count toward its damping and its
/// flapping warning; after this long without one, it starts afresh.
pub const FLAP_WINDOW: Duration = Duration::from_secs(600);

/// Nodes that went down at least twice within [`FLAP_WINDOW`], with how
/// many times (health warns about them, D149).
pub type Flapping = BTreeMap<u32, u32>;

/// How long a node is held down after its `downs`th down within the
/// window: [`FLAP_HOLD_MIN`] doubled for each before, at most
/// [`FLAP_HOLD_MAX`].
pub fn flap_hold(downs: usize) -> Duration {
    let doublings = downs.saturating_sub(1).min(16) as u32;
    (FLAP_HOLD_MIN * 2u32.pow(doublings)).min(FLAP_HOLD_MAX)
}

/// A node's recent down transitions and how long it is held down.
#[derive(Default)]
struct Damping {
    downs: std::collections::VecDeque<Instant>,
    hold_until: Option<Instant>,
}

impl Meta {
    pub fn new(map: ClusterMap) -> Rc<Self> {
        Self::with_lease(map, LEASE)
    }

    pub fn with_lease(map: ClusterMap, lease: Duration) -> Rc<Self> {
        Self::build(map, lease, Role::Standalone, None)
    }

    /// A member of a replicated map service: it serves `seed` (the
    /// cluster file's map) until the store's map is applied, follows until
    /// Raft says it leads, and commits what it publishes through
    /// `commits`. Feed it [`replica::ToReactor`] with [`Meta::follow`].
    pub fn replicated(
        seed: ClusterMap,
        lease: Duration,
        commits: tokio::sync::mpsc::UnboundedSender<replica::Commit>,
    ) -> Rc<Self> {
        let m = Self::build(
            seed.clone(),
            lease,
            Role::Follower { leader: None },
            Some(commits),
        );
        // Not `Rc::get_mut`: the fields are set once, here.
        let mut m = Rc::try_unwrap(m).ok().expect("just built");
        m.seed = Some(seed);
        m.persisted.set(false);
        Rc::new(m)
    }

    fn build(
        map: ClusterMap,
        lease: Duration,
        role: Role,
        commits: Option<tokio::sync::mpsc::UnboundedSender<replica::Commit>>,
    ) -> Rc<Self> {
        Rc::new(Meta {
            published: RefCell::new(map.clone()),
            map: RefCell::new(map),
            role: Cell::new(role),
            lead_gen: Cell::new(0),
            uncommitted: Cell::new(None),
            commits,
            seed: None,
            persisted: Cell::new(true),
            beats: RefCell::new(HashMap::new()),
            fs_beats: RefCell::new(HashMap::new()),
            fs_rooms: RefCell::default(),
            fsmeta_silent: Cell::new(FSMETA_SILENT),
            probed: Rc::default(),
            space: RefCell::new(BTreeMap::new()),
            fullness: RefCell::new(BTreeMap::new()),
            kind_reports: RefCell::new(BTreeMap::new()),
            formats: RefCell::new(BTreeMap::new()),
            tls: RefCell::new(hyperstor_client::process_identity()),
            split_reports: RefCell::new(HashMap::new()),
            leader_view: RefCell::new(None),
            granted: RefCell::new(HashMap::new()),
            fencing: RefCell::new(std::collections::HashSet::new()),
            conns: RefCell::new(HashMap::new()),
            vconns: RefCell::new(HashMap::new()),
            reports: RefCell::new(HashMap::new()),
            suspect: RefCell::new(std::collections::HashSet::new()),
            endpoint_reports: RefCell::new(HashMap::new()),
            endpoint_damping: RefCell::new(HashMap::new()),
            lease,
            started: Cell::new(Instant::now()),
            acked: RefCell::new(HashMap::new()),
            revoked_given: RefCell::new(Vec::new()),
            unauthenticated: RefCell::new(BTreeMap::new()),
            down_out: Cell::new(DOWN_OUT),
            down_since: RefCell::new(HashMap::new()),
            damping: RefCell::new(HashMap::new()),
            inconsistent: RefCell::new(BTreeMap::new()),
            stuck: RefCell::new(BTreeMap::new()),
            slow: RefCell::new(slow::SlowDevices::default()),
            backlogs: RefCell::default(),
            usage: RefCell::new(BTreeMap::new()),
            usage_version: Cell::new(wall_nanos()),
            volume_space: RefCell::new(space::Space::default()),
            perf: RefCell::new(perf::Perf::default()),
            fabric: RefCell::new(fabric::Fabric::default()),
            scrubs: RefCell::new(BTreeMap::new()),
            scrubs_changed: RefCell::new(BTreeSet::new()),
            scrub_store: RefCell::new(None),
            oracle: oracle::Oracle::default(),
            oracle_store: RefCell::new(None),
            safe_store: RefCell::new(None),
            safe_mem: RefCell::default(),
            safe_last: Cell::new(None),
            safe_behind: Cell::new(safe_point::BEHIND),
            safe_reports: RefCell::default(),
            sweep_store: RefCell::new(None),
            sweep_state: RefCell::default(),
            sweep_every: Cell::new(sweeps::EVERY),
            sweeps_held: Cell::new(false),
            map_addrs: RefCell::new(None),
            scrub_asked: RefCell::new(HashMap::new()),
            undo_left: RefCell::default(),
            undo_turn: Cell::new(0),
        })
    }

    /// Keeps scrub records (D227) in `db`, the replicated store: loaded
    /// when this member takes the lead, written by a thread of their own.
    /// Those the store refuses are written again while it still leads.
    pub fn keep_scrubs(&self, db: std::sync::Arc<store::Db>) {
        self.keep_scrubs_by(db, |db, batch| scrubs::write(db, batch));
    }

    /// [`Meta::keep_scrubs`], written with `write`.
    fn keep_scrubs_by(
        &self,
        db: std::sync::Arc<store::Db>,
        mut write: impl FnMut(&store::Db, &scrubs::Changes) -> Result<(), String> + Send + 'static,
    ) {
        let (writes, rx) = std::sync::mpsc::channel::<(u64, scrubs::Changes)>();
        let refused = std::sync::Arc::new(std::sync::Mutex::new(RefusedScrubs::new()));
        let again = refused.clone();
        let w = db.clone();
        std::thread::Builder::new()
            .name("scrub-records".into())
            .spawn(move || {
                // One line per kind of failure while it lasts, not one a
                // minute: a member that lost the lead refuses them all.
                let mut failing = false;
                for (term, batch) in rx {
                    let Err(e) = write(&w, &batch) else {
                        failing = false;
                        continue;
                    };
                    again
                        .lock()
                        .unwrap()
                        .extend(batch.iter().map(|(at, _)| (term, *at)));
                    if !failing {
                        failing = true;
                        eprintln!("hyperstor-meta: scrub records not written: {e}");
                    }
                }
            })
            .expect("scrub records thread");
        *self.scrub_store.borrow_mut() = Some(ScrubStore {
            db,
            writes,
            refused,
        });
    }

    /// Keeps this member's extra map addresses `more` (D457) in `db`, the
    /// replicated store, under its primary address `primary`: written by a
    /// thread of its own each time it takes the lead (a write waits for
    /// the group), and again while the store refuses it
    /// ([`member_maps::keep`]). Followers read the leader's from there to
    /// redirect.
    pub fn keep_map_addresses(
        &self,
        db: std::sync::Arc<store::Db>,
        primary: SocketAddr,
        more: Vec<SocketAddr>,
    ) {
        let (record, rx) = std::sync::mpsc::channel::<()>();
        let w = db.clone();
        std::thread::Builder::new()
            .name("member-maps".into())
            .spawn(move || {
                member_maps::keep(
                    rx,
                    member_maps::RECORD_FOR,
                    member_maps::RECORD_PAUSE,
                    || member_maps::set(&w, primary, &more),
                )
            })
            .expect("member maps thread");
        *self.map_addrs.borrow_mut() = Some(MapAddrs { db, record });
    }

    /// `reply` for a caller that reached this member at `local`: a
    /// redirect to the leader names the leader's address on the caller's
    /// network (D457), as the leader recorded its addresses; anything
    /// else, and a redirect without them, as it was.
    pub fn redirect_for(
        &self,
        local: Option<SocketAddr>,
        reply: hyperstor_proto::Msg,
    ) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let Msg::Error {
            code: Code::NotLeader,
            map_epoch,
            detail,
        } = reply
        else {
            return reply;
        };
        let (Some(local), Ok(leader), Some(a)) = (
            local,
            detail.parse::<SocketAddr>(),
            self.map_addrs.borrow().as_ref().map(|a| a.db.clone()),
        ) else {
            return Msg::Error {
                code: Code::NotLeader,
                map_epoch,
                detail,
            };
        };
        let more = member_maps::get(&a, leader);
        let to = member_maps::pick(&self.published.borrow(), local.ip(), leader, &more);
        Msg::Error {
            code: Code::NotLeader,
            map_epoch,
            detail: to.to_string(),
        }
    }

    /// Keeps transaction timestamps' reservations (D428) in `db`, the
    /// replicated store, written by a thread of their own.
    pub fn keep_timestamps(&self, db: std::sync::Arc<store::Db>) {
        *self.oracle_store.borrow_mut() = Some(oracle::spawn_writer(db.clone()));
        *self.safe_store.borrow_mut() = Some(safe_point::spawn_writer(db));
    }

    /// Runs `job` on the safe point's thread, in this lead's term; `mem`
    /// does it in memory without Raft.
    async fn safe_job<T>(
        &self,
        job: impl FnOnce(u64, hyperstor_reactor::chan::OneSender<T>) -> safe_point::Job,
        mem: impl FnOnce(&mut safe_point::Kept) -> T,
        lost: impl FnOnce(String) -> T,
    ) -> T {
        if !self.leads() {
            return lost(self.not_leader());
        }
        let term = self.lead_gen.get();
        let tx = self.safe_store.borrow().clone();
        let Some(tx) = tx else {
            return mem(&mut self.safe_mem.borrow_mut());
        };
        let (reply, rx) = hyperstor_reactor::chan::oneshot();
        if tx.send(job(term, reply)).is_err() {
            return lost("the safe point's thread stopped".into());
        }
        // Not forever: without a majority a write never ends.
        match hyperstor_reactor::time::timeout(COMMIT_TIMEOUT, rx.recv()).await {
            Ok(Some(r)) if self.lead_gen.get() == term => r,
            Ok(Some(_)) => lost("the lead changed".into()),
            _ => lost("not committed (does a majority of members answer?)".into()),
        }
    }

    /// Notes a sweep's report (D516) and answers the collection point: the
    /// lowest mark reported for any PG of the published map, at most `ts`.
    /// A PG unreported in this lead, reported under another PG count, or
    /// of a pool splitting, counts as 0.
    fn collection_point(&self, term: u64, below: u64, pgs: &[(u32, u32, u32)], ts: u64) -> u64 {
        let mut r = self.safe_reports.borrow_mut();
        if r.0 != term {
            *r = (term, safe_point::Reports::new());
        }
        safe_point::note(&mut r.1, below, pgs);
        let map = self.published.borrow();
        let pgs = map.pgs.keys().map(|&(pool, pg)| {
            // Objects move between PGs while a pool splits (D187).
            let count = match map.pools.get(&pool) {
                Some(p) if p.split.is_none() => p.pg_count,
                _ => 0,
            };
            (pool, pg, count)
        });
        safe_point::collection_point(&r.1, pgs, ts)
    }

    /// The safe point (D512), for a range's primary: moved to the clock's
    /// at most every [`safe_point::FRESH`]; and the collection point, from
    /// the sweeps' reports, this one's `below` and `pgs` with them (D516).
    /// Only the leader answers.
    pub async fn safe_point(
        self: Rc<Self>,
        below: u64,
        pgs: Vec<(u32, u32, u32)>,
    ) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let map_epoch = self.published.borrow().epoch;
        if !self.leads() {
            return Msg::Error {
                code: Code::NotLeader,
                map_epoch,
                detail: self.leader_hint(),
            };
        }
        let term = self.lead_gen.get();
        if let Some((t, ts, at)) = self.safe_last.get()
            && t == term
            && at.elapsed() < safe_point::FRESH
        {
            let collect = self.collection_point(term, below, &pgs, ts);
            return Msg::SafePointOk { ts, collect };
        }
        let behind = self.safe_behind.get();
        let r = self
            .safe_job(
                |term, reply| safe_point::Job::Advance(term, behind, reply),
                |k| Ok(k.advance(oracle::now_us(), behind)),
                Err,
            )
            .await;
        match r {
            Ok(ts) => {
                self.safe_last.set(Some((term, ts, Instant::now())));
                let collect = self.collection_point(term, below, &pgs, ts);
                Msg::SafePointOk { ts, collect }
            }
            Err(detail) => Msg::Error {
                code: if self.leads() {
                    Code::Unavailable
                } else {
                    Code::NotLeader
                },
                map_epoch,
                detail,
            },
        }
    }

    /// Makes the safe point trail the clock by `behind`, for tests that
    /// can't wait ten minutes; answered afresh from then on.
    #[doc(hidden)]
    pub fn set_safe_behind(&self, behind: Duration) {
        self.safe_behind.set(behind);
        self.safe_last.set(None);
    }

    /// Keeps dedup's sweep numbers in `db`, the replicated store: read
    /// when this member takes the lead, written as sweeps start and end.
    /// Owners of ids are read from it too (D591).
    pub fn keep_sweeps(&self, db: std::sync::Arc<store::Db>) {
        *self.sweep_store.borrow_mut() = Some(db);
    }

    /// How often each pool with dedup on is swept ([`sweeps::EVERY`]).
    pub fn set_sweep_every(&self, every: Duration) {
        self.sweep_every.set(every);
    }

    /// Tests: while `held`, no sweep completes, however many PGs report
    /// (#779).
    pub fn hold_sweeps(&self, held: bool) {
        self.sweeps_held.set(held);
    }

    /// Tests: the PGs of `pool` reported for its running sweep, as this
    /// lead holds them.
    pub fn sweep_reports(&self, pool: u32) -> usize {
        let st = self.sweep_state.borrow();
        let Some((s, _)) = st.pools.get(&pool) else {
            return 0;
        };
        st.reports
            .iter()
            .filter(|((p, _), r)| *p == pool && r.2 == s.running)
            .count()
    }

    /// Tests: forgets every sweep's reports and counts, as a new lead
    /// starts without them ([`Meta::sweeps_of_lead`], #779).
    pub fn drop_sweep_reports(&self) {
        let mut st = self.sweep_state.borrow_mut();
        st.reports = sweeps::Reports::new();
        st.counts = sweeps::Counts::new();
        st.freed = sweeps::Freed::new();
    }

    /// A PG primary's ask about `pool`'s dedup sweeps (34-dedup.md
    /// §37.10.6), with the PGs it scanned and marked for: notes those of
    /// the running sweep, ends it once every PG of the pool reported it
    /// under the map's PG epoch and count, starts the next when its time
    /// comes, and answers the pool's numbers. Only the leader; a pool
    /// with dedup off is swept only while it still holds content objects
    /// ([`sweeps::Sweep::swept_off`], D555), else its numbers stay.
    ///
    /// `bytes`, from a node of [`hyperstor_proto::ACCOUNTING_VERSION`],
    /// counts each PG's bytes; a sweep that ends with every PG counted is
    /// measured (§37.10.5). Such a node is answered what the pool's last
    /// sweep measured and whether it is swept with dedup off.
    ///
    /// `freed`, from a node of [`hyperstor_proto::FREED_VERSION`]: the PGs
    /// it freed, noted for the `dedup-free` operation (D588). Such a node
    /// is answered whether that was cancelled.
    pub async fn dedup_sweep(
        self: Rc<Self>,
        pool: u32,
        pgs: Vec<(u32, u64, u32, u64)>,
        bytes: Option<Vec<(u64, u64)>>,
        freed: Option<Vec<(u32, u64)>>,
    ) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg, SweptPool};
        let new_node = bytes.is_some();
        let map_epoch = self.published.borrow().epoch;
        if !self.leads() {
            return Msg::Error {
                code: Code::NotLeader,
                map_epoch,
                detail: self.leader_hint(),
            };
        }
        let term = self.lead_gen.get();
        let (cur, since) = {
            let mut st = self.sweep_state.borrow_mut();
            self.sweeps_of_lead(&mut st, term);
            if let Some(f) = &freed {
                sweeps::note_freed(&mut st.freed, pool, f);
            }
            let now = Instant::now();
            let (cur, since) = *st
                .pools
                .entry(pool)
                .or_insert((sweeps::Sweep::default(), now));
            let mut ours = Vec::new();
            let mut counted = Vec::new();
            for (i, r) in pgs.into_iter().enumerate() {
                if r.3 == cur.running && cur.runs() {
                    if let Some(b) = bytes.as_ref().and_then(|b| b.get(i)) {
                        counted.push(*b);
                    }
                    ours.push(r);
                }
            }
            sweeps::note(&mut st.reports, pool, &ours);
            if counted.len() == ours.len() {
                sweeps::count(&mut st.counts, pool, &ours, &counted);
            }
            (cur, since)
        };
        let on = self
            .published
            .borrow()
            .pools
            .get(&pool)
            .is_some_and(|p| p.dedup.is_some());
        let answer = |s: sweeps::Sweep| Msg::DedupSweepOk {
            running: s.running,
            complete: s.complete,
            pool: new_node.then_some(SweptPool {
                measured: s.measured,
                swept_off: !on && s.swept_off(),
                free_held: freed.is_some().then(|| {
                    let st = self.sweep_state.borrow();
                    st.ends.get(&pool).is_some_and(|e| e.holds(s.complete))
                }),
            }),
        };
        let all_in = {
            let st = self.sweep_state.borrow();
            sweeps::all_reported(&st.reports, &self.published.borrow(), pool, cur.running)
                && !self.sweeps_held.get()
        };
        let next = (on || cur.swept_off())
            .then(|| sweeps::step(cur, all_in, since.elapsed(), self.sweep_every.get()))
            .flatten();
        let Some(mut next) = next else {
            return answer(cur);
        };
        if next.complete > cur.complete {
            let st = self.sweep_state.borrow();
            next.measured =
                sweeps::measured(&st.counts, &self.published.borrow(), pool, next.complete);
        }
        if let Err(detail) = self.write_sweep(pool, next).await {
            return Msg::Error {
                code: if self.leads() {
                    Code::Unavailable
                } else {
                    Code::NotLeader
                },
                map_epoch,
                detail,
            };
        }
        let mut st = self.sweep_state.borrow_mut();
        if st.term != term {
            return Msg::Error {
                code: Code::NotLeader,
                map_epoch,
                detail: "the lead changed".into(),
            };
        }
        let e = st.pools.entry(pool).or_insert((next, Instant::now()));
        // Two asks may step at once, to the same numbers.
        let s = sweeps::Sweep {
            running: e.0.running.max(next.running),
            complete: e.0.complete.max(next.complete),
            measured: if next.complete > e.0.complete {
                next.measured
            } else {
                e.0.measured
            },
        };
        if s.complete > e.0.complete {
            e.1 = Instant::now();
            match s.measured {
                Some((r, c)) => eprintln!(
                    "hyperstor-meta: pool {pool}: dedup sweep {} complete: {r} bytes referenced, {c} in content objects",
                    s.complete
                ),
                None => eprintln!(
                    "hyperstor-meta: pool {pool}: dedup sweep {} complete",
                    s.complete
                ),
            }
        }
        e.0 = s;
        drop(st);
        answer(s)
    }

    /// The sweeps' state for lead `term`: on a new lead, each pool's
    /// numbers as the store has them, its reports dropped.
    fn sweeps_of_lead(&self, st: &mut SweepState, term: u64) {
        if st.term == term {
            return;
        }
        let kept = match &*self.sweep_store.borrow() {
            Some(db) => sweeps::load(db).unwrap_or_default(),
            // Without Raft: what this member had.
            None => st.pools.iter().map(|(p, (s, _))| (*p, *s)).collect(),
        };
        let ends = match &*self.sweep_store.borrow() {
            Some(db) => sweeps::load_ends(db).unwrap_or_default(),
            None => std::mem::take(&mut st.ends),
        };
        let now = Instant::now();
        *st = SweepState {
            term,
            pools: kept.into_iter().map(|(p, s)| (p, (s, now))).collect(),
            reports: sweeps::Reports::new(),
            counts: sweeps::Counts::new(),
            freed: sweeps::Freed::new(),
            ends,
        };
    }

    /// `StartDedupSweep` (D571, 34-dedup.md §37.10.6): starts `pool`'s
    /// next sweep now rather than when its day comes, and answers its
    /// number and `true`; while one runs, that one and `false`. Refused
    /// ([`sweeps::NOTHING_TO_SWEEP`]) for a pool with dedup off that
    /// isn't swept. The numbers are written before the answer, so a new
    /// leader goes on with the sweep; nodes learn of it when they next
    /// ask, at their next pass. Only the leader.
    pub async fn dedup_sweep_now(self: Rc<Self>, pool: u32) -> Result<(u64, bool), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if pool == META_POOL {
            return Err(".meta has no dedup".into());
        }
        let on = match self.published.borrow().pools.get(&pool) {
            Some(p) => p.dedup.is_some(),
            None => return Err(format!("no pool {pool}")),
        };
        let term = self.lead_gen.get();
        let cur = {
            let mut st = self.sweep_state.borrow_mut();
            self.sweeps_of_lead(&mut st, term);
            st.pools
                .get(&pool)
                .map_or_else(sweeps::Sweep::default, |e| e.0)
        };
        let Some(next) = sweeps::start_now(cur, on)? else {
            return Ok((cur.running, false));
        };
        self.write_sweep(pool, next).await?;
        let mut st = self.sweep_state.borrow_mut();
        if st.term != term {
            return Err(self.not_leader());
        }
        let e = st.pools.entry(pool).or_insert((next, Instant::now()));
        // An ask may have started it too, to the same number.
        e.0.running = e.0.running.max(next.running);
        eprintln!(
            "hyperstor-meta: pool {pool}: dedup sweep {} started on request",
            e.0.running
        );
        Ok((e.0.running, true))
    }

    /// A `dedup-sweep` operation's view of `pool`'s sweep `sweep` (D586):
    /// the pool's numbers, and how many of its PGs reported `sweep` under
    /// the PG epoch and PG count the published map has now. With
    /// `abandon`, abandons it first if it is the one running (D587): its
    /// reports are dropped, nodes see no sweep run at their next ask, and
    /// the next sweep takes its number.
    /// Only the leader; reports are its own, so a new leader counts from
    /// nothing until the PGs send theirs again (I655).
    pub async fn dedup_sweep_progress(
        self: Rc<Self>,
        pool: u32,
        sweep: u64,
        abandon: bool,
    ) -> Result<SweepProgress, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let pgs = match self.published.borrow().pools.get(&pool) {
            Some(p) => p.pg_count,
            None => return Err(format!("no pool {pool}")),
        };
        let term = self.lead_gen.get();
        let cur = {
            let mut st = self.sweep_state.borrow_mut();
            self.sweeps_of_lead(&mut st, term);
            st.pools
                .get(&pool)
                .map_or_else(sweeps::Sweep::default, |e| e.0)
        };
        let mut s = cur;
        if abandon && let Some(next) = sweeps::abandon(cur, sweep) {
            self.write_sweep(pool, next).await?;
            let completed = {
                let mut st = self.sweep_state.borrow_mut();
                if st.term != term {
                    return Err(self.not_leader());
                }
                let e = st.pools.entry(pool).or_insert((next, Instant::now()));
                let completed = e.0.complete >= sweep;
                if !completed {
                    // The next counts its day from now, as from an end.
                    *e = (next, Instant::now());
                }
                s = e.0;
                if !completed {
                    st.reports.retain(|(p, _), _| *p != pool);
                    st.counts.retain(|(p, _), _| *p != pool);
                }
                completed
            };
            if completed {
                // An ask completed it meanwhile: it stays complete, and the
                // store has it so again.
                self.write_sweep(pool, s).await?;
            } else {
                eprintln!("hyperstor-meta: pool {pool}: dedup sweep {sweep} abandoned on request");
            }
        }
        let reported = {
            let st = self.sweep_state.borrow();
            let map = self.published.borrow();
            st.reports
                .iter()
                .filter(|((p, pg), (epoch, count, sw))| {
                    *p == pool
                        && *sw == sweep
                        && *count == pgs
                        && map.pg(pool, *pg).is_some_and(|i| i.epoch == *epoch)
                })
                .count() as u32
        };
        Ok(SweepProgress {
            sweep: s,
            reported,
            pgs,
        })
    }

    /// The pools due a `dedup-free` operation (D588, [`sweeps::free_due`]),
    /// with the sweep it is for. None until every storage node that is up
    /// says what it freed, or one would never end.
    pub fn dedup_frees_due(&self) -> Vec<(u32, u64)> {
        if !self.leads() {
            return Vec::new();
        }
        let due: Vec<(u32, u64)> = {
            let mut st = self.sweep_state.borrow_mut();
            self.sweeps_of_lead(&mut st, self.lead_gen.get());
            let map = self.published.borrow();
            st.pools
                .iter()
                .filter_map(|(pool, (s, _))| {
                    let on = map.pools.get(pool)?.dedup.is_some();
                    let ended = st.ends.get(pool).copied().unwrap_or_default();
                    Some((*pool, sweeps::free_due(*s, on, ended)?))
                })
                .collect()
        };
        if due.is_empty() || self.nodes_read(hyperstor_proto::FREED_VERSION).is_err() {
            return Vec::new();
        }
        due
    }

    /// A `dedup-free` operation's view of `pool`'s freeing after `sweep`
    /// (D588). Its end, all freed or cancelled with `cancel`, is written
    /// before the answer, so a new leader keeps to it; nodes hear of a
    /// cancel at their next ask, before the next PG each would free. A
    /// cancel once a later sweep completed stops nothing: that one frees
    /// all this one would. Only the leader.
    pub async fn dedup_free_progress(
        self: Rc<Self>,
        pool: u32,
        sweep: u64,
        cancel: bool,
    ) -> Result<FreeProgress, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let (pgs, on) = match self.published.borrow().pools.get(&pool) {
            Some(p) => (p.pg_count, p.dedup.is_some()),
            None => return Err(format!("no pool {pool}")),
        };
        let term = self.lead_gen.get();
        let (freed, nothing_left, ended) = {
            let mut st = self.sweep_state.borrow_mut();
            self.sweeps_of_lead(&mut st, term);
            let s = st.pools.get(&pool).map_or_else(Default::default, |e| e.0);
            (
                sweeps::freed_for(&st.freed, pool, pgs, sweep),
                !on && !s.swept_off(),
                st.ends.get(&pool).copied().unwrap_or_default(),
            )
        };
        let was_cancelled = ended.holds(sweep);
        let done = !was_cancelled && (freed == pgs || nothing_left);
        let cancelled = was_cancelled || (cancel && !done);
        if (done || cancelled) && ended.sweep < sweep {
            let end = sweeps::FreeEnd { sweep, cancelled };
            self.write_settings("dedup-free", move |db| sweeps::write_end(db, pool, &end))
                .await?;
            let mut st = self.sweep_state.borrow_mut();
            if st.term != term {
                return Err(self.not_leader());
            }
            st.ends.insert(pool, end);
        }
        Ok(FreeProgress {
            freed,
            pgs,
            done,
            cancelled,
        })
    }

    /// Each pool's sweeps as this member's copy of the store has them, with
    /// what the last measured (D555); without a store, the leader's own.
    pub fn dedup_sweeps(&self) -> BTreeMap<u32, sweeps::Sweep> {
        match &*self.sweep_store.borrow() {
            Some(db) => sweeps::load(db).unwrap_or_default(),
            None => self
                .sweep_state
                .borrow()
                .pools
                .iter()
                .map(|(p, (s, _))| (*p, *s))
                .collect(),
        }
    }

    /// A round of `UndoDedup` on `pool` (D555, 34-dedup.md §37.10.7):
    /// refused while the pool has dedup on; nothing asked once it is
    /// nearfull. Else the primary of each PG with references left (each
    /// PG, once every one said none is left, to be sure) rewrites up to
    /// [`UNDO_BATCH`], the devices at once, each its PGs one by one until
    /// it has rewritten that much (the rest wait for the next round). A
    /// primary that doesn't answer (moved, down, from before) is asked
    /// again at the next round. With `rate_mib` (D567), the pool's whole
    /// budget in MiB/s of writes, its copies counted: split evenly over
    /// the devices asked, each at least [`UNDO_MIN_KIB`] KiB/s, so with a
    /// small budget only some devices are asked each round, in turn; a
    /// node from before [`hyperstor_proto::UNDO_PACE_VERSION`] isn't asked
    /// then. Without it, each device rewrites at the pool's dedup rate.
    /// A node of that version stops its batch after [`UNDO_LEASE`], so
    /// it stops writing within about that once no leader asks again.
    pub async fn dedup_undo_round(
        self: Rc<Self>,
        pool: u32,
        rate_mib: Option<u16>,
    ) -> Result<UndoRound, String> {
        use hyperstor_proto::{Msg, Target};
        if !self.leads() {
            return Err(self.not_leader());
        }
        let map = self.published.borrow().clone();
        let Some(p) = map.pools.get(&pool) else {
            return Err(format!("no pool {pool}"));
        };
        // Off in the published map too: nodes stop their passes only
        // once they see it.
        let working_on = self
            .map
            .borrow()
            .pools
            .get(&pool)
            .is_some_and(|w| w.dedup.is_some());
        if p.dedup.is_some() || working_on {
            return Err(format!(
                "pool {pool} has dedup on: turn it off first (hsctl pool set --pool {pool} --dedup off)"
            ));
        }
        let pgs: Vec<u32> = map
            .pgs
            .range((pool, 0)..=(pool, u32::MAX))
            .map(|(k, _)| k.1)
            .collect();
        let total = pgs.len() as u32;
        let tally = |left: &BTreeMap<(u32, u32), u64>| -> (u32, u64, bool) {
            let mut done = 0;
            let mut bytes = 0;
            for g in &pgs {
                match left.get(&(pool, *g)) {
                    Some(0) => done += 1,
                    Some(b) => bytes += b,
                    None => {}
                }
            }
            (done, bytes, done == total)
        };
        let (verify, ask) = {
            let mut left = self.undo_left.borrow_mut();
            left.retain(|(p, g), _| *p != pool || pgs.contains(g));
            let (_, _, all) = tally(&left);
            let ask: Vec<u32> = pgs
                .iter()
                .copied()
                .filter(|g| all || left.get(&(pool, *g)) != Some(&0))
                .collect();
            (all, ask)
        };
        let devices = fullness::devices(&map, &self.space.borrow());
        if let Some((l, d)) = fullness::pool(&map, pool, &devices)
            && l >= fullness::Level::Nearfull
        {
            let (done, left, _) = tally(&self.undo_left.borrow());
            let used = d.and_then(|d| devices.get(&d)).map_or(0.0, |x| x.1);
            return Ok(UndoRound {
                done,
                total,
                left,
                rewritten: 0,
                finished: false,
                nearfull: Some(format!(
                    "pool {pool} is nearfull (device {} is {used:.1}% used, past {:.1}%)",
                    d.map_or("?".into(), |d| d.to_string()),
                    map.full_ratios.nearfull as f64 / 10.0
                )),
            });
        }
        let mut by: BTreeMap<u32, Vec<(u32, u64)>> = BTreeMap::new();
        for g in ask {
            if let Some(info) = map.pg(pool, g)
                && let Some(d) = info.primary()
            {
                by.entry(d).or_default().push((g, info.epoch));
            }
        }
        let kib_s = match rate_mib {
            Some(r) => {
                let (asked, kib_s) = undo_share(r, p, by.len());
                // Those not asked this round go first in the next one.
                let turn = self.undo_turn.get() % by.len().max(1);
                let mut all: Vec<_> = std::mem::take(&mut by).into_iter().collect();
                all.rotate_left(turn);
                self.undo_turn.set(turn + asked);
                by = all.into_iter().take(asked).collect();
                kib_s
            }
            None => {
                u32::from(
                    p.dedup
                        .map_or(hyperstor_map::DedupSettings::RATE_MIB, |d| d.rate_mib),
                ) << 10
            }
        };
        let mut waits = Vec::new();
        for (d, pgs) in by {
            let Some(addr) = map.device_addr(d) else {
                continue;
            };
            let (tx, rx) = hyperstor_reactor::chan::oneshot();
            let (me, map_epoch) = (self.clone(), map.epoch);
            hyperstor_reactor::spawn(async move {
                let mut out = Vec::new();
                let mut done = 0u64;
                let c = me.versioned_conn(addr).await;
                let paced = c
                    .as_ref()
                    .is_some_and(|c| c.version() >= hyperstor_proto::UNDO_PACE_VERSION);
                // A device's round ends with a batch's worth, or after
                // UNDO_LEASE: the rest wait for the next round, after the
                // next fullness check.
                let most = if paced {
                    (u64::from(kib_s) << 10) * UNDO_LEASE.as_secs()
                } else {
                    UNDO_BATCH
                };
                let until = std::time::Instant::now() + UNDO_LEASE;
                for (pg, pg_epoch) in pgs {
                    let now = std::time::Instant::now();
                    if done >= most || paced && now >= until {
                        break;
                    }
                    let asked = async {
                        let c = c.as_ref()?;
                        if c.version() < hyperstor_proto::ACCOUNTING_VERSION
                            || rate_mib.is_some() && !paced
                        {
                            return None;
                        }
                        let to = Target {
                            pool,
                            pg,
                            map_epoch,
                            pg_epoch,
                            lease: 0,
                        };
                        let pace = paced.then(|| hyperstor_proto::UndoPace {
                            kib_s,
                            ms: (until - now).as_millis().max(1) as u32,
                        });
                        let ask = Msg::DedupUndo {
                            to,
                            max_bytes: most - done,
                            pace,
                        };
                        match c.call(&ask, &[]).await.ok()? {
                            (Msg::DedupUndoOk { rewritten, left }, _) => Some((rewritten, left)),
                            _ => None,
                        }
                    };
                    let wait = if paced {
                        UNDO_LEASE + Duration::from_secs(60)
                    } else {
                        Duration::from_secs(300)
                    };
                    let r = hyperstor_reactor::time::timeout(wait, asked)
                        .await
                        .ok()
                        .flatten();
                    done += r.map_or(0, |(w, _)| w);
                    out.push((pg, r));
                }
                let _ = tx.send(out);
            });
            waits.push(rx);
        }
        let mut rewritten = 0;
        let mut all_none = true;
        for rx in waits {
            let Some(out) = rx.recv().await else {
                continue;
            };
            let mut left = self.undo_left.borrow_mut();
            for (pg, r) in out {
                match r {
                    Some((w, l)) => {
                        rewritten += w;
                        if l > 0 {
                            all_none = false;
                        }
                        left.insert((pool, pg), l);
                    }
                    None => {
                        all_none = false;
                        left.remove(&(pool, pg));
                    }
                }
            }
        }
        let (done, left, all) = tally(&self.undo_left.borrow());
        Ok(UndoRound {
            done,
            total,
            left,
            rewritten,
            finished: verify && all && all_none,
            nearfull: None,
        })
    }

    /// Writes a pool's sweep numbers to the replicated store, if kept
    /// there: by a thread, as a write waits for the group.
    async fn write_sweep(&self, pool: u32, s: sweeps::Sweep) -> Result<(), String> {
        self.write_settings("dedup-sweep", move |db| sweeps::write(db, pool, &s))
            .await
    }

    /// Runs `write` on the replicated store, if one is kept, in a thread
    /// named `name`.
    async fn write_settings(
        &self,
        name: &str,
        write: impl FnOnce(&store::Db) -> Result<(), String> + Send + 'static,
    ) -> Result<(), String> {
        let db = self.sweep_store.borrow().clone();
        let Some(db) = db else {
            return Ok(());
        };
        let (tx, rx) = hyperstor_reactor::chan::oneshot();
        std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let _ = tx.send(write(&db));
            })
            .map_err(|e| e.to_string())?;
        // Not forever: without a majority a write never ends.
        match hyperstor_reactor::time::timeout(COMMIT_TIMEOUT, rx.recv()).await {
            Ok(Some(r)) => r,
            _ => Err("not committed (does a majority of members answer?)".into()),
        }
    }

    /// A client's [`hyperstor_proto::Msg::KvHold`]: sets the hold, or
    /// releases it for `ts` 0.
    pub async fn kv_hold_msg(self: Rc<Self>, name: String, ts: u64) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let map_epoch = self.published.borrow().epoch;
        let fail = |code, detail| Msg::Error {
            code,
            map_epoch,
            detail,
        };
        let not_leader = |e: &str| e.starts_with("this map service member isn't the leader");
        // Operators' holds aren't a client's to set or release (D517).
        if name.starts_with(safe_point::OPERATOR) {
            return fail(
                Code::Invalid,
                format!("holds named {}… are operators'", safe_point::OPERATOR),
            );
        }
        if ts == 0 {
            return match self.release_kv_hold(name).await {
                Ok(_) => Msg::KvHoldOk {
                    safe_point: self.kv_holds().await.map_or(0, |k| k.safe_point),
                },
                Err(e) if not_leader(&e) => fail(Code::NotLeader, self.leader_hint()),
                Err(e) => fail(Code::Unavailable, e),
            };
        }
        match self.set_kv_hold(name, ts).await {
            Ok(safe_point) => Msg::KvHoldOk { safe_point },
            Err(e @ safe_point::Refused::Below { .. }) => fail(Code::TooOld, e.to_string()),
            Err(e @ safe_point::Refused::Name(_)) => fail(Code::Invalid, e.to_string()),
            Err(safe_point::Refused::Store(e)) if not_leader(&e) => {
                fail(Code::NotLeader, self.leader_hint())
            }
            Err(safe_point::Refused::Store(e)) => fail(Code::Unavailable, e),
        }
    }

    /// The safe point and the holds (D513). Only the leader.
    pub async fn kv_holds(&self) -> Result<safe_point::Kept, String> {
        self.safe_job(safe_point::Job::List, |k| Ok(k.clone()), Err)
            .await
    }

    /// Sets hold `name` at `ts`; the safe point. Only the leader.
    pub async fn set_kv_hold(&self, name: String, ts: u64) -> Result<u64, safe_point::Refused> {
        safe_point::valid_name(&name)?;
        let n = name.clone();
        let behind = self.safe_behind.get();
        self.safe_job(
            |term, reply| safe_point::Job::Hold(term, name, ts, behind, reply),
            |k| k.hold_at(&n, ts, oracle::now_us(), behind),
            |e| Err(safe_point::Refused::Store(e)),
        )
        .await
    }

    /// Releases hold `name`; whether there was one. Only the leader.
    pub async fn release_kv_hold(&self, name: String) -> Result<bool, String> {
        let n = name.clone();
        self.safe_job(
            |term, reply| safe_point::Job::Release(term, name, reply),
            |k| Ok(k.holds.remove(&n).is_some()),
            Err,
        )
        .await
    }

    /// `count` transaction timestamps (D428; 32-kv-transactions.md
    /// §35.3): from memory within the lead's reservation, which is made,
    /// or renewed, through Raft when needed. Only the leader answers.
    pub async fn timestamps(self: Rc<Self>, count: u32) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let fail = |code: Code, detail: String| Msg::Error {
            code,
            map_epoch: self.published.borrow().epoch,
            detail,
        };
        if count == 0 || count > oracle::MAX_COUNT {
            return fail(Code::Invalid, format!("{count} timestamps asked"));
        }
        let t = Instant::now();
        loop {
            if !self.leads() {
                return fail(Code::NotLeader, self.leader_hint());
            }
            let term = self.lead_gen.get();
            let (take, renew) = self.oracle.take(term, count, oracle::now_us());
            match take {
                oracle::Take::Got(first) => {
                    if renew {
                        self.clone().reserve_timestamps(term, None);
                    }
                    return Msg::TimestampsOk { first };
                }
                oracle::Take::Start => self.clone().reserve_timestamps(term, None),
                oracle::Take::Reserve(through) => {
                    self.clone().reserve_timestamps(term, Some(through))
                }
            }
            if t.elapsed() > COMMIT_TIMEOUT {
                return fail(
                    Code::Unavailable,
                    "no timestamps reserved (does a majority of members answer?)".into(),
                );
            }
            sleep(Duration::from_millis(1)).await;
        }
    }

    /// Reserves timestamps in lead `term` through `through`, or the first
    /// reservation of the lead if `None` and it has none, from a task of
    /// its own; nothing if one is being made.
    fn reserve_timestamps(self: Rc<Self>, term: u64, through: Option<u64>) {
        if !self.oracle.begin() {
            return;
        }
        hyperstor_reactor::spawn(async move {
            let now = oracle::now_us();
            let starting = self.oracle.take(term, 0, now).0 == oracle::Take::Start;
            let through = through.unwrap_or(now + oracle::RESERVE.as_micros() as u64);
            let store = self.oracle_store.borrow().clone();
            let Some(tx) = store else {
                if starting {
                    self.oracle.unreplicated(term);
                } else {
                    self.oracle.reserved(term, u64::MAX);
                }
                self.oracle.end();
                return;
            };
            // Not forever: without a majority a write never ends, and the
            // next request tries again.
            use hyperstor_reactor::time::timeout;
            let failed = if starting {
                let (reply, rx) = hyperstor_reactor::chan::oneshot();
                let _ = tx.send(oracle::Job::Start(reply));
                match timeout(COMMIT_TIMEOUT, rx.recv()).await {
                    Ok(Some(Ok((last, limit)))) => {
                        if self.lead_gen.get() == term {
                            self.oracle.started(term, last, limit);
                        }
                        None
                    }
                    Ok(Some(Err(e))) => Some(e),
                    _ => None,
                }
            } else {
                let (reply, rx) = hyperstor_reactor::chan::oneshot();
                let _ = tx.send(oracle::Job::Reserve(through, reply));
                match timeout(COMMIT_TIMEOUT, rx.recv()).await {
                    Ok(Some(Ok(()))) => {
                        self.oracle.reserved(term, through);
                        None
                    }
                    Ok(Some(Err(e))) => Some(e),
                    _ => None,
                }
            };
            if let Some(e) = failed
                && self.leads()
            {
                eprintln!("hyperstor-meta: transaction timestamps not reserved: {e}");
            }
            self.oracle.end();
        });
    }

    /// Every PG's scrub record: the leader's own, else this member's copy
    /// of the store.
    pub fn scrub_records(&self) -> scrubs::Records {
        if self.leads() {
            return self.scrubs.borrow().clone();
        }
        match &*self.scrub_store.borrow() {
            Some(s) => scrubs::load(&s.db).unwrap_or_default(),
            None => scrubs::Records::new(),
        }
    }

    /// A primary's report of one scrub of a PG (D227), with its detail
    /// when the node sends one.
    pub fn scrub_reported(
        &self,
        pool: u32,
        pg: u32,
        unresolved: u32,
        detail: Option<&hyperstor_proto::ScrubDetail>,
    ) {
        {
            let mut inc = self.inconsistent.borrow_mut();
            if unresolved == 0 {
                inc.remove(&(pool, pg));
            } else {
                inc.insert((pool, pg), unresolved);
            }
        }
        let Some(d) = detail else { return };
        let now = unix_now();
        self.scrubs
            .borrow_mut()
            .entry((pool, pg))
            .or_insert_with(|| scrubs::PgScrubs::new(now))
            .note(scrubs::Summary::from_report(unresolved, d), d.deep);
        self.scrubs_changed.borrow_mut().insert((pool, pg));
    }

    /// [`Admin::ScrubNow`]: how many of `pool`'s `pgs` (all if empty) were
    /// scrubbed since `since`, of how many; asks the primaries of the
    /// others, each again after [`SCRUB_ASK_AGAIN`] (a primary that moved,
    /// or a scrub cut short). PGs gone since (merged) count as done.
    pub fn scrub_now(
        self: Rc<Self>,
        pool: u32,
        pgs: Vec<u32>,
        deep: bool,
        since: u64,
        cancel: bool,
    ) -> Result<(u32, u32), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let map = self.published.borrow().clone();
        let Some(p) = map.pools.get(&pool) else {
            return Err(format!("no pool {pool}"));
        };
        if p.kind == PoolKind::Cache {
            return Err(format!("pool {pool} is a cache pool: it isn't scrubbed"));
        }
        let pgs: Vec<u32> = if pgs.is_empty() {
            map.pgs
                .range((pool, 0)..=(pool, u32::MAX))
                .map(|(k, _)| k.1)
                .collect()
        } else {
            pgs
        };
        let total = pgs.len() as u32;
        let records = self.scrubs.borrow();
        let pending: Vec<(u32, u32)> = pgs
            .iter()
            .map(|g| (pool, *g))
            .filter(|k| map.pgs.contains_key(k))
            .filter(|k| {
                records
                    .get(k)
                    .is_none_or(|r| (if deep { r.deep_at() } else { r.light_at() }) < since)
            })
            .collect();
        drop(records);
        let done = total - pending.len() as u32;
        let now = Instant::now();
        let ask: Vec<(u32, u32)> = if cancel {
            pending
        } else {
            let mut asked = self.scrub_asked.borrow_mut();
            pending
                .into_iter()
                .filter(|k| ask_scrub_now(&mut asked, *k, deep, now))
                .collect()
        };
        if !ask.is_empty() {
            hyperstor_reactor::spawn(self.clone().ask_scrub(ask, deep, cancel, !cancel));
        }
        Ok((done, total))
    }

    /// Sends `ScrubNow` for `pgs` to each one's primary, as the published
    /// map has it; a device that doesn't answer is asked again later. With
    /// `retry`, PGs a primary didn't take (or that have none reachable) are
    /// asked for again [`SCRUB_RETRY`] after, not [`SCRUB_ASK_AGAIN`] (I471).
    async fn ask_scrub(
        self: Rc<Self>,
        pgs: Vec<(u32, u32)>,
        deep: bool,
        cancel: bool,
        retry: bool,
    ) {
        use hyperstor_proto::Msg;
        let map = self.published.borrow().clone();
        let noted = |pgs: &[(u32, u32)]| -> Vec<NotedAsk> {
            let asked = self.scrub_asked.borrow();
            pgs.iter()
                .filter_map(|k| asked.get(k).map(|n| (*k, *n)))
                .collect()
        };
        let not_taken = |n: Vec<NotedAsk>| {
            if retry {
                retry_scrub_soon(&mut self.scrub_asked.borrow_mut(), &n);
            }
        };
        let mut by: BTreeMap<u32, Vec<(u32, u32)>> = BTreeMap::new();
        let mut none = Vec::new();
        for k in pgs {
            match map.pg(k.0, k.1).and_then(|i| i.primary()) {
                Some(d) => by.entry(d).or_default().push(k),
                None => none.push(k),
            }
        }
        not_taken(noted(&none));
        for (d, pgs) in by {
            let n = noted(&pgs);
            let Some(addr) = map.device_addr(d) else {
                not_taken(n);
                continue;
            };
            let sent = pgs.len() as u32;
            let asked = async {
                let c = self.conn(addr).await.ok()?;
                c.call(&Msg::ScrubNow { pgs, deep, cancel }, &[]).await.ok()
            };
            let taken = matches!(
                hyperstor_reactor::time::timeout(Duration::from_secs(5), asked).await,
                Ok(Some((Msg::ScrubNowOk { queued }, _))) if queued >= sent
            );
            if !taken {
                not_taken(n);
            }
        }
    }

    /// Scrub after recovery (28-scrub.md §31.7, D230), on the leader: a PG
    /// whose PG epoch changed (a member added, back or replaced: backfill,
    /// refill or peering pushed to it) is light-scrubbed, with the hole
    /// check, once it has been clean for `settle`: its primary is asked,
    /// again every [`SCRUB_ASK_AGAIN`] until a scrub since reports, at most
    /// [`RECOVERY_ASKS`] times. Kept in memory: a new leader starts from
    /// the map it publishes first.
    pub async fn recovery_scrubs(self: Rc<Self>, settle: Duration) {
        // Each PG's epoch at the last look; `None` until this member leads.
        let mut seen: Option<BTreeMap<(u32, u32), u64>> = None;
        // PGs to scrub: since when clean (Unix seconds), and asks so far.
        let mut due: BTreeMap<(u32, u32), (Option<u64>, u32)> = BTreeMap::new();
        loop {
            sleep(Duration::from_secs(1).min(settle)).await;
            if !self.leads() {
                seen = None;
                due.clear();
                continue;
            }
            let map = self.published.borrow().clone();
            let epochs: BTreeMap<(u32, u32), u64> =
                map.pgs.iter().map(|(k, i)| (*k, i.epoch)).collect();
            if let Some(before) = &seen {
                for (k, e) in &epochs {
                    if before.get(k).is_some_and(|b| b != e) {
                        due.insert(*k, (None, 0));
                    }
                }
            }
            seen = Some(epochs);
            let now = unix_now();
            let mut ask = Vec::new();
            let records = self.scrubs.borrow();
            due.retain(|k, (clean_since, asks)| {
                let (Some(info), Some(p)) = (map.pgs.get(k), map.pools.get(&k.0)) else {
                    return false;
                };
                if p.kind == PoolKind::Cache || p.scrub.hours == 0 || *asks >= RECOVERY_ASKS {
                    return false;
                }
                let clean = info.acting == info.up && info.acting_count() >= p.size as usize;
                if !clean {
                    *clean_since = None;
                    return true;
                }
                let since = *clean_since.get_or_insert(now);
                if records.get(k).is_some_and(|r| r.light_at() >= since) {
                    return false;
                }
                if Duration::from_secs(now.saturating_sub(since)) >= settle {
                    ask.push(*k);
                }
                true
            });
            drop(records);
            let at = Instant::now();
            let mut asked = self.scrub_asked.borrow_mut();
            ask.retain(|k| {
                let again = ask_scrub_now(&mut asked, *k, false, at);
                if again && let Some(d) = due.get_mut(k) {
                    d.1 += 1;
                }
                again
            });
            drop(asked);
            if !ask.is_empty() {
                // Not retried soon: each ask counts towards RECOVERY_ASKS.
                hyperstor_reactor::spawn(self.clone().ask_scrub(ask, false, false, false));
            }
        }
    }

    /// The leader's writes of scrub records (D227): every `every`, the
    /// records changed since the last, new PGs' and removed PGs', and those
    /// of a batch the store refused (#796), as they are now. Not those of
    /// an earlier lead: another leader may have written newer ones since,
    /// and this one loaded what the store has.
    pub async fn scrub_writer(self: Rc<Self>, every: Duration) {
        loop {
            sleep(every).await;
            if !self.leads() {
                continue;
            }
            let mut changed = std::mem::take(&mut *self.scrubs_changed.borrow_mut());
            let term = self.lead_gen.get();
            if let Some(s) = &*self.scrub_store.borrow() {
                let refused = std::mem::take(&mut *s.refused.lock().unwrap());
                changed.extend(refused.iter().filter(|r| r.0 == term).map(|r| r.1));
            }
            let batch = scrubs::changes(
                &self.published.borrow(),
                &mut self.scrubs.borrow_mut(),
                &changed,
                unix_now(),
            );
            if batch.is_empty() {
                continue;
            }
            if let Some(s) = &*self.scrub_store.borrow() {
                let _ = s.writes.send((term, batch));
            }
        }
    }

    fn bump_usage(&self) {
        self.usage_version
            .set(wall_nanos().max(self.usage_version.get() + 1));
    }

    /// Takes a primary's usage report (D155) and returns how many PGs it
    /// now has from `device`. A full report drops the device's PGs it
    /// leaves out: the device is no longer their primary.
    pub fn note_usage(&self, device: u32, full: bool, pgs: &[(u32, u32, u64)]) -> u32 {
        let mut u = self.usage.borrow_mut();
        let n = u.len();
        if full {
            let named: std::collections::HashSet<_> = pgs.iter().map(|&(p, g, _)| (p, g)).collect();
            u.retain(|k, (d, _)| *d != device || named.contains(k));
        }
        let mut changed = u.len() != n;
        for &(pool, pg, bytes) in pgs {
            changed |= u.insert((pool, pg), (device, bytes)) != Some((device, bytes));
        }
        let known = u.values().filter(|(d, _)| *d == device).count() as u32;
        drop(u);
        if changed {
            self.bump_usage();
        }
        known
    }

    /// [`Admin::PgUsage`]'s answer.
    pub fn pool_usage(&self, pool: u32, since: u64) -> Result<PoolUsage, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let version = self.usage_version.get();
        if since == version {
            return Ok((version, None));
        }
        let Some(n) = self.published.borrow().pools.get(&pool).map(|p| p.pg_count) else {
            return Err(format!("no pool {pool}"));
        };
        let u = self.usage.borrow();
        let bytes = (0..n)
            .map(|pg| u.get(&(pool, pg)).map(|&(_, b)| b))
            .collect();
        Ok((version, Some(bytes)))
    }

    /// Takes a primary's `PgSpace` (D335) and answers it: how many PGs the
    /// leader holds from the device, and the heads when the device's are
    /// another version.
    pub fn pg_space(
        &self,
        device: u32,
        full: bool,
        heads: u64,
        payload: &[u8],
    ) -> (hyperstor_proto::Msg, Vec<u8>) {
        use hyperstor_proto::{Code, Msg};
        if !self.leads() {
            return (
                Msg::Error {
                    code: Code::NotLeader,
                    map_epoch: self.published.borrow().epoch,
                    detail: self.leader_hint(),
                },
                Vec::new(),
            );
        }
        let pgs = match hyperstor_proto::space::decode_report(payload) {
            Ok(p) => p,
            Err(e) => {
                return (
                    Msg::Error {
                        code: Code::Invalid,
                        map_epoch: self.published.borrow().epoch,
                        detail: format!("bad space report: {e}"),
                    },
                    Vec::new(),
                );
            }
        };
        let mut s = self.volume_space.borrow_mut();
        let known = s.note(device, full, pgs);
        let (version, h) = s.heads_for(heads);
        (
            Msg::PgSpaceOk {
                known,
                heads: version,
            },
            h.to_vec(),
        )
    }

    /// Forgets the primaries' space reports, as a new leader starts
    /// without them (tests).
    pub fn forget_space_reports(&self) {
        self.volume_space.borrow_mut().forget_reports();
    }

    /// [`Admin::Space`]'s answer.
    pub fn space_view(&self) -> Result<space::SpaceView, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let pools: BTreeMap<u32, u32> = self
            .published
            .borrow()
            .pools
            .iter()
            .filter(|(id, _)| **id != hyperstor_map::META_POOL)
            .map(|(id, p)| (*id, p.pg_count))
            .collect();
        Ok(self.volume_space.borrow().view(&pools))
    }

    /// The leader's catalog of volumes for the space counts (D335): every
    /// `every`, every data pool's volumes, trash and deletes under way
    /// included, and the branch records of lineages with clones or
    /// rollbacks. Through a client of its own, connected to this member
    /// (at `map_address`), new each time it gains the lead.
    pub async fn space_catalog(self: Rc<Self>, every: Duration, map_address: SocketAddr) {
        let mut client: Option<(u64, Rc<hyperstor_client::Client>)> = None;
        loop {
            sleep(every).await;
            if !self.leads() {
                continue;
            }
            let generation = self.lead_gen.get();
            let c = match &client {
                Some((g, c)) if *g == generation => c.clone(),
                _ => match hyperstor_client::Client::connect(map_address, 0).await {
                    Ok(c) => {
                        client = Some((generation, c.clone()));
                        c
                    }
                    Err(_) => continue,
                },
            };
            let pools: Vec<u32> = self
                .published
                .borrow()
                .pools
                .keys()
                .copied()
                .filter(|&p| p != hyperstor_map::META_POOL)
                .collect();
            let read = async {
                c.refresh_map().await?;
                let mut volumes = Vec::new();
                for p in pools {
                    volumes.extend(c.list_volumes(p).await?);
                }
                let mut branches = HashMap::new();
                for l in space::lineages_to_read(&volumes) {
                    branches.insert(l, c.branches(l).await?);
                }
                Ok::<_, hyperstor_client::ClientError>((volumes, branches))
            };
            // Filesystems (D560): a failed read keeps the last.
            let filesystems = async {
                let store = hyperstor_kv::Store::open(c.clone(), hyperstor_kv::FS_STORE);
                let mut out = Vec::new();
                for info in hyperstor_fsmeta::Fs::list(&store).await? {
                    let Some(fs) = hyperstor_fsmeta::Fs::open(&store, info.id).await? else {
                        continue;
                    };
                    let skipped = fs.skipped().await?;
                    // A filesystem's files (D557): unknown if not read.
                    let files = fs.files().await.ok().flatten();
                    let (branch, chain) = info
                        .clone
                        .as_ref()
                        .map_or((0, Vec::new()), |c| (c.branch, c.chain.clone()));
                    out.push(space::Filesystem {
                        id: info.id,
                        lineage: info.lineage,
                        branch,
                        chain,
                        skipped,
                        pool: info.layout.pool,
                        tenant: info.tenant,
                        project: info.project,
                        name: info.name,
                        files,
                    });
                }
                Ok::<_, hyperstor_fsmeta::FsError>(out)
            };
            match filesystems.await {
                Ok(f) if self.leads() && self.lead_gen.get() == generation => {
                    self.volume_space.borrow_mut().set_filesystems(f);
                }
                Ok(_) => {}
                Err(e) => {
                    eprintln!("hyperstor-meta: the filesystems' catalog for space wasn't read: {e}")
                }
            }
            match read.await {
                Ok((volumes, branches)) if self.leads() && self.lead_gen.get() == generation => {
                    self.volume_space
                        .borrow_mut()
                        .set_catalog(volumes, branches);
                }
                Ok(_) => {}
                Err(e) => {
                    eprintln!("hyperstor-meta: the volumes' catalog for space wasn't read: {e}")
                }
            }
        }
    }

    /// The leader's view of the devices' load and drives (D218).
    pub fn perf(&self) -> perf::Perf {
        self.perf.borrow().clone()
    }

    /// Sets the fabric reconciler's policy and how often it runs (D208,
    /// D238); for tests, which can't wait out a 60 s dwell.
    pub fn set_fabric(&self, policy: hyperstor_fabric::reconcile::Policy, every: Duration) {
        let mut f = self.fabric.borrow_mut();
        f.policy = policy;
        f.every = every;
    }

    /// The ports nodes reported recently, as the leader last saw them.
    pub fn ports_seen(&self) -> std::collections::BTreeMap<String, fabric::Seen> {
        self.fabric.borrow().seen(Instant::now())
    }

    /// Sets how long a node stays down before its devices are marked out.
    pub fn set_down_out(&self, d: Duration) {
        self.down_out.set(d);
    }

    pub fn role(&self) -> Role {
        self.role.get()
    }

    /// Whether this member may change roles now: mark nodes down, move
    /// PGs, publish. A new leader first waits until every lease the old
    /// one granted has run out (D73).
    pub fn may_change_roles(&self) -> bool {
        match self.role.get() {
            Role::Standalone => true,
            Role::Leader { since } => since.elapsed() >= self.lease + self.lease / 4,
            Role::Follower { .. } => false,
        }
    }

    /// The leader's map-service address for a redirect: empty if unknown.
    fn leader_hint(&self) -> String {
        match self.role.get() {
            Role::Follower { leader: Some(a) } => a.to_string(),
            _ => String::new(),
        }
    }

    pub(crate) fn leads(&self) -> bool {
        !matches!(self.role.get(), Role::Follower { .. })
    }

    /// This member's role, with `instance`, its volume work's client
    /// instance, if it leads (D125).
    fn lead(&self, instance: u64) -> Lead {
        match self.role.get() {
            Role::Standalone => Lead::Standalone,
            Role::Leader { since } => Lead::Leader { since, instance },
            Role::Follower { .. } => Lead::Follower,
        }
    }

    /// This member's own [`LeaderView`]: complete only on the leader.
    fn own_view(&self, now: Instant) -> LeaderView {
        LeaderView {
            heard: self
                .beats
                .borrow()
                .iter()
                .map(|(n, t)| (*n, now.duration_since(*t)))
                .collect(),
            inconsistent: self.inconsistent.borrow().clone(),
            flapping: self.flapping(now),
            space: self.space.borrow().clone(),
            stuck: self.stuck_now(now),
            drives: self.drives_not_answering(),
            formats: self.device_formats(),
            slow: self.slow_now(now),
            backlogs: self.backlogs_now(now),
        }
    }

    /// What each device's dedup passes still have to read, as reported
    /// within [`BACKLOG_FOR`] (D589): known to the leader only.
    pub fn backlogs_now(&self, now: Instant) -> Vec<(u32, hyperstor_proto::PoolBacklog)> {
        let mut all = self.backlogs.borrow_mut();
        all.retain(|_, (at, _)| now.duration_since(*at) < BACKLOG_FOR);
        all.iter()
            .flat_map(|(d, (_, pools))| pools.iter().map(|p| (*d, *p)))
            .collect()
    }

    /// The devices reporting slow reads now, each with whether its
    /// failure is held (D543): known to the leader only.
    pub fn slow_now(&self, now: Instant) -> Vec<(u32, bool)> {
        // Asked while the map is borrowed for a change: none this time.
        let Ok(map) = self.map.try_borrow() else {
            return Vec::new();
        };
        self.slow.borrow_mut().state(&map, now)
    }

    /// The devices whose latest drive reading says the drive isn't
    /// answering (#369), and their notes: known to the leader only.
    pub fn drives_not_answering(&self) -> Vec<(u32, String)> {
        self.perf.borrow().not_answering()
    }

    /// The PGs devices reported stuck in the last [`STUCK_FOR`] (I276).
    pub fn stuck_now(&self, now: Instant) -> Stuck {
        self.stuck
            .borrow()
            .iter()
            .filter(|(_, (at, _))| now.duration_since(*at) < STUCK_FOR)
            .flat_map(|(d, (_, pgs))| pgs.iter().map(move |&(p, g, e)| (*d, p, g, e)))
            .collect()
    }

    /// [`Admin::LeaderView`]'s answer.
    async fn leader_view(&self) -> Option<LeaderView> {
        let leader = match self.role.get() {
            Role::Follower { leader: Some(a) } => a,
            Role::Follower { leader: None } => return None,
            _ => return Some(self.own_view(Instant::now())),
        };
        if let Some((at, v)) = &*self.leader_view.borrow()
            && at.elapsed() < LEADER_VIEW_FOR
        {
            return Some(v.clone());
        }
        // Stuck PGs asked apart (I276): a leader from before them answers
        // that with an error, and the rest of its view still counts.
        let asked = async {
            let c = self.conn(leader).await.ok()?;
            let state = c.call(&hyperstor_proto::Msg::LeaderState, &[]).await.ok()?;
            let stuck = match c.call(&hyperstor_proto::Msg::StuckState, &[]).await {
                Ok((hyperstor_proto::Msg::StuckStateOk { stuck }, _)) => stuck,
                _ => Vec::new(),
            };
            // Asked apart too (#369): a leader from before answers an error.
            let drives = match c.call(&hyperstor_proto::Msg::DriveState, &[]).await {
                Ok((hyperstor_proto::Msg::DriveStateOk { drives }, _)) => drives,
                _ => Vec::new(),
            };
            // And formats (#497): a leader from before shows none.
            let formats = match c.call(&hyperstor_proto::Msg::FormatState, &[]).await {
                Ok((hyperstor_proto::Msg::FormatStateOk { formats }, _)) => formats,
                _ => Vec::new(),
            };
            // And slow devices (D543): a leader from before shows none.
            let slow = match c.call(&hyperstor_proto::Msg::SlowState, &[]).await {
                Ok((hyperstor_proto::Msg::SlowStateOk { slow }, _)) => slow,
                _ => Vec::new(),
            };
            // And dedup's backlogs (D589): a leader from before shows none.
            let backlogs = match c.call(&hyperstor_proto::Msg::BacklogState, &[]).await {
                Ok((hyperstor_proto::Msg::BacklogStateOk { backlogs }, _)) => backlogs,
                _ => Vec::new(),
            };
            Some((state, stuck, drives, formats, slow, backlogs))
        };
        let Ok(Some((
            (
                hyperstor_proto::Msg::LeaderStateOk {
                    heard,
                    inconsistent,
                    flapping,
                    space,
                },
                _,
            ),
            stuck,
            drives,
            formats,
            slow,
            backlogs,
        ))) = hyperstor_reactor::time::timeout(LEADER_VIEW_FOR, asked).await
        else {
            return None;
        };
        let v = LeaderView {
            heard: heard
                .into_iter()
                .map(|(n, ms)| (n, Duration::from_millis(ms)))
                .collect(),
            inconsistent: inconsistent
                .into_iter()
                .map(|(p, g, k)| ((p, g), k))
                .collect(),
            flapping: flapping.into_iter().collect(),
            space: space.into_iter().map(|(d, t, f)| (d, (t, f))).collect(),
            stuck,
            drives,
            formats: formats.into_iter().collect(),
            slow,
            backlogs,
        };
        *self.leader_view.borrow_mut() = Some((Instant::now(), v.clone()));
        Some(v)
    }

    /// Applies what the Raft side reports (`replica::spawn`): maps the
    /// group committed, and who leads.
    pub async fn follow(
        self: Rc<Self>,
        mut rx: hyperstor_reactor::chan::Receiver<replica::ToReactor>,
    ) {
        use replica::{Leading, ToReactor};
        while let Some(ev) = rx.recv().await {
            match ev {
                ToReactor::Applied(m) => {
                    let m = *m;
                    self.persisted.set(true);
                    if m.epoch >= self.published.borrow().epoch {
                        *self.published.borrow_mut() = m.clone();
                    }
                    // The leader's working map runs ahead of what it
                    // published; a follower's is what was committed.
                    if !self.leads() || m.epoch > self.map.borrow().epoch {
                        *self.map.borrow_mut() = m;
                    }
                }
                ToReactor::Leader(Leading::Me) => {
                    if self.leads() {
                        continue;
                    }
                    let now = Instant::now();
                    self.role.set(Role::Leader { since: now });
                    // Its extra map addresses, for followers' redirects
                    // (D457).
                    if let Some(a) = self.map_addrs.borrow().as_ref() {
                        let _ = a.record.send(());
                    }
                    self.lead_gen.set(self.lead_gen.get() + 1);
                    // Liveness starts afresh (D73): every node gets a
                    // timeout's grace from now.
                    self.started.set(now);
                    self.beats.borrow_mut().clear();
                    self.fs_beats.borrow_mut().clear();
                    self.space.borrow_mut().clear();
                    self.kind_reports.borrow_mut().clear();
                    self.formats.borrow_mut().clear();
                    self.granted.borrow_mut().clear();
                    self.reports.borrow_mut().clear();
                    self.suspect.borrow_mut().clear();
                    self.fencing.borrow_mut().clear();
                    self.down_since.borrow_mut().clear();
                    self.damping.borrow_mut().clear();
                    self.inconsistent.borrow_mut().clear();
                    self.usage.borrow_mut().clear();
                    self.bump_usage();
                    self.volume_space.borrow_mut().forget_reports();
                    // Scrub records (D227) from the store, as the last
                    // leader wrote them.
                    let records = match &*self.scrub_store.borrow() {
                        Some(s) => scrubs::load(&s.db).unwrap_or_else(|e| {
                            eprintln!("hyperstor-meta: scrub records not read: {e}");
                            scrubs::Records::new()
                        }),
                        None => scrubs::Records::new(),
                    };
                    *self.scrubs.borrow_mut() = records;
                    self.scrubs_changed.borrow_mut().clear();
                    let published = self.published.borrow().clone();
                    *self.map.borrow_mut() = published.clone();
                    if !self.persisted.get() {
                        // A new group: the cluster file's map is the first,
                        // tried until it is committed, while this member
                        // leads in this term (I441). The publisher only
                        // publishes a working map newer than the published
                        // one, so a first commit refused or timed out (a
                        // loaded host, #430) would otherwise stay
                        // uncommitted until something changes the map:
                        // never, in a group without storage nodes.
                        let me = self.clone();
                        let term = self.lead_gen.get();
                        hyperstor_reactor::spawn(async move {
                            while !me.persisted.get() && me.leads() && me.lead_gen.get() == term {
                                if me.commit(&published).await {
                                    break;
                                }
                                sleep(Duration::from_millis(500)).await;
                            }
                        });
                    } else if let Some(seed) = &self.seed {
                        // Hosts added to the cluster file since: published
                        // like any change, once the wait is over.
                        self.map.borrow_mut().merge_new(seed);
                    }
                    // The realm rows' view (D259), in case the last leader
                    // wrote them and stopped before publishing it.
                    if self.persisted.get()
                        && let Some(s) = &*self.scrub_store.borrow()
                    {
                        match (realms::load(&s.db), tenancy::load(&s.db)) {
                            (Ok(r), Ok(t)) => {
                                let (hosts, tenants) = r.map_view();
                                let projects = t.map_view(!hosts.is_empty());
                                self.map
                                    .borrow_mut()
                                    .set_realm_view(hosts, tenants, projects);
                            }
                            (Err(e), _) | (_, Err(e)) => {
                                eprintln!("hyperstor-meta: realms not read: {e:?}")
                            }
                        }
                    }
                }
                ToReactor::Leader(l) => {
                    if self.leads() {
                        // What it ran as leader may be blocklisted next.
                        self.lead_gen.set(self.lead_gen.get() + 1);
                    }
                    self.role.set(Role::Follower {
                        leader: match l {
                            Leading::Other(a) => Some(a),
                            _ => None,
                        },
                    })
                }
            }
        }
    }

    /// Commits `map` through the group, if there is one; whether it was
    /// committed (no: this member no longer leads, or the group can't
    /// reach a majority).
    async fn commit(&self, map: &ClusterMap) -> bool {
        let Some(tx) = &self.commits else {
            return true;
        };
        let (reply, rx) = hyperstor_reactor::chan::oneshot();
        if tx
            .send(replica::Commit {
                map: map.clone(),
                reply,
            })
            .is_err()
        {
            return false;
        }
        // Not forever: without a majority of members a commit never ends,
        // and the publisher must keep trying (and say so) instead.
        let why = match hyperstor_reactor::time::timeout(COMMIT_TIMEOUT, rx.recv()).await {
            Ok(Some(Ok(()))) => {
                self.uncommitted.set(None);
                return true;
            }
            Ok(Some(Err(e))) => e.to_string(),
            Ok(None) => "the Raft side stopped".into(),
            Err(_) => format!(
                "no answer in {} s (does a majority of members answer?)",
                COMMIT_TIMEOUT.as_secs()
            ),
        };
        eprintln!(
            "hyperstor-meta: map epoch {} not committed: {why}",
            map.epoch
        );
        if self.uncommitted.get().is_none() {
            self.uncommitted.set(Some(Instant::now()));
        }
        false
    }

    /// Marks a device in or out of placement (19-administration.md §23.6) and
    /// recomputes the working map if that changed it; the publisher
    /// fences and publishes. Returns the working map's epoch.
    pub fn set_device_in(&self, device: u32, up_in: bool) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        if map
            .set_in(device, up_in)
            .ok_or_else(|| format!("no device {device}"))?
        {
            map.recompute();
        }
        Ok(map.epoch)
    }

    /// Sets a device's weight (04-decisions.md D158): `Some(w)` fixes it as
    /// the operator chose; `None` lets it follow the device's capacity
    /// again, from its last report if there is one, else from its next.
    /// Returns the working map's epoch and the weight now.
    pub fn set_device_weight(
        &self,
        device: u32,
        weight: Option<f64>,
    ) -> Result<(u64, f64), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if let Some(w) = weight.filter(|w| !w.is_finite() || *w < 0.0) {
            return Err(format!("a weight is a number of 0 or more, not {w}"));
        }
        let mut map = self.map.borrow_mut();
        let Some(was) = map.devices.get(&device).map(|d| d.weight) else {
            return Err(format!("no device {device}"));
        };
        let reported = self
            .space
            .borrow()
            .get(&device)
            .map(|(t, _)| *t as f64 / TIB);
        let now = weight.or(reported).unwrap_or(was);
        let set = if weight.is_some() {
            map.fixed_weights.insert(device)
        } else {
            map.fixed_weights.remove(&device)
        };
        if set || now != was {
            if let Some(d) = map.devices.get_mut(&device) {
                d.weight = now;
            }
            map.recompute();
        }
        Ok((map.epoch, now))
    }

    /// Changes a pool's scrub settings (28-scrub.md §31.2–31.3; D224,
    /// D226). A change that weakens them is refused unless `weaken`.
    /// Cache pools aren't scrubbed (09-replication.md §8.7): refused.
    /// Returns the working map's epoch and the settings before and after.
    pub fn set_scrub(
        &self,
        pool: u32,
        change: ScrubChange,
        weaken: bool,
    ) -> Result<(u64, ScrubSettings, ScrubSettings), ScrubRefused> {
        if !self.leads() {
            return Err(ScrubRefused::Invalid(self.not_leader()));
        }
        let mut map = self.map.borrow_mut();
        let Some(info) = map.pools.get(&pool) else {
            return Err(ScrubRefused::Invalid(format!("no pool {pool}")));
        };
        if info.kind == PoolKind::Cache {
            return Err(ScrubRefused::Invalid(format!(
                "pool {pool} is a cache pool: its data is recomputable and isn't scrubbed"
            )));
        }
        let was = info.scrub;
        let now = ScrubSettings {
            hours: change.hours.unwrap_or(was.hours),
            deep_every: change.deep_every.unwrap_or(was.deep_every),
            hole_repair: change.hole_repair.unwrap_or(was.hole_repair),
            deep_rate_mib: change.deep_rate_mib.unwrap_or(was.deep_rate_mib),
        };
        now.check().map_err(ScrubRefused::Invalid)?;
        let weakens = was.weakens(&now);
        if !weaken && !weakens.is_empty() {
            return Err(ScrubRefused::Weakens(weakens));
        }
        if now != was {
            map.pools.get_mut(&pool).expect("checked").scrub = now;
            map.epoch += 1;
        }
        Ok((map.epoch, was, now))
    }

    /// Sets the fullness ratios every device is held to (04-decisions.md
    /// D27, D182), in thousandths; one not given stays as it is. Returns
    /// the working map's epoch and the ratios now.
    pub fn set_full_ratios(
        &self,
        nearfull: Option<u16>,
        backfillfull: Option<u16>,
        full: Option<u16>,
    ) -> Result<(u64, FullRatios), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        let was = map.full_ratios;
        let now = FullRatios {
            nearfull: nearfull.unwrap_or(was.nearfull),
            backfillfull: backfillfull.unwrap_or(was.backfillfull),
            full: full.unwrap_or(was.full),
        };
        now.check()?;
        if now != was {
            map.full_ratios = now;
            map.epoch += 1;
        }
        drop(map);
        // Each device against the new ratios now, not at its next report.
        if now != was {
            let space: Vec<(u32, u64, u64)> = self
                .space
                .borrow()
                .iter()
                .map(|(&d, &(t, f))| (d, t, f))
                .collect();
            for (d, total, free) in space {
                self.note_backfillfull(d, total, free);
                self.note_fullness(d, total, free);
            }
        }
        Ok((self.map.borrow().epoch, now))
    }

    /// Marks `device` in the map while it is past `backfillfull`, so that
    /// primaries start no backfill to it (04-decisions.md D182), and
    /// clears it once it is a percent below, so a device at the threshold
    /// doesn't change the map with every report.
    fn note_backfillfull(&self, device: u32, total: u64, free: u64) {
        if !self.leads() || total == 0 {
            return;
        }
        let mut map = self.map.borrow_mut();
        if !map.devices.contains_key(&device) {
            return;
        }
        let used = total.saturating_sub(free);
        let at = map.full_ratios.backfillfull;
        let marked = map.backfillfull.contains(&device);
        let change = if marked {
            used <= FullRatios::limit(total, at.saturating_sub(10))
        } else {
            used > FullRatios::limit(total, at)
        };
        if change {
            if marked {
                map.backfillfull.remove(&device);
            } else {
                map.backfillfull.insert(device);
            }
            map.epoch += 1;
        }
    }

    /// Audits a device's fullness when it changes (04-decisions.md D27): as
    /// the map service, op `DeviceFullness`. A device's first report is
    /// audited only when it isn't ok.
    fn note_fullness(&self, device: u32, total: u64, free: u64) {
        if !self.leads() || !self.map.borrow().devices.contains_key(&device) {
            return;
        }
        let now = fullness::level(&self.map.borrow().full_ratios, total, free);
        let was = self.fullness.borrow_mut().insert(device, now);
        if was.unwrap_or(fullness::Level::Ok) != now {
            let used = 100.0 * total.saturating_sub(free) as f64 / total.max(1) as f64;
            audit_log::record(
                "hyperstor-meta",
                "DeviceFullness",
                &format!("device {device}"),
                &format!(
                    "{}, was {}: {used:.1}% used",
                    now.name(),
                    was.unwrap_or(fullness::Level::Ok).name()
                ),
            );
        }
    }

    /// Gives devices the weight of their capacity (04-decisions.md D158),
    /// from their space reports, except those an operator set. A device
    /// still at weight 0 (on a host that just joined) gets it at once; the
    /// others change together, once every live device in placement has
    /// reported, so devices of one size move no data on the way. A weight
    /// within 1 % of the capacity is left as it is.
    fn auto_weights(&self) {
        let space = self.space.borrow();
        let mut map = self.map.borrow_mut();
        let mut waiting = false;
        let mut changes: Vec<(u32, f64, bool)> = Vec::new();
        for d in map.devices.values() {
            let live = d.up_in && map.nodes.get(&d.node).is_some_and(|n| n.up);
            match space.get(&d.id) {
                None => waiting |= live,
                Some(&(total, _)) if total > 0 && !map.fixed_weights.contains(&d.id) => {
                    let want = total as f64 / TIB;
                    if (d.weight - want).abs() > want / 100.0 {
                        changes.push((d.id, want, d.weight == 0.0));
                    }
                }
                Some(_) => {}
            }
        }
        if waiting {
            changes.retain(|c| c.2);
        }
        if changes.is_empty() {
            return;
        }
        for (id, w, _) in &changes {
            if let Some(d) = map.devices.get_mut(id) {
                d.weight = *w;
            }
        }
        map.recompute();
        let list: Vec<String> = changes
            .iter()
            .map(|(id, w, _)| format!("{id}: {w:.4}"))
            .collect();
        eprintln!(
            "hyperstor-meta: device weights from their capacity in TiB (D158), map epoch {}: {}",
            map.epoch,
            list.join(", ")
        );
    }

    fn not_leader(&self) -> String {
        match self.leader_hint().as_str() {
            "" => NO_LEADER.into(),
            l => format!("this map service member isn't the leader; the leader is {l}"),
        }
    }

    /// Adds a storage host with one device per address in `addrs`, down
    /// until its first heartbeat, so nothing is placed on it before it
    /// runs. A host whose addresses are already a node's (installed again)
    /// gets that node back. Returns the node number.
    pub fn add_node(&self, rack: u32, addrs: &[SocketAddr]) -> Result<u32, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if addrs.is_empty() || addrs.len() > 64 {
            return Err("a storage host needs 1 to 64 addresses".into());
        }
        let mut map = self.map.borrow_mut();
        let mut owners: Vec<u32> = addrs
            .iter()
            .filter_map(|a| map.devices.values().find(|d| d.addr == *a).map(|d| d.node))
            .collect();
        owners.dedup();
        match owners.as_slice() {
            [] => {}
            // Installed again: the node's addresses, in order, then any
            // new ones, which are appended as its next devices (D167).
            [n] if {
                let mut have: Vec<(u32, SocketAddr)> = map
                    .devices
                    .values()
                    .filter(|d| d.node == *n)
                    .map(|d| (d.shard, d.addr))
                    .collect();
                have.sort();
                have.len() <= addrs.len()
                    && have
                        .iter()
                        .map(|h| h.1)
                        .eq(addrs[..have.len()].iter().copied())
            } =>
            {
                let n = *n;
                let known = map.devices.values().filter(|d| d.node == n).count();
                if known < addrs.len() {
                    let class = map
                        .devices
                        .values()
                        .find(|d| d.node == n)
                        .map_or_else(|| "nvme".to_string(), |d| d.class.clone());
                    for a in &addrs[known..] {
                        map.add_device(n, *a, &class)
                            .ok_or("the node has 1000 devices")?;
                    }
                    map.recompute();
                }
                return Ok(n);
            }
            _ => {
                return Err(format!(
                    "addresses already in use by node(s) {owners:?} with other addresses"
                ));
            }
        }
        let id = map.next_node_id();
        // Weight 0 until each device reports its capacity (D158), so
        // nothing is placed by a guess.
        for d in map.add_node(id, addrs, rack) {
            if let Some(d) = map.devices.get_mut(&d) {
                d.weight = 0.0;
            }
        }
        if let Some(n) = map.nodes.get_mut(&id) {
            n.up = false;
        }
        map.grow_meta_pool();
        map.recompute();
        Ok(id)
    }

    /// Appends a device at `addr` to `node` (24-pools-and-devices.md
    /// §27.2.1, D167), at weight 0 until it reports its capacity (D158).
    /// `class` defaults to that of the node's other devices. Returns the
    /// device's id and the working map's epoch.
    pub fn add_device(
        &self,
        node: u32,
        addr: SocketAddr,
        class: Option<&str>,
    ) -> Result<(u32, u64), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if let Some(c) = class.filter(|c| !valid_class(c)) {
            return Err(format!(
                "a class is 1 to 32 lowercase letters, digits and dashes, not {c:?}"
            ));
        }
        let mut map = self.map.borrow_mut();
        if !map.nodes.contains_key(&node) {
            return Err(format!("no node {node}"));
        }
        if let Some(d) = map.devices.values().find(|d| d.addr == addr) {
            return Err(format!("{addr} is already device {}'s address", d.id));
        }
        let fixed = class.is_some();
        let class = class.map(str::to_string).unwrap_or_else(|| {
            map.devices
                .values()
                .find(|d| d.node == node)
                .map_or_else(|| "nvme".to_string(), |d| d.class.clone())
        });
        let id = map
            .add_device(node, addr, &class)
            .ok_or_else(|| format!("node {node} has 1000 devices"))?;
        // A class given is the operator's; otherwise the device takes its
        // kind once it reports it (D178).
        if fixed {
            map.fixed_classes.insert(id);
        }
        map.recompute();
        Ok((id, map.epoch))
    }

    /// Sets a device's class as an operator chose it, or (`None`) lets it
    /// follow the device's kind again (24-pools-and-devices.md §27.2.4,
    /// D178). Returns the working map's epoch and the class now.
    pub fn set_device_class(
        &self,
        device: u32,
        class: Option<&str>,
    ) -> Result<(u64, String), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if let Some(c) = class.filter(|c| !valid_class(c)) {
            return Err(format!(
                "a class is 1 to 32 lowercase letters, digits and dashes, not {c:?}"
            ));
        }
        self.apply_kinds();
        let mut map = self.map.borrow_mut();
        if map.set_class(device, class)? {
            map.recompute();
        }
        let now = map.devices[&device].class.clone();
        Ok((map.epoch, now))
    }

    /// Asks for devices to be converted to v0.0.8's shard format (D274):
    /// every device with `all`. Each must have reported its format, which
    /// only nodes of v0.0.8 or later do: a map that asks is format 20,
    /// which older nodes can't read. Returns the working map's epoch, the
    /// devices now asked (each node converts its own at its next start)
    /// and those already in the new format.
    pub fn upgrade_devices(&self, devices: &[u32], all: bool) -> Result<Upgraded, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        let which: Vec<u32> = if all {
            map.devices.keys().copied().collect()
        } else {
            devices.to_vec()
        };
        if which.is_empty() {
            return Err("no devices".into());
        }
        let formats = self.formats.borrow();
        let mut asked = Vec::new();
        let mut done = Vec::new();
        for &d in &which {
            if !map.devices.contains_key(&d) {
                return Err(format!("no device {d}"));
            }
            match formats.get(&d) {
                None => {
                    return Err(format!(
                        "device {d} hasn't reported its format: its node runs a build before \
                         v0.0.8, is down, or hasn't reported yet (every 5 s)"
                    ));
                }
                Some(&f) if f >= 2 => done.push(d),
                Some(_) => asked.push(d),
            }
        }
        let before = map.upgrades.len();
        map.upgrades.extend(asked.iter().copied());
        if map.upgrades.len() != before {
            map.epoch += 1;
        }
        Ok((map.epoch, asked, done))
    }

    /// Asks devices to convert to the on-device index at their node's next
    /// start (HS22 X4c, D445): as [`Meta::upgrade_devices`], devices
    /// that report format 6 (the index's final layout, D452) are done
    /// already.
    pub fn upgrade_devices_to_tree(&self, devices: &[u32], all: bool) -> Result<Upgraded, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        let which: Vec<u32> = if all {
            map.devices.keys().copied().collect()
        } else {
            devices.to_vec()
        };
        if which.is_empty() {
            return Err("no devices".into());
        }
        let formats = self.formats.borrow();
        let (mut asked, mut done) = (Vec::new(), Vec::new());
        for &d in &which {
            if !map.devices.contains_key(&d) {
                return Err(format!("no device {d}"));
            }
            match formats.get(&d) {
                None => {
                    return Err(format!(
                        "device {d} hasn't reported its format: its node runs an older build, \
                         is down, or hasn't reported yet (every 5 s)"
                    ));
                }
                Some(&f) if f >= INDEX_FORMAT => done.push(d),
                Some(_) => asked.push(d),
            }
        }
        let before = map.tree_upgrades.len();
        map.tree_upgrades.extend(asked.iter().copied());
        if map.tree_upgrades.len() != before {
            map.epoch += 1;
        }
        Ok((map.epoch, asked, done))
    }

    /// The shard format each device last reported to this leader (D274).
    pub fn device_formats(&self) -> BTreeMap<u32, u8> {
        self.formats.borrow().clone()
    }

    /// Replaces a device's endpoints (D215). Returns the working map's
    /// epoch.
    pub fn set_endpoints(
        &self,
        device: u32,
        endpoints: Vec<(String, SocketAddr)>,
    ) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        map.set_endpoints(device, endpoints)?;
        Ok(map.epoch)
    }

    /// Adds or changes network `name`, or (`None`) removes it (D284).
    /// Returns the working map's epoch.
    pub fn set_network(
        &self,
        name: &str,
        def: Option<hyperstor_map::NetworkDef>,
    ) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        map.set_network(name, def)?;
        Ok(map.epoch)
    }

    /// [`Meta::set_network`] as `SetNetwork` asks it: `def`'s transports
    /// and service level are `carriage`'s, or the network's own where it
    /// names none. One that would list `ib` or `roce`, and doesn't yet,
    /// is refused until every storage node that is up reads such a map
    /// (D582): an older node drops a map it can't decode and keeps the
    /// one it has. Clients aren't asked.
    pub async fn change_network(
        &self,
        name: &str,
        def: Option<hyperstor_map::NetworkDef>,
        carriage: &Carriage,
    ) -> Result<u64, String> {
        let Some(def) = def else {
            return self.set_network(name, None);
        };
        // What the network becomes, and the first version that reads it
        // if it lists a transport it doesn't have now.
        let becomes = || {
            let map = self.map.borrow();
            let was = map.networks.get(name);
            let new = carriage.onto(def.clone(), was)?;
            let had = was.map_or(hyperstor_map::Transports::TCP, |w| w.transports);
            let needs = if new.transports.roce() && !had.roce() {
                Some(("roce", hyperstor_proto::PATH_MTU_VERSION))
            } else if new.transports.ib() && !had.ib() {
                Some(("ib", hyperstor_proto::BULK_VERSION))
            } else {
                None
            };
            Ok::<_, String>((new, needs))
        };
        if !self.leads() {
            return Err(self.not_leader());
        }
        let (mut new, needs) = becomes()?;
        if let Some((transport, version)) = needs {
            self.nodes_speak(version, Duration::from_secs(5))
                .await
                .map_err(|why| format!("{NOT_CARRIED}{name} doesn't list {transport}: {why}"))?;
            // The network may have changed while the nodes were asked.
            let (now, still) = becomes()?;
            if still.is_some_and(|s| s != (transport, version)) {
                return Err(format!("network {name} changed meanwhile: try again"));
            }
            new = now;
        }
        self.set_network(name, Some(new))
    }

    /// Sets port `NODE/NETDEV`'s role, or with `None` returns it to the
    /// default (D237). Returns the working map's epoch.
    pub fn set_port_role(
        &self,
        port: &str,
        role: Option<hyperstor_map::PortRole>,
    ) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        map.set_port_role(port, role)?;
        Ok(map.epoch)
    }

    /// Sets a port's lending, or the cluster's (D209). Returns the working
    /// map's epoch.
    pub fn set_lending(
        &self,
        port: Option<&str>,
        lending: Option<hyperstor_map::Lending>,
    ) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        map.set_lending(port, lending)?;
        Ok(map.epoch)
    }

    /// Claims port `NODE/NETDEV` for `holder` for `ttl` (D205), or with
    /// `exclusive` `None` renews its claim, keeping its mode. Returns the
    /// expiry (Unix ms), the mode and the working map's epoch.
    pub fn claim_port(
        &self,
        port: &str,
        holder: &str,
        exclusive: Option<bool>,
        ttl: Duration,
    ) -> Result<(u64, bool, u64), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let mut map = self.map.borrow_mut();
        let exclusive = match exclusive {
            Some(e) => e,
            None => match map.claims.get(port) {
                Some(c) if c.holder == holder && c.expires_ms > now => c.exclusive,
                _ => return Err(format!("{holder} has no claim on port {port}")),
            },
        };
        let expires = now + ttl.as_millis() as u64;
        map.claim_port(port, holder, exclusive, expires, now)?;
        Ok((expires, exclusive, map.epoch))
    }

    /// Ends a claim on port `port`: `holder`'s, or with `any` whoever's.
    /// Returns the working map's epoch.
    pub fn release_claim(&self, port: &str, holder: &str, any: bool) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        map.release_claim(port, holder, any)?;
        Ok(map.epoch)
    }

    /// Deletes pool `pool` (24-pools-and-devices.md §27.3.4; D176, D181):
    /// it leaves the map at once, its id kept so none is given again, and
    /// each device deletes what it holds of it. The caller checks first
    /// that it holds no volume, snapshot or trash. Refused for `.meta`.
    /// Returns the working map's epoch.
    pub fn delete_pool(&self, pool: u32) -> Result<u64, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if pool == META_POOL {
            return Err(".meta holds every volume's header; it can't be deleted".into());
        }
        let mut map = self.map.borrow_mut();
        if !map.delete_pool(pool) {
            return Err(format!("no pool {pool}"));
        }
        Ok(map.epoch)
    }

    /// Sets a pool's class set (D164): [`Meta::set_pool`] with only the
    /// classes.
    pub fn set_pool_classes(
        &self,
        pool: u32,
        classes: Vec<String>,
        force: bool,
    ) -> Result<(u64, bool), String> {
        let change = PoolChange {
            classes: Some(classes),
            ..Default::default()
        };
        self.set_pool(pool, change, force)
    }

    /// Changes a pool (24-pools-and-devices.md §27.3.2, §27.4; D164,
    /// D172): its class set, name or failure domain. Refused for `.meta`,
    /// whose devices follow the flash classes. The pool's devices under
    /// the new set and domain must span as many failure domains as its
    /// copies, and hold hard disks and flash both only when `force` or a
    /// cache pool; a name is checked as `create_pool` checks it. Returns
    /// the working map's epoch and whether the devices mix kinds.
    pub fn set_pool(
        &self,
        pool: u32,
        change: PoolChange,
        force: bool,
    ) -> Result<(u64, bool), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if pool == META_POOL {
            return Err(".meta places on every flash device; it can't be changed".into());
        }
        let PoolChange {
            classes,
            name,
            domain,
            pg_count,
            autoscale,
            cache_grace,
            capabilities,
            dedup,
        } = change;
        if classes.is_none()
            && name.is_none()
            && domain.is_none()
            && pg_count.is_none()
            && autoscale.is_none()
            && cache_grace.is_none()
            && capabilities.is_none()
            && dedup.is_none()
        {
            return Err(
                "nothing to change: give classes, a name, a domain, a PG count, autoscale, a cache grace, capabilities or dedup"
                    .into(),
            );
        }
        let mut map = self.map.borrow_mut();
        let Some(info) = map.pools.get(&pool).cloned() else {
            return Err(format!("no pool {pool}"));
        };
        check_cache_grace(info.kind, cache_grace)?;
        let mut wanted = info.clone();
        if let Some(a) = autoscale {
            wanted.autoscale = a;
        }
        if let Some(g) = cache_grace {
            wanted.cache_grace = g;
        }
        if let Some(c) = capabilities {
            wanted.capabilities = c;
        }
        if let Some(change) = dedup {
            let given = matches!(change, DedupChange::Off { rate_mib: Some(_) });
            let (d, mut off_rate) = change.apply(info.dedup, info.dedup_off_rate)?;
            if d.is_some() && info.dedup.is_none() {
                self.check_dedup(&map, pool, info.kind)?;
            }
            // The rate kept with dedup off travels in format 34 (D570),
            // which only nodes of SWEEP_RATE_VERSION read: given, it waits
            // for them; kept on turning dedup off, it is dropped until
            // then, as before.
            if off_rate.is_some() && off_rate != info.dedup_off_rate {
                drop(map);
                let read = self.nodes_read(hyperstor_proto::SWEEP_RATE_VERSION);
                map = self.map.borrow_mut();
                if let Err(why) = read {
                    if given {
                        return Err(format!("a rate with dedup off: {why}"));
                    }
                    off_rate = None;
                }
            }
            wanted.dedup = d;
            wanted.dedup_off_rate = off_rate;
        }
        if let Some(mut classes) = classes {
            classes.sort();
            classes.dedup();
            wanted.classes = classes;
        }
        if let Some(domain) = domain {
            wanted.domain = domain;
        }
        if let Some(name) = name {
            check_pool_name(&name)?;
            if map.pools.values().any(|p| p.id != pool && p.name == name) {
                return Err(format!("a pool is already named {name}"));
            }
            wanted.name = name;
        }
        if let Some(n) = pg_count {
            if info.split.is_some() {
                return Err(format!(
                    "pool {pool} is splitting to {} PGs already",
                    info.pg_count * 2
                ));
            }
            if n != info.pg_count * 2 {
                return Err(format!(
                    "pool {pool} has {} PGs: a split doubles them, to {}",
                    info.pg_count,
                    info.pg_count * 2
                ));
            }
        }
        let mixed = check_class_set(&map, &wanted, force)?;
        if wanted != info {
            map.pools.insert(pool, wanted);
            map.recompute();
        }
        if pg_count.is_some() {
            map.start_split(pool)?;
            drop(map);
            self.advance_splits();
            return Ok((self.map.borrow().epoch, mixed));
        }
        Ok((map.epoch, mixed))
    }

    /// Whether dedup may be turned on in `pool` (34-dedup.md §37.10.7):
    /// replicated pools first (D506), and every device holding its PGs of
    /// the on-device index's final layout (format 6 or 7), which its node
    /// then lets hold references (format 7).
    fn check_dedup(&self, map: &ClusterMap, pool: u32, kind: PoolKind) -> Result<(), String> {
        if kind != PoolKind::Replicated {
            return Err("dedup is for replicated pools (D506)".into());
        }
        let formats = self.formats.borrow();
        let mut devices: BTreeSet<u32> = BTreeSet::new();
        for ((p, _), info) in &map.pgs {
            if *p == pool {
                devices.extend(info.up.iter().chain(&info.acting).copied());
            }
        }
        devices.remove(&NO_DEVICE);
        let short: Vec<String> = devices
            .iter()
            .filter(|d| formats.get(d).is_none_or(|f| *f < INDEX_FORMAT))
            .map(|d| match formats.get(d) {
                Some(f) => format!("device {d} (format {f})"),
                None => format!("device {d} (format not reported)"),
            })
            .collect();
        if !short.is_empty() {
            return Err(format!(
                "dedup needs the on-device index (format 6) on every device of the pool: convert {} first (hsctl device upgrade --index tree)",
                short.join(", ")
            ));
        }
        Ok(())
    }

    /// Sets a replicated pool's copies and the copies a write needs
    /// (24-pools-and-devices.md §27.3.5, D287); with `dry_run` changes
    /// nothing. More copies add a member to each PG, which backfills;
    /// fewer drop each PG's last-ranked members at once. Refused for
    /// `.meta`, cache and EC pools, for `min` outside 1 to `size`, when the
    /// pool's devices span fewer failure domains than `size`, for a `min`
    /// above the live copies a PG acts with now, and when a device taking
    /// copies would pass `backfillfull` (D182), by the primaries' PG usage
    /// (D155) and the devices' space reports.
    pub fn set_pool_copies(
        &self,
        pool: u32,
        size: u8,
        min: u8,
        dry_run: bool,
    ) -> Result<Copies, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if pool == META_POOL {
            return Err(
                ".meta's copies follow the hosts (grow_meta_pool); they can't be set".into(),
            );
        }
        if min == 0 || min > size {
            return Err(format!("min {min} must be 1 to the copies, {size}"));
        }
        let mut map = self.map.borrow_mut();
        let Some(info) = map.pools.get(&pool).cloned() else {
            return Err(format!("no pool {pool}"));
        };
        if info.kind != PoolKind::Replicated {
            return Err(format!(
                "pool {pool} isn't replicated: a cache pool's copies and an EC pool's layout are fixed"
            ));
        }
        let mut wanted = info.clone();
        wanted.size = size;
        wanted.min_size = min;
        let span = domains(&map, &wanted);
        if span < size as usize {
            return Err(format!(
                "pool {pool}'s devices span {span} failure domain(s); it can't keep {size} copies"
            ));
        }
        if min > info.min_size
            && let Some((k, live)) = map
                .pgs
                .range((pool, 0)..=(pool, u32::MAX))
                .map(|(k, p)| (k, p.acting.iter().filter(|d| map.live(**d)).count()))
                .find(|&(_, live)| live < min as usize)
        {
            return Err(format!(
                "PG {}.{} acts with {live} live copies: min {min} would stop its writes; raise the copies and wait for the pool to be clean first",
                k.0, k.1
            ));
        }
        let mut after = map.clone();
        after.pools.insert(pool, wanted.clone());
        after.recompute();
        after.drop_extra_copies(pool);
        let mut moves = Vec::new();
        let mut gains: BTreeMap<u32, u64> = BTreeMap::new();
        let usage = self.usage.borrow();
        for (k, was) in map.pgs.range((pool, 0)..=(pool, u32::MAX)) {
            let Some(now) = after.pgs.get(k) else {
                continue;
            };
            if now.up != was.acting {
                moves.push(PgMove {
                    pool: k.0,
                    pg: k.1,
                    before: was.acting.clone(),
                    after: now.up.clone(),
                });
            }
            let bytes = usage.get(k).map_or(0, |&(_, b)| b);
            for d in now.up.iter().filter(|d| !was.acting.contains(d)) {
                *gains.entry(*d).or_default() += bytes;
            }
        }
        drop(usage);
        let reports = self.space.borrow();
        let mut space = Vec::new();
        let limit = map.full_ratios.backfillfull;
        for (&d, &gain) in &gains {
            let Some(&(total, free)) = reports.get(&d) else {
                continue;
            };
            let used = total.saturating_sub(free) + gain;
            if used > FullRatios::limit(total, limit) {
                return Err(format!(
                    "device {d} would be {:.0}% full with pool {pool}'s new copies, past backfillfull {:.1}%",
                    used as f64 * 100.0 / total.max(1) as f64,
                    limit as f64 / 10.0
                ));
            }
            space.push((d, used, total));
        }
        drop(reports);
        if !dry_run && wanted != info {
            *map = after;
        }
        Ok(Copies {
            moves,
            space,
            epoch: map.epoch,
        })
    }

    /// Makes a pool (24-pools-and-devices.md §27.3.1; D163, D171): its
    /// classes are required, checked as `SetPool` checks them; its id is
    /// the next one no pool has had. Returns the id, its PG count and the
    /// working map's epoch, and whether its classes mix hard disks and
    /// flash (forced).
    pub fn create_pool(&self, new: NewPool) -> Result<(u32, u32, u64, bool), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let NewPool {
            name,
            kind,
            size,
            min_size,
            pg_count,
            chunk_size,
            domain,
            mut classes,
            force,
            autoscale,
            cache_grace,
        } = new;
        check_cache_grace(kind, cache_grace)?;
        classes.sort();
        classes.dedup();
        if classes.is_empty() {
            return Err("a new pool names its device classes (D171)".into());
        }
        check_pool_name(&name)?;
        if size == 0 || min_size == 0 || min_size > size {
            return Err(format!(
                "copies {size}, min {min_size}: min is 1 to the copies"
            ));
        }
        if chunk_size == 0 || chunk_size % 4096 != 0 {
            return Err(format!(
                "a chunk is a multiple of 4096 bytes, not {chunk_size}"
            ));
        }
        if let Some(n) = pg_count.filter(|n| !n.is_power_of_two()) {
            return Err(format!("a PG count is a power of two, not {n}"));
        }
        let mut map = self.map.borrow_mut();
        if map.pools.values().any(|p| p.name == name) {
            return Err(format!("a pool is already named {name}"));
        }
        let id = map.next_pool_id();
        let mut info = PoolInfo {
            id,
            name,
            kind,
            size,
            min_size,
            pg_count: 0,
            domain,
            chunk_size,
            classes,
            added: BTreeSet::new(),
            removed: BTreeSet::new(),
            placement: 0,
            split: None,
            autoscale,
            cache_grace: cache_grace.unwrap_or(CACHE_GRACE_SECS),
            scrub: ScrubSettings::default(),
            capabilities: false,
            dedup: None,
            dedup_off_rate: None,
        };
        let eligible = map
            .devices
            .values()
            .filter(|d| d.up_in && info.uses(d))
            .count();
        let mixed = check_class_set(&map, &info, force)?;
        info.pg_count = pg_count.unwrap_or_else(|| default_pg_count(eligible, size));
        info.placement = info.pg_count;
        let pgs = info.pg_count;
        map.add_pool(info);
        map.recompute();
        Ok((id, pgs, map.epoch, mixed))
    }

    /// Adds `device` to pool `pool`, or (`member` false) removes it
    /// (24-pools-and-devices.md §27.4; D180): a device of the pool's
    /// classes that was removed is taken back, one outside them added; a
    /// device added is dropped, one of its classes removed. Checked as
    /// `SetPool` checks a class set; `.meta` is refused. Returns the
    /// working map's epoch and whether the pool's devices mix hard disks
    /// and flash (forced).
    pub fn set_pool_device(
        &self,
        pool: u32,
        device: u32,
        member: bool,
        force: bool,
    ) -> Result<(u64, bool), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        if pool == META_POOL {
            return Err(".meta places on every flash device; its devices can't be set".into());
        }
        let mut map = self.map.borrow_mut();
        let Some(info) = map.pools.get(&pool).cloned() else {
            return Err(format!("no pool {pool}"));
        };
        let Some(d) = map.devices.get(&device).cloned() else {
            return Err(format!("no device {device}"));
        };
        let mut wanted = info.clone();
        let of_classes = wanted.classes.is_empty() || wanted.classes.contains(&d.class);
        if member {
            wanted.removed.remove(&device);
            if !of_classes {
                wanted.added.insert(device);
            }
        } else {
            wanted.added.remove(&device);
            if of_classes {
                wanted.removed.insert(device);
            }
        }
        let mixed = check_class_set(&map, &wanted, force)?;
        if wanted != info {
            map.pools.insert(pool, wanted);
            map.recompute();
        }
        Ok((map.epoch, mixed))
    }

    /// Puts the kinds devices reported into the map once every device of
    /// a node that is up has reported one (D178): until then a node from
    /// before kinds may still be running, and couldn't read the map.
    fn apply_kinds(&self) {
        let reports = self.kind_reports.borrow();
        let mut map = self.map.borrow_mut();
        let waiting = map.devices.values().any(|d| {
            map.nodes.get(&d.node).is_some_and(|n| n.up)
                && !map.kinds.contains_key(&d.id)
                && !reports.contains_key(&d.id)
        });
        if waiting || reports.is_empty() {
            return;
        }
        let mut changed = false;
        for (&d, &k) in reports.iter() {
            changed |= map.set_kind(d, k);
        }
        if changed {
            map.recompute();
        }
    }

    /// Takes every device of `node` out of placement, as `set_device_in`
    /// does for one, and returns the PGs that move; with `dry_run` changes
    /// nothing and returns what would.
    pub fn drain(&self, node: u32, dry_run: bool) -> Result<Vec<PgMove>, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        if !map.nodes.contains_key(&node) {
            return Err(format!("no node {node}"));
        }
        let mut after = map.clone();
        let mut changed = false;
        for d in after.devices.values_mut().filter(|d| d.node == node) {
            changed |= d.up_in;
            d.up_in = false;
        }
        if changed {
            after.recompute();
        }
        let moves = map
            .pgs
            .iter()
            .filter_map(|(k, before)| {
                let a = &after.pgs.get(k)?.up;
                (*a != before.acting).then(|| PgMove {
                    pool: k.0,
                    pg: k.1,
                    before: before.acting.clone(),
                    after: a.clone(),
                })
            })
            .collect();
        if !dry_run && changed {
            *map = after;
        }
        Ok(moves)
    }

    /// [`Admin::PgObjects`]: asks each acting member of `pool`.`pg`, at the
    /// published map, for its digests (`Digests`, deep if asked) and the
    /// blocks it holds (`Holds`). A light look waits at most a minute for
    /// each; a deep one as long as reading the PG takes, up to an hour.
    pub async fn pg_objects(
        self: &Rc<Self>,
        pool: u32,
        pg: u32,
        deep: bool,
    ) -> Result<PgCopies, String> {
        use hyperstor_proto::{Msg, Target, decode_digests, decode_holds};
        let published = self.published.borrow().clone();
        match published.pools.get(&pool) {
            None => return Err(format!("no pool {pool}")),
            Some(p) if p.kind == PoolKind::Cache => {
                return Err(format!(
                    "pool {pool} is a cache pool: its copies aren't compared"
                ));
            }
            Some(_) => {}
        }
        let Some(info) = published.pg(pool, pg).cloned() else {
            return Err(format!("no PG {pool}.{pg}"));
        };
        let to = Target {
            pool,
            pg,
            map_epoch: published.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        let wait = Duration::from_secs(if deep { 3600 } else { 60 });
        let mut members = Vec::new();
        for d in &info.acting {
            let asked = async {
                let addr = published
                    .device_addr(*d)
                    .ok_or_else(|| format!("device {d} has no address"))?;
                let c = self.conn(addr).await.map_err(|e| e.to_string())?;
                let digests = match c.call(&Msg::Digests { to, deep }, &[]).await {
                    Ok((Msg::DigestsOk, p)) => decode_digests(&p).map_err(|e| e.to_string())?,
                    Ok((Msg::Error { code, detail, .. }, _)) => {
                        return Err(format!("{code:?}: {detail}"));
                    }
                    Ok((m, _)) => return Err(format!("answered {m:?}")),
                    Err(e) => return Err(e.to_string()),
                };
                // A node from before #535 refuses the map service's Holds.
                let blocks = match c.call(&Msg::Holds { to }, &[]).await {
                    Ok((Msg::HoldsOk, p)) => decode_holds(&p)
                        .ok()
                        .map(|h| h.into_iter().map(|(k, h)| (k, h.blocks)).collect()),
                    _ => None,
                };
                Ok(MemberHolds { digests, blocks })
            };
            let r = hyperstor_reactor::time::timeout(wait, asked)
                .await
                .unwrap_or_else(|_| Err(format!("no answer in {} s", wait.as_secs())));
            members.push((*d, r));
        }
        Ok(PgCopies {
            epoch: published.epoch,
            members,
        })
    }

    /// [`Admin::PromotePgs`]: for each PG whose copies are lost, asks each
    /// live member of its `up` what it holds (`Digests`, as backfill
    /// does), chooses one ([`choose_promoted`]) and, unless `dry_run`,
    /// makes it the PG's only acting member ([`ClusterMap::promote`]).
    /// Refused as a whole for a pool that isn't replicated and for a PG
    /// named that hasn't lost its copies; a PG the published map doesn't
    /// show as the working map does yet is refused alone.
    pub async fn promote_pgs(
        self: &Rc<Self>,
        pool: u32,
        pgs: Vec<u32>,
        device: Option<u32>,
        dry_run: bool,
    ) -> Result<Vec<Promotion>, String> {
        use hyperstor_proto::{Msg, Target, decode_digests};
        if !self.leads() {
            return Err(self.not_leader());
        }
        let map = self.map.borrow().clone();
        match map.pools.get(&pool) {
            None => return Err(format!("no pool {pool}")),
            Some(p) if p.kind != PoolKind::Replicated => {
                return Err(format!(
                    "pool {pool} isn't replicated: only a replicated pool's PGs are promoted"
                ));
            }
            Some(_) => {}
        }
        let pgs: Vec<u32> = if pgs.is_empty() {
            map.pools[&pool]
                .pgs()
                .filter(|pg| map.copies_lost(pool, *pg))
                .collect()
        } else {
            for pg in &pgs {
                if !map.copies_lost(pool, *pg) {
                    return Err(format!(
                        "PG {pool}.{pg} hasn't lost its copies: a live acting member serves it, or it has none"
                    ));
                }
            }
            pgs
        };
        let published = self.published.borrow().clone();
        let mut out = Vec::new();
        for pg in pgs {
            let info = map.pgs[&(pool, pg)].clone();
            let candidates = map.promotable(pool, pg);
            if published.pg(pool, pg) != Some(&info) {
                out.push(Promotion {
                    pg,
                    candidates: candidates.iter().map(|d| (*d, None)).collect(),
                    differ: 0,
                    device: Err("the map is changing; try again".into()),
                });
                continue;
            }
            let to = Target {
                pool,
                pg,
                map_epoch: published.epoch,
                pg_epoch: info.epoch,
                lease: 0,
            };
            let mut held = Vec::new();
            for d in &candidates {
                let asked = async {
                    let c = self.conn(published.device_addr(*d)?).await.ok()?;
                    match c.call(&Msg::Digests { to, deep: false }, &[]).await {
                        Ok((Msg::DigestsOk, p)) => decode_digests(&p).ok(),
                        _ => None,
                    }
                };
                let h = hyperstor_reactor::time::timeout(Duration::from_secs(60), asked)
                    .await
                    .ok()
                    .flatten();
                held.push((*d, h));
            }
            let (differ, chosen) = choose_promoted(&held, device);
            let chosen = match chosen {
                Ok(d) if !dry_run => self
                    .map
                    .borrow_mut()
                    .promote(pool, pg, info.epoch, d)
                    .map(|()| {
                        eprintln!(
                            "hyperstor-meta: PG {pool}.{pg} promoted to device {d}, its lost copies {:?} given up (D359)",
                            info.acting
                        );
                        d
                    }),
                r => r,
            };
            out.push(Promotion {
                pg,
                candidates: held
                    .iter()
                    .map(|(d, h)| (*d, h.as_ref().map(Vec::len)))
                    .collect(),
                differ,
                device: chosen,
            });
        }
        Ok(out)
    }

    /// Takes `device` out so its PGs move off it, to remove it
    /// (24-pools-and-devices.md §27.2.5, D175); with `dry_run` changes
    /// nothing. Refused when a pool using it would keep fewer copies than
    /// its `min`, or (unless `force`) fewer than its `size`, for want of
    /// failure domains, and when a device that takes its data would pass
    /// the map's `full` ratio (D27), by the primaries' PG usage (D155) and
    /// the devices' space reports.
    pub fn remove_device(
        &self,
        device: u32,
        force: bool,
        dry_run: bool,
    ) -> Result<Removal, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        let Some(dev) = map.devices.get(&device).cloned() else {
            return Err(format!("no device {device}"));
        };
        let mut after = map.clone();
        if after.set_in(device, false) == Some(true) {
            after.recompute();
        }
        let mut short = Vec::new();
        for p in map.pools.values().filter(|p| p.uses(&dev)) {
            let (before, left) = (domains(&map, p), domains(&after, p));
            if left >= before || left >= p.size as usize {
                continue;
            }
            if left < p.min_size as usize {
                return Err(format!(
                    "without device {device}, pool {} would keep {left} copies, fewer than its min of {}",
                    p.id, p.min_size
                ));
            }
            if !force {
                return Err(format!(
                    "without device {device}, pool {} would keep {left} of its {} copies; --force allows it",
                    p.id, p.size
                ));
            }
            short.push((p.id, left as u32, p.size));
        }
        let mut moves = Vec::new();
        let mut gains: BTreeMap<u32, u64> = BTreeMap::new();
        let usage = self.usage.borrow();
        for (k, was) in &map.pgs {
            let Some(now) = after.pgs.get(k) else {
                continue;
            };
            if now.up != was.acting {
                moves.push(PgMove {
                    pool: k.0,
                    pg: k.1,
                    before: was.acting.clone(),
                    after: now.up.clone(),
                });
            }
            // A copy's bytes: an EC shard holds 1/k of them.
            let bytes = usage
                .get(k)
                .map_or(0, |&(_, b)| match map.pools[&k.0].kind {
                    PoolKind::Ec { k, .. } => b / k.max(1) as u64,
                    _ => b,
                });
            for d in now.up.iter().filter(|d| !was.acting.contains(d)) {
                *gains.entry(*d).or_default() += bytes;
            }
        }
        drop(usage);
        let reports = self.space.borrow();
        let mut space = Vec::new();
        let full = map.full_ratios.full;
        for (&d, &gain) in &gains {
            let Some(&(total, free)) = reports.get(&d) else {
                continue;
            };
            let used = total.saturating_sub(free) + gain;
            if used > FullRatios::limit(total, full) {
                return Err(format!(
                    "device {d} would be {:.0}% full with device {device}'s data, past {:.1}%: it has nowhere to go",
                    used as f64 * 100.0 / total.max(1) as f64,
                    full as f64 / 10.0
                ));
            }
            space.push((d, used, total));
        }
        if !dry_run {
            if map.set_in(device, false) == Some(true) {
                map.recompute();
            }
            map.release(device);
        }
        Ok(Removal {
            moves,
            short,
            space,
        })
    }

    /// Removes `device` from the map once it is out and no PG lists it in
    /// `up` or `acting`, and its node with it if it was the last; both ids
    /// are kept (D186). `None` if the map hasn't the device (removed
    /// already).
    pub fn finish_removal(&self, device: u32) -> Result<Option<(bool, u64)>, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        let mut map = self.map.borrow_mut();
        let Some(d) = map.devices.get(&device) else {
            return Ok(None);
        };
        if d.up_in {
            return Err(format!("device {device} was brought back in"));
        }
        if let Some((k, _)) = map
            .pgs
            .iter()
            .find(|(_, p)| p.up.contains(&device) || p.acting.contains(&device))
        {
            return Err(format!("PG {}.{} still lists device {device}", k.0, k.1));
        }
        let gone = map.remove_device(device).unwrap_or(false);
        self.space.borrow_mut().remove(&device);
        self.kind_reports.borrow_mut().remove(&device);
        self.formats.borrow_mut().remove(&device);
        Ok(Some((gone, map.epoch)))
    }

    /// Answers the cluster API's requests (`api`), which arrive from its
    /// own thread: the map service's state lives on this reactor.
    pub async fn admin(
        self: Rc<Self>,
        mut rx: hyperstor_reactor::chan::Receiver<Admin>,
        map_address: SocketAddr,
    ) {
        // The client for volume operations, connected on first use to this
        // member, which serves the map (and redirects the rest).
        // A new one each time this member gains or loses the lead (D125):
        // what still runs keeps the old one, which the next leader may
        // blocklist.
        type Cached = Rc<RefCell<Option<(u64, Rc<hyperstor_client::Client>)>>>;
        let client: Cached = Rc::default();
        let me = self.clone();
        let connect = move |client: Cached| {
            let generation = me.lead_gen.get();
            async move {
                if let Some((g, c)) = client.borrow().clone()
                    && g == generation
                {
                    return Ok(c);
                }
                let c = hyperstor_client::Client::connect(map_address, 0)
                    .await
                    .map_err(volume_fault)?;
                *client.borrow_mut() = Some((generation, c.clone()));
                Ok::<_, (VolumeFault, String)>(c)
            }
        };
        while let Some(req) = rx.recv().await {
            match req {
                Admin::Published(reply) => {
                    let now = Instant::now();
                    let heard = self
                        .beats
                        .borrow()
                        .iter()
                        .map(|(n, t)| (*n, now.duration_since(*t)))
                        .collect();
                    let _ = reply.send((
                        self.published.borrow().clone(),
                        heard,
                        self.inconsistent.borrow().clone(),
                        self.flapping(now),
                    ));
                }
                // A task of its own: it may wait on the leader.
                Admin::LeaderView(reply) => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.leader_view().await);
                    });
                }
                Admin::SetDeviceIn {
                    device,
                    up_in,
                    reply,
                } => {
                    self.reply_published(reply, self.set_device_in(device, up_in), |e| e);
                }
                Admin::SetDeviceWeight {
                    device,
                    weight,
                    reply,
                } => {
                    self.reply_published(reply, self.set_device_weight(device, weight), |e| e);
                }
                Admin::SetFullRatios {
                    nearfull,
                    backfillfull,
                    full,
                    reply,
                } => {
                    self.reply_published(
                        reply,
                        self.set_full_ratios(nearfull, backfillfull, full),
                        |e| e,
                    );
                }
                // In tasks: each waits for the store (D513).
                Admin::ListKvHolds { reply } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.kv_holds().await);
                    });
                }
                Admin::SetKvHold { name, ts, reply } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.set_kv_hold(name, ts).await);
                    });
                }
                Admin::ReleaseKvHold { name, reply } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.release_kv_hold(name).await);
                    });
                }
                // Each in a task of its own: a delete runs through every
                // chunk of the volume.
                Admin::ListVolumes { pool, trash, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            // What's in the trash is listed only if asked (D54).
                            Ok(c.list_volumes(pool)
                                .await
                                .map_err(volume_fault)?
                                .into_iter()
                                .filter(|v| trash || v.state != VolumeState::Trashed)
                                .collect())
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::CreateVolume {
                    pool,
                    size,
                    name,
                    id,
                    tenant,
                    project,
                    reply,
                } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            c.create_volume_in(pool, size, id, &name, tenant, project)
                                .await
                                .map_err(volume_fault)
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::ExpandVolume { id, size, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            c.expand_volume(id, size).await.map_err(volume_fault)
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::Lead(reply) => {
                    let (me, c) = (self.clone(), connect(client.clone()));
                    hyperstor_reactor::spawn(async move {
                        let lead = match me.lead(0) {
                            Lead::Leader { .. } => match c.await {
                                // Read after connecting: the lead may have
                                // changed meanwhile.
                                Ok(c) => me.lead(c.instance),
                                Err(_) => Lead::Follower,
                            },
                            l => l,
                        };
                        let _ = reply.send(lead);
                    });
                }
                Admin::Blocklist { ids, reply } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = match me.blocklist(ids).await {
                            hyperstor_proto::Msg::BlocklistOk { map_epoch } => Ok(map_epoch),
                            hyperstor_proto::Msg::Error { detail, .. } => Err(detail),
                            m => Err(format!("unexpected {m:?}")),
                        };
                        let _ = reply.send(r);
                    });
                }
                Admin::Uncommitted(reply) => {
                    let since = self.uncommitted.get().filter(|_| self.leads());
                    let _ = reply.send(since.map(|t| t.elapsed()));
                }
                Admin::Space(reply) => {
                    let _ = reply.send(self.space_view());
                }
                Admin::PgUsage { pool, since, reply } => {
                    let _ = reply.send(self.pool_usage(pool, since));
                }
                Admin::Perf(reply) => {
                    let _ = reply.send(if self.leads() {
                        Ok((
                            self.perf.borrow().clone(),
                            (*self.published.borrow()).clone(),
                        ))
                    } else {
                        Err(self.not_leader())
                    });
                }
                Admin::VolumesOf { keys, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let mut out = Vec::new();
                        if let Ok(c) = c.await {
                            for (lineage, branch) in keys {
                                if let Some(v) = volume_of(&c, lineage, branch).await {
                                    out.push(((lineage, branch), (v.id, v.name, v.pool)));
                                }
                            }
                        }
                        let _ = reply.send(out);
                    });
                }
                Admin::ScrubRecords(reply) => {
                    let _ = reply.send(self.scrub_records());
                }
                Admin::DedupSweeps(reply) => {
                    let _ = reply.send(self.dedup_sweeps());
                }
                Admin::DedupUndo {
                    pool,
                    rate_mib,
                    reply,
                } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.dedup_undo_round(pool, rate_mib).await);
                    });
                }
                Admin::DedupSweepNow { pool, reply } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.dedup_sweep_now(pool).await);
                    });
                }
                Admin::DedupSweepProgress {
                    pool,
                    sweep,
                    abandon,
                    reply,
                } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = me.dedup_sweep_progress(pool, sweep, abandon).await;
                        let _ = reply.send(r);
                    });
                }
                Admin::DedupFreesDue(reply) => {
                    let _ = reply.send(self.dedup_frees_due());
                }
                Admin::DedupFreeProgress {
                    pool,
                    sweep,
                    cancel,
                    reply,
                } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = me.dedup_free_progress(pool, sweep, cancel).await;
                        let _ = reply.send(r);
                    });
                }
                Admin::ScrubNow {
                    pool,
                    pgs,
                    deep,
                    since,
                    cancel,
                    reply,
                } => {
                    let _ = reply.send(self.clone().scrub_now(pool, pgs, deep, since, cancel));
                }
                Admin::Leads(reply) => {
                    let _ = reply.send(if self.leads() {
                        Ok(())
                    } else {
                        Err(self.not_leader())
                    });
                }
                Admin::AddNode { rack, addrs, reply } => {
                    self.reply_published(reply, self.add_node(rack, &addrs), |e| e);
                }
                Admin::SetPoolDevice {
                    pool,
                    device,
                    member,
                    force,
                    reply,
                } => {
                    self.reply_published(
                        reply,
                        self.set_pool_device(pool, device, member, force),
                        |e| e,
                    );
                }
                Admin::DeletePool { pool, reply } => {
                    self.reply_published(reply, self.delete_pool(pool), |e| e);
                }
                // A task of its own: it asks the members what they hold.
                Admin::PromotePgs {
                    pool,
                    pgs,
                    device,
                    dry_run,
                    reply,
                } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = me.promote_pgs(pool, pgs, device, dry_run).await;
                        let r = match r {
                            Ok(p) => {
                                let epoch = me.map.borrow().epoch;
                                match me.published_by(epoch).await {
                                    Ok(()) => Ok((epoch, p)),
                                    Err(e) => Err(e),
                                }
                            }
                            Err(e) => Err(e),
                        };
                        let _ = reply.send(r);
                    });
                }
                // A task of its own: a deep look reads the whole PG.
                Admin::PgObjects {
                    pool,
                    pg,
                    deep,
                    reply,
                } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.pg_objects(pool, pg, deep).await);
                    });
                }
                Admin::RemoveDevice {
                    device,
                    force,
                    dry_run,
                    reply,
                } => {
                    let r = self.remove_device(device, force, dry_run);
                    self.reply_published(reply, r, |e| e);
                }
                Admin::Release { device, reply } => {
                    let mut map = self.map.borrow_mut();
                    let out = map.devices.get(&device).is_some_and(|d| !d.up_in);
                    let _ = reply.send(if out && self.leads() {
                        map.release(device)
                    } else {
                        0
                    });
                }
                Admin::FinishRemoval { device, reply } => {
                    self.reply_published(reply, self.finish_removal(device), |e| e);
                }
                Admin::CreatePool { new, reply } => {
                    self.reply_published(reply, self.create_pool(new), |e| e);
                }
                Admin::SetPool {
                    pool,
                    change,
                    force,
                    reply,
                } => {
                    self.reply_published(reply, self.set_pool(pool, change, force), |e| e);
                }
                Admin::SetPoolCopies {
                    pool,
                    size,
                    min,
                    dry_run,
                    reply,
                } => {
                    let r = self.set_pool_copies(pool, size, min, dry_run);
                    self.reply_published(reply, r, |e| e);
                }
                Admin::SetScrub {
                    pool,
                    change,
                    weaken,
                    reply,
                } => {
                    self.reply_published(
                        reply,
                        self.set_scrub(pool, change, weaken),
                        ScrubRefused::Invalid,
                    );
                }
                Admin::UpgradeDevices {
                    devices,
                    all,
                    tree,
                    reply,
                } => {
                    let r = if tree {
                        self.upgrade_devices_to_tree(&devices, all)
                    } else {
                        self.upgrade_devices(&devices, all)
                    };
                    self.reply_published(reply, r, |e| e);
                }
                Admin::SetDeviceClass {
                    device,
                    class,
                    reply,
                } => {
                    let r = self.set_device_class(device, class.as_deref());
                    self.reply_published(reply, r, |e| e);
                }
                Admin::SetEndpoints {
                    device,
                    endpoints,
                    reply,
                } => {
                    self.reply_published(reply, self.set_endpoints(device, endpoints), |e| e);
                }
                Admin::SetNetwork {
                    name,
                    def,
                    carriage,
                    reply,
                } => {
                    // One that adds an RDMA transport asks every node
                    // first: in a task of its own, so other requests go
                    // on.
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = me.change_network(&name, def, &carriage).await;
                        me.reply_published(reply, r, |e| e);
                    });
                }
                Admin::SetDataTls {
                    mode,
                    encrypt,
                    reply,
                } => {
                    // `require` asks every node first: in a task of its
                    // own, so other requests go on.
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = me.set_data_tls(mode, encrypt).await;
                        me.reply_published(reply, r, |e| e);
                    });
                }
                Admin::SetLending {
                    port,
                    lending,
                    reply,
                } => {
                    self.reply_published(reply, self.set_lending(port.as_deref(), lending), |e| e);
                }
                Admin::SyncRevoked { revoked, reply } => {
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let _ = reply.send(me.revoke_on_data_path(revoked).await);
                    });
                }
                Admin::SyncReadonly {
                    readonly,
                    buckets,
                    reply,
                } => {
                    if self.leads() {
                        let (changed, epoch) = {
                            let mut map = self.map.borrow_mut();
                            (map.set_readonly(readonly, buckets), map.epoch)
                        };
                        // Answered once each storage node holds it, as for
                        // realm bindings, so no write is decided the old way
                        // after the answer.
                        let me = self.clone();
                        hyperstor_reactor::spawn(async move {
                            let r = me.published_by(epoch).await;
                            if r.is_ok() && changed {
                                me.held_by_nodes(epoch).await;
                            }
                            let _ = reply.send(r.map(|()| epoch));
                        });
                    } else {
                        let _ = reply.send(Err(self.not_leader()));
                    }
                }
                Admin::SyncQuotas { over, rooms, reply } => {
                    let _ = reply.send(if self.leads() {
                        Ok(self.sync_quotas(over, rooms))
                    } else {
                        Err(self.not_leader())
                    });
                }
                Admin::SyncRealms {
                    realms,
                    projects,
                    reply,
                } => {
                    if self.leads() {
                        let (hosts, tenants) = realms.map_view();
                        let projects = if hosts.is_empty() {
                            Default::default()
                        } else {
                            projects
                        };
                        let (changed, epoch) = {
                            let mut map = self.map.borrow_mut();
                            let changed = map.set_realm_view(hosts, tenants, projects);
                            (changed, map.epoch)
                        };
                        // Storage nodes decide attaches by the bindings in
                        // their map (D259): answered once each holds the
                        // change, or can no longer serve by an older map, so
                        // no attach is decided the old way after the answer.
                        let me = self.clone();
                        hyperstor_reactor::spawn(async move {
                            let r = me.published_by(epoch).await;
                            if r.is_ok() && changed {
                                me.held_by_nodes(epoch).await;
                            }
                            let _ = reply.send(r.map(|()| epoch));
                        });
                    } else {
                        let _ = reply.send(Err(self.not_leader()));
                    }
                }
                Admin::ClaimPort {
                    port,
                    holder,
                    exclusive,
                    ttl,
                    reply,
                } => {
                    let r = self.claim_port(&port, &holder, exclusive, ttl);
                    self.reply_published(reply, r, |e| e);
                }
                Admin::ReleaseClaim {
                    port,
                    holder,
                    any,
                    reply,
                } => {
                    self.reply_published(reply, self.release_claim(&port, &holder, any), |e| e);
                }
                Admin::SetPortRole { port, role, reply } => {
                    self.reply_published(reply, self.set_port_role(&port, role), |e| e);
                }
                Admin::Unauthenticated(reply) => {
                    let _ = reply.send(if self.leads() {
                        Ok(self.unauthenticated_peers())
                    } else {
                        Err(self.not_leader())
                    });
                }
                Admin::Ports(reply) => {
                    let _ = reply.send(if self.leads() {
                        Ok((self.ports_seen(), (*self.published.borrow()).clone()))
                    } else {
                        Err(self.not_leader())
                    });
                }
                Admin::AddDevice {
                    node,
                    addr,
                    class,
                    reply,
                } => {
                    let r = self.add_device(node, addr, class.as_deref());
                    self.reply_published(reply, r, |e| e);
                }
                Admin::Drain {
                    node,
                    dry_run,
                    reply,
                } => {
                    self.reply_published(reply, self.drain(node, dry_run), |e| e);
                }
                Admin::AuditRead { query, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            audit_log::read(&c, &query).await.map_err(volume_fault)
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::Buckets { op, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            run_bucket_op(c, op).await
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::Filesystems { op, reply } => {
                    let c = connect(client.clone());
                    let me = self.clone();
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            // Mounts' reads must be turned back by the
                            // rollback's floor (D526).
                            let needs = match op {
                                FsOp::Rollback { .. } => {
                                    Some(("rollbacks", hyperstor_proto::FS_ROLLBACK_VERSION))
                                }
                                // Clones' reads are checked against their
                                // own branch's floor (D529).
                                FsOp::Clone { .. } => {
                                    Some(("clones", hyperstor_proto::FS_CLONE_VERSION))
                                }
                                _ => None,
                            };
                            if let Some((what, version)) = needs {
                                me.nodes_speak(version, Duration::from_secs(5))
                                    .await
                                    .map_err(|why| {
                                        (VolumeFault::Invalid, format!("filesystem {what}: {why}"))
                                    })?;
                            }
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            run_fs_op(c, op).await
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::Names { op, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            run_name_op(c, op).await
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::Trash { op, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            run_trash_op(c, op).await.map_err(volume_fault)
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::Snapshots { op, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            run_snap_op(c, op).await.map_err(volume_fault)
                        };
                        let _ = reply.send(r.await);
                    });
                }
                Admin::DeleteVolume { id, force, reply } => {
                    let c = connect(client.clone());
                    hyperstor_reactor::spawn(async move {
                        let r = async {
                            let c = c.await?;
                            c.refresh_map().await.map_err(volume_fault)?;
                            c.trash_volume(id, force).await.map_err(volume_fault)
                        };
                        let _ = reply.send(r.await);
                    });
                }
            }
        }
    }

    pub fn lease(&self) -> Duration {
        self.lease
    }

    /// Marks nodes down after `timeout` without a heartbeat, and up again
    /// when they send one, recomputing the working map on every change. A
    /// node gets `timeout` of grace from the service's start. The timeout
    /// must exceed the lease with margin, so a node marked down has
    /// stopped serving (its lease has run out) by the time it is.
    pub async fn liveness(self: Rc<Self>, timeout: Duration) {
        assert!(
            timeout >= self.lease + self.lease / 4,
            "liveness timeout must exceed the lease by a quarter"
        );
        loop {
            sleep((timeout / 4).min(Duration::from_millis(100))).await;
            if self.may_change_roles() && self.liveness_tick(timeout, Instant::now()) {
                self.map.borrow_mut().recompute();
            }
            if self.may_change_roles() {
                self.fabric_tick(Instant::now());
                self.fsmeta_tick(Instant::now());
            }
            if self.may_change_roles() {
                self.advance_splits();
                self.autoscale();
            }
        }
    }

    /// Moves splits on (24-pools-and-devices.md §27.5, D187): flips each
    /// marked PG every member of whose acting set has reported it split at
    /// its epoch, and marks more PGs, the clean ones, up to
    /// [`SPLITS_AT_ONCE`] per pool. The last flip doubles the count. Then,
    /// once every PG of a split pool is clean, places [`SPLITS_AT_ONCE`]
    /// more of its new PGs on their own devices (D173), so they move a
    /// few at a time, under the backfill budget.
    pub fn advance_splits(&self) {
        if !self.leads() {
            return;
        }
        let mut map = self.map.borrow_mut();
        let moving: Vec<u32> = map
            .pools
            .values()
            .filter(|p| p.split.is_none() && p.placement < p.pg_count)
            .map(|p| p.id)
            .collect();
        let mut placed = false;
        for pool in moving {
            let clean = map.pgs.iter().filter(|(k, _)| k.0 == pool).all(|(_, i)| {
                !i.acting.is_empty()
                    && i.acting == i.up
                    && i.acting.iter().all(|d| *d != NO_DEVICE && map.live(*d))
            });
            if clean && let Some(p) = map.pools.get_mut(&pool) {
                let from = p.placement;
                p.placement = (p.placement + SPLITS_AT_ONCE as u32).min(p.pg_count);
                // A cache pool's PGs that move are backfilled, so the
                // move loses nothing (D188).
                if p.kind == PoolKind::Cache {
                    let to = p.placement;
                    map.keep_acting.extend((from..to).map(|pg| (pool, pg)));
                }
                placed = true;
            }
        }
        if placed {
            map.recompute();
        }
        let splitting: Vec<u32> = map
            .pools
            .values()
            .filter(|p| p.split.is_some())
            .map(|p| p.id)
            .collect();
        for pool in splitting {
            let marked = map.pools[&pool]
                .split
                .as_ref()
                .map(|s| s.marked.clone())
                .unwrap_or_default();
            for pg in marked {
                let Some(info) = map.pgs.get(&(pool, pg)) else {
                    continue;
                };
                let members: Vec<u32> = info
                    .acting
                    .iter()
                    .copied()
                    .filter(|d| *d != NO_DEVICE)
                    .collect();
                let all = self
                    .split_reports
                    .borrow()
                    .get(&(pool, pg))
                    .is_some_and(|(e, by)| {
                        *e == info.epoch && members.iter().all(|d| by.contains(d))
                    });
                if !members.is_empty() && all && map.flip_split(pool, pg) {
                    self.split_reports.borrow_mut().remove(&(pool, pg));
                }
            }
            let Some(p) = map.pools.get(&pool) else {
                continue;
            };
            let Some(s) = &p.split else {
                continue;
            };
            let clean = |pg: u32| {
                map.pgs.get(&(pool, pg)).is_some_and(|i| {
                    !i.acting.is_empty()
                        && i.acting == i.up
                        && i.acting.iter().all(|d| map.live(*d))
                })
            };
            let next: Vec<u32> = (0..p.pg_count)
                .filter(|pg| !s.marked.contains(pg) && !s.done.contains(pg) && clean(*pg))
                .take(SPLITS_AT_ONCE.saturating_sub(s.marked.len()))
                .collect();
            for pg in next {
                map.mark_split(pool, pg);
            }
        }
    }

    /// The autoscaler (D174, D184): starts splitting the first pool, but
    /// `.meta`, whose devices call for at least twice its PG count, while
    /// none splits or is moving its new PGs and every PG is clean, so one
    /// pool at a time and never while the cluster is degraded. Pools with
    /// autoscale off are left alone.
    pub fn autoscale(&self) {
        if !self.leads() {
            return;
        }
        let mut map = self.map.borrow_mut();
        if map
            .pools
            .values()
            .any(|p| p.split.is_some() || p.placement < p.pg_count)
        {
            return;
        }
        let clean = map.pgs.values().all(|i| {
            !i.acting.is_empty()
                && i.acting == i.up
                && i.acting.iter().all(|d| *d != NO_DEVICE && map.live(*d))
        });
        if !clean {
            return;
        }
        let grow = map.pools.values().find_map(|p| {
            if p.id == META_POOL || !p.autoscale {
                return None;
            }
            let devices = map
                .devices
                .values()
                .filter(|d| d.up_in && d.weight > 0.0 && p.uses(d))
                .count();
            autoscale_wants(devices, p.size, p.pg_count).then_some((p.id, p.pg_count, devices))
        });
        if let Some((pool, n, devices)) = grow
            && map.start_split(pool).is_ok()
        {
            eprintln!(
                "hyperstor-meta: pool {pool} splits to {} PGs: its {devices} devices call for about {} (D184)",
                n * 2,
                target_pgs(devices, map.pools[&pool].size)
            );
        }
        drop(map);
        if grow.is_some() {
            self.advance_splits();
        }
    }

    /// One liveness check; true if any node changed state.
    fn liveness_tick(&self, timeout: Duration, now: Instant) -> bool {
        let mut changed = false;
        {
            let beats = self.beats.borrow();
            let mut map = self.map.borrow_mut();
            // Peer reports (D40): a node reported silent by at least two
            // distinct nodes, recently, is down even if its heartbeats
            // still arrive (cut off from its peers), and gets no lease.
            let fresh = timeout / 2;
            let mut reports = self.reports.borrow_mut();
            for r in reports.values_mut() {
                r.retain(|_, t| now.duration_since(*t) < fresh);
            }
            let mut suspect = self.suspect.borrow_mut();
            suspect.clear();
            for (peer, r) in reports.iter() {
                if r.len() >= 2 {
                    suspect.insert(*peer);
                }
            }
            let mut damping = self.damping.borrow_mut();
            for n in map.nodes.values_mut() {
                // A node not heard from since this member began leading is
                // starting, or down from before: down, but not flapping.
                let heard = beats.contains_key(&n.id);
                let last = beats.get(&n.id).copied().unwrap_or(self.started.get());
                let silent = now.duration_since(last) >= timeout;
                let reported = suspect.contains(&n.id);
                let alive = !silent && !reported;
                // Damping (D149): a node that went down comes back only
                // once its hold has passed. It never keeps a node up.
                let held = !n.up
                    && alive
                    && damping
                        .get(&n.id)
                        .and_then(|d| d.hold_until)
                        .is_some_and(|t| now < t);
                if n.up != alive && !held {
                    let mut hold_note = String::new();
                    if !alive && !heard {
                        hold_note = "; not heard from yet, not counted as a flap".into();
                    } else if !alive {
                        let d = damping.entry(n.id).or_default();
                        d.downs.push_back(now);
                        while d
                            .downs
                            .front()
                            .is_some_and(|t| now.duration_since(*t) >= FLAP_WINDOW)
                        {
                            d.downs.pop_front();
                        }
                        let hold = flap_hold(d.downs.len());
                        d.hold_until = Some(now + hold);
                        hold_note = format!("; held down {} s", hold.as_secs());
                    }
                    n.up = alive;
                    changed = true;
                    // In the journal: why a node went down is the first
                    // question about any failover.
                    let why = match (silent, reported) {
                        (false, false) => "heartbeats again".to_string(),
                        (true, _) if !heard => format!(
                            "no heartbeat in the {} ms since this member began leading",
                            now.duration_since(last).as_millis()
                        ),
                        (true, _) => format!(
                            "no heartbeat for {} ms",
                            now.duration_since(last).as_millis()
                        ),
                        (false, true) => {
                            let mut by: Vec<u32> = reports
                                .get(&n.id)
                                .map(|r| r.keys().copied().collect())
                                .unwrap_or_default();
                            by.sort();
                            format!("reported silent by nodes {by:?}")
                        }
                    };
                    eprintln!(
                        "hyperstor-meta: node {} {} ({why}{hold_note})",
                        n.id,
                        if alive { "up" } else { "down" }
                    );
                }
            }
            drop(damping);
            changed |= self.endpoints_tick(&mut map, fresh, now);
            // Down and out (07-placement.md §5.3): a node down for the
            // interval has its devices marked out, so its PGs are placed
            // elsewhere; they come back in when it returns.
            let mut since = self.down_since.borrow_mut();
            let nodes: Vec<(u32, bool)> = map.nodes.values().map(|n| (n.id, n.up)).collect();
            for (id, up) in nodes {
                if up {
                    since.remove(&id);
                    if !map.auto_out.is_empty() && map.auto_in_node(id) {
                        changed = true;
                    }
                } else {
                    let t = *since.entry(id).or_insert(now);
                    if now.duration_since(t) >= self.down_out.get() && map.auto_out_node(id) {
                        changed = true;
                    }
                }
            }
            // Cache pools wait for a down node up to their grace (D189),
            // timed from when this leader saw it down.
            let mut held = BTreeSet::new();
            for p in map.pools.values() {
                if p.kind != PoolKind::Cache || p.cache_grace == 0 {
                    continue;
                }
                let grace = Duration::from_secs(p.cache_grace as u64);
                for (&node, &t) in since.iter() {
                    if now.duration_since(t) < grace && map.nodes.contains_key(&node) {
                        held.insert((p.id, node));
                    }
                }
            }
            let before = map.cache_held.clone();
            if map.set_cache_held(held) {
                for (pool, node) in before.difference(&map.cache_held) {
                    let back = map.nodes.get(node).is_some_and(|n| n.up);
                    eprintln!(
                        "hyperstor-meta: pool {pool} stops waiting for node {node} ({})",
                        if back {
                            "back"
                        } else {
                            "its grace passed: its cache PGs start empty"
                        }
                    );
                }
                for (pool, node) in map.cache_held.difference(&before) {
                    let grace = map.pools.get(pool).map_or(0, |p| p.cache_grace);
                    eprintln!(
                        "hyperstor-meta: pool {pool} waits up to {grace} s for node {node}: reads of its cache PGs there miss"
                    );
                }
                changed = true;
            }
        }
        // A node that just began or stopped flapping (D459).
        changed |= self.lead_away_from_flapping(now);
        changed
    }

    /// The fabric reconciler's pass, when one is due (26-networks.md §29.8).
    fn fabric_tick(&self, now: Instant) {
        let mut f = self.fabric.borrow_mut();
        if !f.due(now) {
            return;
        }
        let unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        f.tick(&mut self.map.borrow_mut(), now, unix_ms);
    }

    /// Endpoints from peer reports (26-networks.md §29.7, D210): one two
    /// distinct nodes report silent, recently, is down, and senders take
    /// its device's other paths; its node stays up. It comes back when
    /// the reports stop and its hold, doubling as a node's does (D149),
    /// has passed. True if any changed.
    fn endpoints_tick(&self, map: &mut ClusterMap, fresh: Duration, now: Instant) -> bool {
        let mut reports = self.endpoint_reports.borrow_mut();
        for r in reports.values_mut() {
            r.retain(|_, t| now.duration_since(*t) < fresh);
        }
        reports.retain(|a, r| !r.is_empty() && map.endpoint_device(*a).is_some());
        let mut damping = self.endpoint_damping.borrow_mut();
        let mut down = BTreeSet::new();
        let known: Vec<SocketAddr> = map.endpoints.values().flatten().map(|(_, a)| *a).collect();
        for a in known {
            let reported = reports.get(&a).is_some_and(|r| r.len() >= 2);
            let was = map.endpoints_down.contains(&a);
            let held = damping
                .get(&a)
                .and_then(|d| d.hold_until)
                .is_some_and(|t| now < t);
            let is = reported || (was && held);
            if is && !was {
                let d = damping.entry(a).or_default();
                d.downs.push_back(now);
                while d
                    .downs
                    .front()
                    .is_some_and(|t| now.duration_since(*t) >= FLAP_WINDOW)
                {
                    d.downs.pop_front();
                }
                let hold = flap_hold(d.downs.len());
                d.hold_until = Some(now + hold);
                let mut by: Vec<u32> = reports[&a].keys().copied().collect();
                by.sort();
                eprintln!(
                    "hyperstor-meta: endpoint {a} of device {} down (reported silent by nodes {by:?}; held down {} s)",
                    map.endpoint_device(a).unwrap_or_default(),
                    hold.as_secs()
                );
            } else if was && !is {
                eprintln!(
                    "hyperstor-meta: endpoint {a} of device {} up",
                    map.endpoint_device(a).unwrap_or_default()
                );
            }
            if is {
                down.insert(a);
            }
        }
        damping.retain(|a, d| {
            down.contains(a)
                || d.downs
                    .back()
                    .is_some_and(|t| now.duration_since(*t) < FLAP_WINDOW)
        });
        if down == map.endpoints_down {
            return false;
        }
        map.endpoints_down = down;
        true
    }

    /// Leads the working map's PGs away from the nodes flapping at `now`
    /// (D459): their copies go last in each replicated PG's acting set, so
    /// none of them is primary where another copy can be. A node no longer
    /// flapping, ten quiet minutes after its last down, gets its PGs back
    /// as placement orders them (a recompute). Whether the map changed.
    fn lead_away_from_flapping(&self, now: Instant) -> bool {
        let nodes: BTreeSet<u32> = self.flapping(now).into_keys().collect();
        let mut map = self.map.borrow_mut();
        let quiet = map.lead_away.iter().any(|n| !nodes.contains(n));
        let n = map.lead_away_from(&nodes);
        if n > 0 {
            eprintln!(
                "hyperstor-meta: {n} PGs led by other copies than those on flapping nodes {nodes:?} (D459)"
            );
        }
        if quiet {
            // Back as placement orders them.
            map.recompute();
        }
        n > 0 || quiet
    }

    /// Nodes that went down at least twice within [`FLAP_WINDOW`] (D149).
    pub fn flapping(&self, now: Instant) -> Flapping {
        self.damping
            .borrow()
            .iter()
            .filter_map(|(n, d)| {
                let k = d
                    .downs
                    .iter()
                    .filter(|t| now.duration_since(**t) < FLAP_WINDOW)
                    .count() as u32;
                (k >= 2).then_some((*n, k))
            })
            .collect()
    }

    /// Publishes working-map changes: fence, publish, push.
    pub async fn publisher(self: Rc<Self>) {
        let mut pruned = Instant::now();
        loop {
            sleep(Duration::from_millis(10)).await;
            if self.may_change_roles() && pruned.elapsed() >= Duration::from_secs(1) {
                pruned = Instant::now();
                self.map.borrow_mut().blocklist_prune(unix_now());
                // And the revoked certificates follow the list, the mode
                // and what the nodes read (D384).
                self.sync_revoked();
            }
            if self.may_change_roles()
                && self.map.borrow().epoch > self.published.borrow().epoch
                && !self.publish().await
            {
                // Not committed: try again shortly, not every 10 ms.
                sleep(Duration::from_millis(500)).await;
            }
        }
    }

    /// Devices that lose a role between `old` and `new`, with the PGs.
    pub fn losers(old: &ClusterMap, new: &ClusterMap) -> HashMap<u32, Vec<(u32, u32)>> {
        let mut out: HashMap<u32, Vec<(u32, u32)>> = HashMap::new();
        for (k, o) in &old.pgs {
            let Some(n) = new.pgs.get(k) else { continue };
            for (pos, d) in o.acting.iter().enumerate() {
                if *d == NO_DEVICE {
                    continue;
                }
                let lost = match n.acting.iter().position(|x| x == d) {
                    None => true,
                    // Losing primacy, or (EC) changing shard position.
                    Some(p) => {
                        (pos == 0 && p != 0)
                            || (n.acting.len() == o.acting.len()
                                && p != pos
                                && new
                                    .pools
                                    .get(&k.0)
                                    .is_some_and(|pl| matches!(pl.kind, PoolKind::Ec { .. })))
                    }
                };
                if lost {
                    out.entry(*d).or_default().push(*k);
                }
            }
        }
        out
    }

    /// Fences, commits and publishes the working map; false if it wasn't
    /// committed.
    async fn publish(self: &Rc<Self>) -> bool {
        // Whatever changed acting sets, no flapping node leads a PG
        // another copy can (D459).
        self.lead_away_from_flapping(Instant::now());
        let new = self.map.borrow().clone();
        let old = self.published.borrow().clone();
        let mut waits = Vec::new();
        for (dev, pgs) in Self::losers(&old, &new) {
            let me = self.clone();
            let node = new
                .devices
                .get(&dev)
                .or(old.devices.get(&dev))
                .map(|d| d.node);
            let addr = new.device_addr(dev).or(old.device_addr(dev));
            let up = node.and_then(|n| new.nodes.get(&n)).is_some_and(|n| n.up);
            waits.push(hyperstor_reactor::spawn(async move {
                me.fence(node, addr, up, pgs, new.epoch).await
            }));
        }
        for w in waits {
            w.await;
        }
        // Committed by the group before anyone sees it: a new leader
        // starts from it.
        if !self.may_change_roles() || !self.commit(&new).await {
            return false;
        }
        if new.epoch > self.published.borrow().epoch {
            *self.published.borrow_mut() = new.clone();
        }
        // Fast path: push the new map to every live device.
        let bytes = Rc::new(new.encode());
        for d in new.devices.values() {
            if !new.nodes.get(&d.node).is_some_and(|n| n.up) {
                continue;
            }
            let (me, addr, bytes, epoch) = (self.clone(), d.addr, bytes.clone(), new.epoch);
            let dev = d.id;
            hyperstor_reactor::spawn(async move {
                if let Ok(c) = me.conn(addr).await
                    && let Ok(Ok((hyperstor_proto::Msg::MapPushOk, _))) =
                        hyperstor_reactor::time::timeout(
                            me.lease,
                            c.call(
                                &hyperstor_proto::Msg::MapPush {
                                    epoch,
                                    map: bytes.to_vec(),
                                },
                                &[],
                            ),
                        )
                        .await
                {
                    let mut acked = me.acked.borrow_mut();
                    let a = acked.entry(dev).or_default();
                    *a = (*a).max(epoch);
                }
            });
        }
        true
    }

    /// Waits until the published map holds the working map's changes up
    /// to `epoch` (D236), so an answer that the map changed means clients
    /// and storage nodes can read the change. Fails if this member stops
    /// leading, or if the map service can't commit within the time a new
    /// leader takes to change roles.
    pub async fn published_by(&self, epoch: u64) -> Result<(), String> {
        let t = Instant::now();
        let deadline = 4 * self.lease + Duration::from_secs(2);
        while self.published.borrow().epoch < epoch {
            if !self.leads() {
                return Err(self.not_leader());
            }
            if t.elapsed() > deadline {
                return Err(format!(
                    "{NOT_PUBLISHED} (map epoch {epoch}): the map service can't commit; \
                     it is published if this member keeps the lead"
                ));
            }
            sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    /// Replies with `r` once the change it reports is published (D236):
    /// at once if it failed or the published map already holds the working
    /// one, else from a task of its own, so other requests go on.
    fn reply_published<T: 'static, E: 'static>(
        self: &Rc<Self>,
        reply: hyperstor_reactor::chan::OneSender<Result<T, E>>,
        r: Result<T, E>,
        err: fn(String) -> E,
    ) {
        let epoch = self.map.borrow().epoch;
        if r.is_err() || self.published.borrow().epoch >= epoch {
            let _ = reply.send(r);
            return;
        }
        let me = self.clone();
        hyperstor_reactor::spawn(async move {
            let _ = reply.send(match me.published_by(epoch).await {
                Ok(()) => r,
                Err(e) => Err(err(e)),
            });
        });
    }

    /// Blocklists client instances or lease identities (06-metadata.md §9, a
    /// forced takeover; D150) in one published map, answered once every
    /// storage node holds a map that has them, or has lost its map lease. A node renews its lease only
    /// with a map at least as new as the one the leader has published
    /// (`hyperstord`'s heartbeat), so a lease granted before the change
    /// runs out within 1.25 leases, and none granted after it can be used
    /// without the entry.
    pub async fn blocklist(self: Rc<Self>, ids: Vec<u64>) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let fail = |code: Code, detail: String| Msg::Error {
            code,
            map_epoch: self.published.borrow().epoch,
            detail,
        };
        let t = Instant::now();
        let deadline = 4 * self.lease + Duration::from_secs(2);
        // A new leader first waits out the old one's leases (D73).
        while !self.may_change_roles() {
            if !self.leads() {
                return fail(Code::NotLeader, self.leader_hint());
            }
            if t.elapsed() > deadline {
                return fail(
                    Code::Unavailable,
                    "the map service can't change the map".into(),
                );
            }
            sleep(Duration::from_millis(10)).await;
        }
        let expires = unix_now() + BLOCKLIST_FOR.as_secs();
        if ids.is_empty() || ids.contains(&0) {
            return fail(Code::Invalid, "nothing to blocklist".into());
        }
        let epoch = {
            let mut m = self.map.borrow_mut();
            ids.iter()
                .map(|i| m.blocklist_add(*i, expires))
                .max()
                .unwrap_or(0)
        };
        // The publisher commits and pushes it.
        while self.published.borrow().epoch < epoch {
            if !self.leads() {
                return fail(Code::NotLeader, self.leader_hint());
            }
            if t.elapsed() > deadline {
                return fail(Code::Unavailable, "the blocklist wasn't published".into());
            }
            sleep(Duration::from_millis(5)).await;
        }
        self.held_by_nodes(epoch).await;
        Msg::BlocklistOk { map_epoch: epoch }
    }

    /// Closes epochs before `epoch` to writes of file chunks of `lineage`
    /// in `branch` (a filesystem snapshot's write floor, D508), in one
    /// published map, answered once every storage node holds a map that
    /// has it, or has lost its map lease, as [`Self::blocklist`] is.
    /// Refused until every storage node that is up reads format 30. A
    /// floor at or above `epoch` already is answered as one set now, once
    /// held: a snapshot that stopped part way asks again.
    pub async fn fs_floor(
        self: Rc<Self>,
        lineage: u128,
        branch: u32,
        epoch: u64,
    ) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let fail = |code: Code, detail: String| Msg::Error {
            code,
            map_epoch: self.published.borrow().epoch,
            detail,
        };
        let t = Instant::now();
        let deadline = 4 * self.lease + Duration::from_secs(2);
        while !self.may_change_roles() {
            if !self.leads() {
                return fail(Code::NotLeader, self.leader_hint());
            }
            if t.elapsed() > deadline {
                return fail(
                    Code::Unavailable,
                    "the map service can't change the map".into(),
                );
            }
            sleep(Duration::from_millis(10)).await;
        }
        if let Err(why) = self.nodes_read(hyperstor_proto::FS_SNAPSHOT_VERSION) {
            return fail(Code::Invalid, format!("filesystem snapshots: {why}"));
        }
        let target = {
            let mut m = self.map.borrow_mut();
            let at = m.fs_floors.get(&(lineage, branch)).copied().unwrap_or(0);
            if at < epoch {
                m.epoch += 1;
                m.fs_floors.insert((lineage, branch), epoch);
            }
            m.epoch
        };
        while self.published.borrow().epoch < target {
            if !self.leads() {
                return fail(Code::NotLeader, self.leader_hint());
            }
            if t.elapsed() > deadline {
                return fail(Code::Unavailable, "the floor wasn't published".into());
            }
            sleep(Duration::from_millis(5)).await;
        }
        self.held_by_nodes(target).await;
        Msg::FsFloorOk { map_epoch: target }
    }

    /// Returns once every storage node that is up holds the published map
    /// `epoch` (it answered its push), or has lost its map lease: a node
    /// renews its lease only with a map at least as new as the one the
    /// leader has published (`hyperstord`'s heartbeat), so after 1.25
    /// leases none decides by an older map. Whether it was held by all.
    async fn held_by_nodes(&self, epoch: u64) -> bool {
        let until = Instant::now() + self.lease + self.lease / 4;
        loop {
            let held = {
                let p = self.published.borrow();
                let acked = self.acked.borrow();
                p.devices
                    .values()
                    .filter(|d| p.nodes.get(&d.node).is_some_and(|n| n.up))
                    .all(|d| acked.get(&d.id).is_some_and(|e| *e >= epoch))
            };
            if held {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            sleep(Duration::from_millis(5)).await;
        }
    }

    /// A connection to `addr` that knows the protocol version its node
    /// speaks: the shared one if it said `Hello`, else one of its own that
    /// does (with the cluster's data TLS mode `off`, the shared one
    /// doesn't). `None` if the node can't be reached.
    async fn versioned_conn(&self, addr: SocketAddr) -> Option<hyperstor_rpc::Conn> {
        if let Ok(c) = self.conn(addr).await
            && c.version() > 0
        {
            // The mode left `off`: those kept bare go (D562).
            for (_, c) in self.vconns.borrow_mut().drain() {
                c.kill();
            }
            return Some(c);
        }
        // Kept from an earlier round: one connection a node, not one a
        // round (I628).
        if let Some(c) = self.vconns.borrow().get(&addr)
            && !c.is_dead()
            && !hyperstor_client::peer_revoked(&self.published.borrow(), c)
        {
            return Some(c.clone());
        }
        if let Some(c) = self.vconns.borrow_mut().remove(&addr) {
            c.kill();
        }
        let tls = {
            let mode = self.map.borrow().data_tls;
            self.tls
                .borrow()
                .as_ref()
                .filter(|_| mode != DataTls::Off)
                .map(|t| t.calling(mode == DataTls::Require))
        };
        let hello = hyperstor_proto::Msg::Hello {
            min_version: hyperstor_proto::OLDEST_VERSION,
            max_version: hyperstor_proto::VERSION,
            id: 0,
            instance: 0,
        };
        let (c, _) =
            hyperstor_rpc::Conn::open(addr, hyperstor_rpc::CONNECT_TIMEOUT, &hello, tls.as_ref())
                .await
                .ok()?;
        self.vconns.borrow_mut().insert(addr, c.clone());
        Some(c)
    }

    async fn conn(&self, addr: SocketAddr) -> Result<hyperstor_rpc::Conn, hyperstor_rpc::RpcError> {
        // Unless the cluster's mode is `off`: a `Hello`, which says what
        // map the node reads (D384), then, with an identity, TLS where
        // the node has it (D373). A connection from while it was `off`
        // said no `Hello`: it is replaced.
        let mode = self.map.borrow().data_tls;
        // And one kept bare from before the mode left `off`, or whose
        // node refused TLS a while ago, where this member can
        // authenticate (D377, D562).
        let calling = self.tls.borrow().is_some();
        if let Some(c) = self.conns.borrow().get(&addr)
            && !c.is_dead()
            && (mode == DataTls::Off || c.version() > 0)
            && !hyperstor_client::peer_revoked(&self.published.borrow(), c)
            && !hyperstor_client::bare_from_before(&self.map.borrow(), c, calling)
        {
            return Ok(c.clone());
        }
        if let Some(c) = self.conns.borrow().get(&addr)
            && hyperstor_client::peer_revoked(&self.published.borrow(), c)
        {
            c.kill();
        }
        // One in plaintext from before its sessions were encrypted is
        // made again (D405), and one bare from before (D562).
        if let Some(c) = self.conns.borrow().get(&addr)
            && (hyperstor_client::plaintext_from_before(&self.map.borrow(), addr, c)
                || hyperstor_client::bare_from_before(&self.map.borrow(), c, calling))
        {
            c.kill();
        }
        let encrypt = self.map.borrow().encrypts(addr.ip());
        let tls = self
            .tls
            .borrow()
            .as_ref()
            .filter(|_| mode != DataTls::Off)
            .map(|t| t.calling(mode == DataTls::Require).encrypting(encrypt));
        let c = if mode == DataTls::Off {
            hyperstor_rpc::Conn::connect(addr).await?
        } else {
            let hello = hyperstor_proto::Msg::Hello {
                min_version: hyperstor_proto::OLDEST_VERSION,
                max_version: hyperstor_proto::VERSION,
                id: 0,
                instance: 0,
            };
            hyperstor_rpc::Conn::open(addr, hyperstor_rpc::CONNECT_TIMEOUT, &hello, tls.as_ref())
                .await?
                .0
        };
        // A node whose certificate is revoked gets no map and no fence
        // (D384): it is down to the cluster once its lease runs out.
        if hyperstor_client::peer_revoked(&self.published.borrow(), &c) {
            return Err(hyperstor_client::refuse_revoked(&c, addr));
        }
        // And whoever answered must be the node the map has there, or
        // the member (D377).
        hyperstor_client::expected_peer(&self.published.borrow(), addr, &c)?;
        self.conns.borrow_mut().insert(addr, c.clone());
        Ok(c)
    }

    /// The addresses storage nodes that are up reported serving without
    /// a certificate, by address, from reports no older than 30 s; none
    /// unless the mode is `allow`.
    pub fn unauthenticated_peers(&self) -> Vec<UnauthenticatedPeer> {
        let map = self.published.borrow();
        // Only `allow` serves such connections knowingly: in `off`
        // nobody shows a certificate, in `require` they are refused. A
        // report from before the change (a node restarted since sends no
        // empty one) says nothing of now.
        if map.data_tls != DataTls::Allow {
            return Vec::new();
        }
        let mut by: BTreeMap<String, (u32, BTreeSet<u32>)> = BTreeMap::new();
        for (dev, (at, peers)) in self.unauthenticated.borrow().iter() {
            let Some(node) = map.devices.get(dev).map(|d| d.node) else {
                continue;
            };
            if at.elapsed() > UNAUTHENTICATED_FOR || !map.nodes.get(&node).is_some_and(|n| n.up) {
                continue;
            }
            for (addr, n) in peers {
                let e = by.entry(addr.clone()).or_default();
                e.0 = e.0.saturating_add(*n);
                e.1.insert(node);
            }
        }
        by.into_iter()
            .map(|(addr, (connections, nodes))| UnauthenticatedPeer {
                addr,
                connections,
                nodes: nodes.into_iter().collect(),
            })
            .collect()
    }

    /// Mirrors the revoked certificates into the map (D384) and returns
    /// once storage nodes hold them, or can no longer serve by an older
    /// map, as a blocklisting does: where the list is now. `revoked` is
    /// the list for a member that keeps no replicated store to read it
    /// from. Only the leader.
    pub async fn revoke_on_data_path(
        self: &Rc<Self>,
        revoked: Vec<certs::Revoked>,
    ) -> Result<RevokedOn, String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        *self.revoked_given.borrow_mut() = revoked;
        let before = self.map.borrow().revoked.clone();
        let mut on = self.sync_revoked();
        // A node this leader hasn't heard from is being asked which
        // build it runs: a moment for the answers, so the first
        // revocation after a change of leader says `nodes` too.
        let asked = Instant::now();
        while on == RevokedOn::OldNodes && asked.elapsed() < Duration::from_secs(2) {
            sleep(Duration::from_millis(50)).await;
            if !self.leads() {
                return Err(self.not_leader());
            }
            on = self.sync_revoked();
        }
        let (changed, epoch) = {
            let map = self.map.borrow();
            (map.revoked != before, map.epoch)
        };
        self.published_by(epoch).await?;
        if changed {
            self.held_by_nodes(epoch).await;
        }
        Ok(on)
    }

    /// Makes the map's revoked certificates (D384) what the list has that
    /// is still refused, or none while storage nodes don't check them:
    /// in mode `off`, and until every node that is up reads the map's
    /// format for them. Where the list is now.
    ///
    /// A node's build is known from the `Hello` its push connection
    /// starts with. One not heard from yet leaves the map as it is (a
    /// list there was put there when every node read it) and is asked,
    /// when there is something to add: a leader pushes no map, and so
    /// opens no connection, until one changes.
    fn sync_revoked(self: &Rc<Self>) -> RevokedOn {
        let now = unix_now();
        let list: BTreeMap<String, hyperstor_map::RevokedCert> =
            match &*self.scrub_store.borrow() {
                Some(s) => certs::Certs::replicated(s.db.clone())
                    .revoked()
                    .unwrap_or_else(|_| self.revoked_given.borrow().clone()),
                None => self.revoked_given.borrow().clone(),
            }
            .into_iter()
            .filter(|r| r.until_unix > now)
            .map(|r| {
                (
                    r.serial,
                    hyperstor_map::RevokedCert {
                        until_unix: r.until_unix,
                        revoked_unix: r.revoked_unix,
                    },
                )
            })
            .collect();
        let mut map = self.map.borrow_mut();
        if map.data_tls == DataTls::Off {
            map.set_revoked(BTreeMap::new());
            return RevokedOn::Off;
        }
        let mut old = false;
        let mut unknown = Vec::new();
        {
            let conns = self.conns.borrow();
            for d in map.devices.values() {
                if !map.nodes.get(&d.node).is_some_and(|n| n.up) {
                    continue;
                }
                match conns.get(&d.addr).filter(|c| !c.is_dead()) {
                    Some(c) if c.version() >= hyperstor_proto::REVOKED_VERSION => {}
                    // No `Hello` on it: opened while the mode was `off`.
                    Some(c) if c.version() == 0 => unknown.push(d.addr),
                    Some(_) => old = true,
                    None => unknown.push(d.addr),
                }
            }
        }
        if old {
            map.set_revoked(BTreeMap::new());
            return RevokedOn::OldNodes;
        }
        if !unknown.is_empty() && map.revoked.is_empty() && !list.is_empty() {
            for addr in unknown {
                let me = self.clone();
                hyperstor_reactor::spawn(async move {
                    let _ = me.conn(addr).await;
                });
            }
            return RevokedOn::OldNodes;
        }
        map.set_revoked(list);
        RevokedOn::Nodes
    }

    /// A metadata server's heartbeat (D475): noted, and the server listed
    /// at `addr`, once every storage node that is up reads a map that
    /// lists one.
    fn fs_heartbeat(&self, id: String, addr: &str) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let epoch = self.published.borrow().epoch;
        let invalid = |detail: String| Msg::Error {
            code: Code::Invalid,
            map_epoch: epoch,
            detail,
        };
        if !valid_fsmeta_id(&id) {
            return invalid(format!("metadata server {id:?}: 1-32 of a-z, 0-9 and -"));
        }
        let Ok(at) = addr.parse::<SocketAddr>() else {
            return invalid(format!("{addr:?}: not an address and port"));
        };
        if at.ip().is_unspecified() || at.port() == 0 {
            return invalid(format!("{at}: not an address clients can reach"));
        }
        self.fs_beats
            .borrow_mut()
            .insert(id.clone(), Instant::now());
        if self.map.borrow().fsmeta.get(&id) == Some(&at) {
            return Msg::Noted { map_epoch: epoch };
        }
        if let Err(why) = self.nodes_read(hyperstor_proto::FSMETA_VERSION) {
            return Msg::Error {
                code: Code::Unavailable,
                map_epoch: epoch,
                detail: format!("metadata servers aren't listed yet: {why}"),
            };
        }
        let mut map = self.map.borrow_mut();
        eprintln!(
            "hyperstor-meta: metadata server {id} serves at {at}{}",
            match map.fsmeta.get(&id) {
                Some(was) => format!(" (was {was})"),
                None => String::new(),
            }
        );
        map.fsmeta.insert(id, at);
        map.epoch += 1;
        Msg::Noted { map_epoch: epoch }
    }

    /// Owner `name`'s ids for a mount (D591), as this leader's store has
    /// them; `Denied` for no such owner or a group it can't share.
    fn fs_owner(&self, name: &str, groups: &[u32]) -> hyperstor_proto::Msg {
        use hyperstor_proto::{Code, Msg};
        let refuse = |code, detail| Msg::Error {
            code,
            map_epoch: self.published.borrow().epoch,
            detail,
        };
        let store = self.sweep_store.borrow();
        let Some(db) = &*store else {
            return refuse(Code::Denied, "this map service keeps no owners".into());
        };
        match idowners::mount(db, name, groups) {
            Ok(x) => Msg::FsOwnerOk {
                extents: x.iter().map(|e| (e.guest, e.stored, e.len)).collect(),
            },
            Err(tokens::TokenError::Refused { why, .. }) => refuse(Code::Denied, why),
            Err(e) => refuse(Code::Unavailable, format!("{e:?}")),
        }
    }

    /// Whether filesystem `fs[0]`, below the others, has
    /// `idmap=required` (D590), as this leader's store has it.
    fn fs_idmap(&self, tenant: u32, project: u32, fs: &[u128]) -> hyperstor_proto::Msg {
        use datasets::Level;
        use hyperstor_proto::{Code, Msg};
        let store = self.sweep_store.borrow();
        // Without a store no property is set.
        let Some(db) = &*store else {
            return Msg::FsIdmapOk { required: false };
        };
        let mut at: Vec<Level> = fs.iter().map(|f| Level::Filesystem(*f)).collect();
        at.extend(datasets::chain(None, tenant, project));
        match datasets::load(db) {
            Ok(p) => Msg::FsIdmapOk {
                required: p.get(&at, "idmap") == Some("required"),
            },
            Err(e) => Msg::Error {
                code: Code::Unavailable,
                map_epoch: self.published.borrow().epoch,
                detail: format!("{e:?}"),
            },
        }
    }

    /// Puts the filesystems over a quota in the map (D558) and keeps what
    /// `df` shows (D561), a new version of it if it changed: the map's
    /// epoch. Filesystems go in the map only once every storage node that
    /// is up reads format 33; until then their writes aren't refused.
    pub fn sync_quotas(
        &self,
        over: std::collections::BTreeSet<u128>,
        rooms: Vec<hyperstor_proto::space::FsRoom>,
    ) -> u64 {
        {
            let mut had = self.fs_rooms.borrow_mut();
            if had.1 != rooms || had.0 == 0 {
                *had = (had.0 + 1, rooms);
            }
        }
        let first = !over.is_empty() && self.map.borrow().fs_over_quota.is_empty();
        if first && let Err(why) = self.nodes_read(hyperstor_proto::FS_QUOTA_VERSION) {
            eprintln!(
                "hyperstor-meta: {} filesystems over a quota not refused yet: {why}",
                over.len()
            );
            return self.map.borrow().epoch;
        }
        let mut map = self.map.borrow_mut();
        if map.set_over_quota(over.clone()) {
            eprintln!(
                "hyperstor-meta: filesystems over a quota: {}",
                if over.is_empty() {
                    "none".to_string()
                } else {
                    over.iter()
                        .map(|id| format!("{id:032x}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                }
            );
        }
        map.epoch
    }

    /// Drops metadata servers silent for longer than they may be (D475),
    /// counting from when this member began leading for one not heard
    /// since.
    fn fsmeta_tick(&self, now: Instant) {
        let silent = self.fsmeta_silent.get();
        let beats = self.fs_beats.borrow();
        let mut map = self.map.borrow_mut();
        let gone: Vec<String> = map
            .fsmeta
            .keys()
            .filter(|id| {
                let last = beats.get(*id).copied().unwrap_or(self.started.get());
                now.duration_since(last) >= silent
            })
            .cloned()
            .collect();
        for id in &gone {
            eprintln!(
                "hyperstor-meta: metadata server {id} silent for {} s: no longer listed",
                silent.as_secs()
            );
            map.fsmeta.remove(id);
        }
        if !gone.is_empty() {
            map.epoch += 1;
        }
    }

    /// Sets how long a metadata server may be silent (tests).
    pub fn set_fsmeta_silent(&self, d: Duration) {
        self.fsmeta_silent.set(d);
    }

    /// Whether every storage node that is up speaks `version` or later, by
    /// the `Hello` its push connection began with, or one of its own in
    /// mode `off`, where push connections say none; or why not. A device
    /// not heard from yet is asked, for the next try.
    fn nodes_read(&self, version: u16) -> Result<(), NotRead> {
        const PROBED_FOR: Duration = Duration::from_secs(60);
        let map = self.map.borrow();
        let conns = self.conns.borrow();
        let probed = self.probed.borrow();
        let mut unknown = Vec::new();
        for d in map.devices.values() {
            if !map.nodes.get(&d.node).is_some_and(|n| n.up) {
                continue;
            }
            let speaks = conns
                .get(&d.addr)
                .filter(|c| !c.is_dead())
                .map(|c| c.version())
                .filter(|v| *v > 0)
                .or_else(|| {
                    probed
                        .get(&d.addr)
                        .filter(|(_, at)| at.elapsed() < PROBED_FOR)
                        .map(|(v, _)| *v)
                });
            match speaks {
                Some(v) if v >= version => {}
                Some(v) => {
                    return Err(NotRead::Old(format!(
                        "node {} speaks protocol {v}, before {version}: upgrade it first",
                        d.node
                    )));
                }
                None => unknown.push(d.addr),
            }
        }
        drop((map, conns, probed));
        if unknown.is_empty() {
            return Ok(());
        }
        let n = unknown.len();
        let tls = {
            let mode = self.map.borrow().data_tls;
            self.tls
                .borrow()
                .as_ref()
                .filter(|_| mode != DataTls::Off)
                .map(|t| t.calling(mode == DataTls::Require))
        };
        for addr in unknown {
            let (probed, tls) = (self.probed.clone(), tls.clone());
            hyperstor_reactor::spawn(async move {
                let hello = hyperstor_proto::Msg::Hello {
                    min_version: hyperstor_proto::OLDEST_VERSION,
                    max_version: hyperstor_proto::VERSION,
                    id: 0,
                    instance: 0,
                };
                if let Ok((c, _)) = hyperstor_rpc::Conn::open(
                    addr,
                    hyperstor_rpc::CONNECT_TIMEOUT,
                    &hello,
                    tls.as_ref(),
                )
                .await
                {
                    probed
                        .borrow_mut()
                        .insert(addr, (c.version(), Instant::now()));
                    c.kill();
                }
            });
        }
        Err(NotRead::Asking(format!(
            "asking {n} storage device(s) which protocol they speak"
        )))
    }

    /// [`Self::nodes_read`], waiting up to `wait` for the devices not
    /// heard from yet to answer.
    async fn nodes_speak(&self, version: u16, wait: Duration) -> Result<(), String> {
        let t0 = Instant::now();
        loop {
            match self.nodes_read(version) {
                Ok(()) => return Ok(()),
                Err(NotRead::Asking(_)) if t0.elapsed() < wait => {
                    hyperstor_reactor::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => return Err(e.to_string()),
            }
        }
    }

    /// Drops a served connection whose caller showed a revoked
    /// certificate (D384), saying so in the log.
    fn refuse_revoked(&self, s: &hyperstor_reactor::net::TcpStream, p: &hyperstor_rpc::tls::Peer) {
        eprintln!(
            "hyperstor-meta: {} at {} shows the revoked certificate {}: connection dropped",
            p.who.uri(),
            s.peer_addr().map_or("?".into(), |a| a.to_string()),
            p.serial
        );
        let _ = s.shutdown();
    }

    /// Gives this member its identity on the data path (D373).
    pub fn set_tls(&self, tls: hyperstor_rpc::TlsIdentity) {
        *self.tls.borrow_mut() = Some(tls);
    }

    /// What this member answers `StartTls` with on a connection to its
    /// address `local`: nothing without an identity or in mode `off`.
    pub fn answering_tls(&self, local: Option<SocketAddr>) -> hyperstor_rpc::AnswererTls {
        let map = self.map.borrow();
        let encrypt = local.is_some_and(|a| map.encrypts(a.ip()));
        self.tls
            .borrow()
            .as_ref()
            .filter(|_| map.data_tls != DataTls::Off)
            .map(|t| t.answering(encrypt, map.data_tls == DataTls::Require))
    }

    /// Whether the cluster may go to mode `require` (D373, D377), or
    /// why not. This member and every storage node that is up must hold
    /// a certificate and run a build that refuses by it: a node that
    /// didn't would be cut off by its peers, or would go on serving
    /// anyone.
    ///
    /// Each node is asked now, on a new connection: `Hello` gives its
    /// build, and the handshake shows whether it holds a certificate. A
    /// kept connection wouldn't say: one opened as the mode turned to
    /// `allow` may have reached a node still in `off`, which refused TLS.
    /// The new connections replace the kept ones, so maps are pushed
    /// authenticated from here on.
    async fn may_require(self: &Rc<Self>) -> Result<(), String> {
        let Some(tls) = self.tls.borrow().as_ref().map(|t| t.calling(false)) else {
            return Err("this map service member holds no certificate for the data path".into());
        };
        let targets: Vec<(u32, SocketAddr)> = {
            let map = self.published.borrow();
            if map.data_tls == DataTls::Off || self.map.borrow().data_tls == DataTls::Off {
                return Err(
                    "set the mode to allow first: nodes authenticate each other there, and `require` is refused until all do"
                        .into(),
                );
            }
            map.devices
                .values()
                .filter(|d| map.nodes.get(&d.node).is_some_and(|n| n.up))
                .map(|d| (d.node, d.addr))
                .collect()
        };
        let asked: Vec<_> = targets
            .into_iter()
            .map(|(node, addr)| {
                let (me, tls) = (self.clone(), tls.clone());
                let task = hyperstor_reactor::spawn(async move {
                    let hello = hyperstor_proto::Msg::Hello {
                        min_version: hyperstor_proto::OLDEST_VERSION,
                        max_version: hyperstor_proto::VERSION,
                        id: 0,
                        instance: 0,
                    };
                    let (c, _) = hyperstor_rpc::Conn::open(
                        addr,
                        hyperstor_rpc::CONNECT_TIMEOUT,
                        &hello,
                        Some(&tls),
                    )
                    .await
                    .ok()?;
                    hyperstor_client::expected_peer(&me.published.borrow(), addr, &c).ok()?;
                    let state = (c.version(), c.peer().is_some());
                    if let Some(old) = me.conns.borrow_mut().insert(addr, c) {
                        old.kill();
                    }
                    Some(state)
                });
                (node, task)
            })
            .collect();
        let (mut silent, mut old, mut bare) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for (node, task) in asked {
            match task.await {
                None => silent.insert(node),
                Some((v, _)) if v < hyperstor_proto::AUTHZ_VERSION => old.insert(node),
                Some((_, false)) => bare.insert(node),
                Some(_) => false,
            };
        }
        let list = |s: &BTreeSet<u32>| {
            s.iter()
                .map(|n| n.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        if !old.is_empty() {
            return Err(format!(
                "storage node(s) {} run a build from before `require`: upgrade them first",
                list(&old)
            ));
        }
        if !bare.is_empty() {
            return Err(format!(
                "storage node(s) {} hold no certificate (hyperstord --identity): they would be cut off",
                list(&bare)
            ));
        }
        if !silent.is_empty() {
            return Err(format!(
                "storage node(s) {} are up and didn't answer, or showed another's certificate: try again once they answer",
                list(&silent)
            ));
        }
        Ok(())
    }

    /// Whether sessions may be encrypted (D405, D414), or why not, in
    /// mode `mode`: the mode is `allow` or `require` already, so nodes
    /// take TLS; this member's kernel has TLS; and every storage node
    /// that is up runs a build that keeps sessions, and so reads the
    /// map's format 25, and keeps one now. Each is asked its build with
    /// a `Hello` on a connection of its own, then asked to keep an
    /// encrypted session on another: one whose kernel lacks the `tls`
    /// module drops it (Linux loads the module only for a process with
    /// CAP_NET_ADMIN, which the services lack).
    async fn may_encrypt(self: &Rc<Self>, mode: DataTls) -> Result<(), String> {
        let Some(tls) = self
            .tls
            .borrow()
            .as_ref()
            .map(|t| t.calling(false).encrypting(true))
        else {
            return Err("this map service member holds no certificate for the data path".into());
        };
        if mode == DataTls::Off || self.map.borrow().data_tls == DataTls::Off {
            return Err(
                "set the mode to allow first: encryption is turned on once nodes take TLS, and each is tried"
                    .into(),
            );
        }
        // Nodes take TLS once they have a map in `allow`.
        if self.published.borrow().data_tls == DataTls::Off {
            return Err(
                "the map in mode allow isn't published yet, so nodes don't take TLS: try again in a moment"
                    .into(),
            );
        }
        if !hyperstor_rpc::ktls::available() {
            return Err(
                "this map service member's kernel has no TLS loaded: modprobe tls (hyperstor-install loads it)"
                    .into(),
            );
        }
        // A node whose map is older than this one may not be in `allow`
        // yet, and then refuses TLS: it is asked again, not blamed (#515).
        let epoch = self.published.borrow().epoch;
        let targets: Vec<(u32, SocketAddr)> = {
            let map = self.published.borrow();
            map.devices
                .values()
                .filter(|d| map.nodes.get(&d.node).is_some_and(|n| n.up))
                .map(|d| (d.node, d.addr))
                .collect()
        };
        let asked: Vec<_> = targets
            .into_iter()
            .map(|(node, addr)| {
                let tls = tls.clone();
                let task = hyperstor_reactor::spawn(async move {
                    let hello = hyperstor_proto::Msg::Hello {
                        min_version: hyperstor_proto::OLDEST_VERSION,
                        max_version: hyperstor_proto::VERSION,
                        id: 0,
                        instance: 0,
                    };
                    let (c, answer) = hyperstor_rpc::Conn::open(
                        addr,
                        hyperstor_rpc::CONNECT_TIMEOUT,
                        &hello,
                        None,
                    )
                    .await
                    .ok()?;
                    let v = c.version();
                    c.kill();
                    if v < hyperstor_proto::ENCRYPT_VERSION {
                        return Some((v, Kept::Yes));
                    }
                    // Kept, and a ping answered through it: a node that
                    // failed to hand the session to its kernel has
                    // dropped it by then (closed, not slow). One that
                    // is slow to answer on a loaded host is only silent.
                    let kept = match hyperstor_rpc::Conn::open(
                        addr,
                        hyperstor_rpc::CONNECT_TIMEOUT,
                        &hello,
                        Some(&tls),
                    )
                    .await
                    {
                        Ok((c, _)) => {
                            let encrypted = c.encrypted();
                            let ping = c
                                .call_within(
                                    &hyperstor_proto::Msg::Ping,
                                    &[],
                                    hyperstor_rpc::CONNECT_TIMEOUT,
                                )
                                .await;
                            c.kill();
                            match ping {
                                Err(hyperstor_rpc::RpcError::Timeout) => Kept::NoAnswer,
                                Ok(_) if encrypted => Kept::Yes,
                                _ => Kept::Dropped,
                            }
                        }
                        Err(hyperstor_rpc::RpcError::Timeout) => Kept::NoAnswer,
                        Err(_) => Kept::Dropped,
                    };
                    let behind = match answer {
                        hyperstor_proto::Msg::HelloOk { map_epoch, .. } => map_epoch < epoch,
                        _ => false,
                    };
                    Some((v, kept.or_behind(behind)))
                });
                (node, task)
            })
            .collect();
        let (mut silent, mut old, mut plain, mut behind) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (node, task) in asked {
            match task.await {
                None | Some((_, Kept::NoAnswer)) => silent.push(node.to_string()),
                Some((v, _)) if v < hyperstor_proto::ENCRYPT_VERSION => old.push(node.to_string()),
                Some((_, Kept::Dropped)) => plain.push(node.to_string()),
                Some((_, Kept::Behind)) => behind.push(node.to_string()),
                Some((_, Kept::Yes)) => {}
            }
        }
        if !old.is_empty() {
            return Err(format!(
                "storage node(s) {} run a build that can't encrypt sessions: upgrade them first",
                old.join(", ")
            ));
        }
        if !plain.is_empty() {
            return Err(format!(
                "storage node(s) {} couldn't keep an encrypted session: their kernel needs the tls module (modprobe tls; hyperstor-install check)",
                plain.join(", ")
            ));
        }
        if !silent.is_empty() {
            return Err(format!(
                "storage node(s) {} are up and didn't answer: try again once they answer",
                silent.join(", ")
            ));
        }
        if !behind.is_empty() {
            return Err(format!(
                "storage node(s) {} haven't this map yet, so may not take TLS: try again in a moment",
                behind.join(", ")
            ));
        }
        Ok(())
    }

    /// Sets the data path's TLS mode (D373; 30-data-path-tls.md §33.4),
    /// and with `encrypt` whether sessions stay encrypted on networks not
    /// marked trusted (D405): the working map's epoch, and the mode and
    /// the switch before. Connections already open stay as they are; each
    /// new one follows the map, and callers call again a peer they reach
    /// in plaintext where sessions are now encrypted.
    pub async fn set_data_tls(
        self: &Rc<Self>,
        mode: DataTls,
        encrypt: Option<bool>,
    ) -> Result<(u64, DataTls, bool), String> {
        if !self.leads() {
            return Err(self.not_leader());
        }
        // Any mode but `off` is in the map's format 23, which nodes from
        // before the data path's TLS can't read (#668).
        if mode != DataTls::Off && self.map.borrow().data_tls == DataTls::Off {
            self.nodes_speak(hyperstor_proto::TLS_VERSION, Duration::from_secs(5))
                .await
                .map_err(|why| format!("the data path's TLS isn't turned on: {why}"))?;
            if !self.leads() {
                return Err(self.not_leader());
            }
        }
        if mode == DataTls::Require && self.map.borrow().data_tls != DataTls::Require {
            self.may_require().await?;
            if !self.leads() {
                return Err(self.not_leader());
            }
        }
        if encrypt == Some(true) && !self.map.borrow().data_tls_encrypt {
            self.may_encrypt(mode).await?;
            if !self.leads() {
                return Err(self.not_leader());
            }
        }
        let mut map = self.map.borrow_mut();
        let was = (map.data_tls, map.data_tls_encrypt);
        let now = (mode, encrypt.unwrap_or(was.1));
        if was != now {
            (map.data_tls, map.data_tls_encrypt) = now;
            map.epoch += 1;
        }
        Ok((map.epoch, was.0, was.1))
    }

    /// Returns once `dev` can no longer serve `pgs` under an older map.
    async fn fence(
        self: Rc<Self>,
        node: Option<u32>,
        addr: Option<SocketAddr>,
        up: bool,
        pgs: Vec<(u32, u32)>,
        epoch: u64,
    ) {
        use hyperstor_proto::Msg;
        if up && let Some(addr) = addr {
            let asked = async {
                let c = self.conn(addr).await.ok()?;
                c.call(
                    &Msg::Fence {
                        epoch,
                        pgs: pgs.clone(),
                    },
                    &[],
                )
                .await
                .ok()
            };
            if let Ok(Some((Msg::FenceOk, _))) =
                hyperstor_reactor::time::timeout(self.lease, asked).await
            {
                return;
            }
        }
        // No answer: stop renewing the node's lease and wait out the last
        // one granted.
        let Some(node) = node else { return };
        self.fencing.borrow_mut().insert(node);
        loop {
            let last = self.granted.borrow().get(&node).copied();
            let Some(last) = last else { break };
            // Leases run from when the node sent its heartbeat, which is
            // before we granted it; a quarter more covers clock rate drift.
            let until = last + self.lease + self.lease / 4;
            let now = Instant::now();
            if now >= until {
                break;
            }
            sleep(until - now).await;
        }
        self.fencing.borrow_mut().remove(&node);
    }

    #[cfg(test)]
    fn handle(
        &self,
        msg: Result<hyperstor_proto::Msg, hyperstor_proto::FrameError>,
    ) -> hyperstor_proto::Msg {
        self.handle_with(msg, &[])
    }

    /// Answers a request from a storage node or client, with the request's
    /// payload: only a scrub report carries one the map service reads
    /// (D227).
    fn handle_with(
        &self,
        msg: Result<hyperstor_proto::Msg, hyperstor_proto::FrameError>,
        payload: &[u8],
    ) -> hyperstor_proto::Msg {
        use hyperstor_proto::*;
        let detail = (!payload.is_empty())
            .then(|| decode_scrub_detail(payload).ok())
            .flatten();
        let detail = detail.as_ref();
        // Followers serve the map; the rest is the leader's (D72).
        if !self.leads()
            && matches!(
                msg,
                Ok(Msg::Heartbeat { .. }
                    | Msg::PeerDown { .. }
                    | Msg::EndpointDown { .. }
                    | Msg::BackfillDone { .. }
                    | Msg::DeviceFailed { .. }
                    | Msg::DeviceSpace { .. }
                    | Msg::DeviceKind { .. }
                    | Msg::DeviceFormat { .. }
                    | Msg::DedupBacklog { .. }
                    | Msg::PgSplit { .. }
                    | Msg::CacheRelease { .. }
                    | Msg::LeaderState
                    | Msg::MemberSlow { .. }
                    | Msg::ScrubReport { .. }
                    | Msg::Stuck { .. }
                    | Msg::StuckState
                    | Msg::DriveState
                    | Msg::DeviceSlow { .. }
                    | Msg::SlowState
                    | Msg::BacklogState
                    | Msg::FormatState
                    | Msg::ScrubAges { .. }
                    | Msg::PgUsage { .. }
                    | Msg::PerfReport { .. }
                    | Msg::PortReport { .. }
                    | Msg::Unauthenticated { .. }
                    | Msg::FsHeartbeat { .. }
                    | Msg::FsOwner { .. }
                    | Msg::FsIdmap { .. }
                    | Msg::FsBeat { .. }
                    | Msg::NodeHost { .. })
            )
        {
            return Msg::Error {
                code: Code::NotLeader,
                map_epoch: self.published.borrow().epoch,
                detail: self.leader_hint(),
            };
        }
        match msg {
            Ok(Msg::Hello { .. }) => Msg::HelloOk {
                version: VERSION,
                node: 0,
                map_epoch: self.published.borrow().epoch,
            },
            // Its host (D261): the map service grants no leases.
            // A client shows its capabilities to every peer it connects
            // to; the map service serves no objects and keeps none.
            Ok(Msg::Host { .. } | Msg::Capability { .. }) => Msg::Noted {
                map_epoch: self.published.borrow().epoch,
            },
            Ok(Msg::GetMap { have_epoch }) => {
                let m = self.published.borrow();
                Msg::Map {
                    epoch: m.epoch,
                    // Nothing new: an empty map body saves the encoding.
                    map: if have_epoch >= m.epoch {
                        Vec::new()
                    } else {
                        m.encode()
                    },
                }
            }
            // A node not heard from since this member started serving is
            // still starting: it heartbeats only once every device is
            // open (I188), and answers no pings until then. Its silence
            // isn't news; the heartbeat timeout covers one that never
            // comes up (I198).
            Ok(Msg::PeerDown { peer, .. }) if !self.beats.borrow().contains_key(&peer) => {
                Msg::PeerDownOk
            }
            // About an endpoint the map has (D210); a node not heard from
            // yet reports nothing, as for `PeerDown`.
            Ok(Msg::EndpointDown { reporter, addr }) => {
                if self.beats.borrow().contains_key(&reporter)
                    && self.map.borrow().endpoint_device(addr).is_some()
                {
                    self.endpoint_reports
                        .borrow_mut()
                        .entry(addr)
                        .or_default()
                        .insert(reporter, Instant::now());
                }
                Msg::PeerDownOk
            }
            Ok(Msg::PeerDown { reporter, peer }) => {
                self.reports
                    .borrow_mut()
                    .entry(peer)
                    .or_default()
                    .insert(reporter, Instant::now());
                Msg::PeerDownOk
            }
            Ok(Msg::Heartbeat { node }) => {
                let now = Instant::now();
                self.beats.borrow_mut().insert(node, now);
                let lease_ms = if self.fencing.borrow().contains(&node)
                    || self.suspect.borrow().contains(&node)
                {
                    0
                } else {
                    self.granted.borrow_mut().insert(node, now);
                    self.lease.as_millis() as u32
                };
                Msg::HeartbeatOk {
                    map_epoch: self.published.borrow().epoch,
                    lease_ms,
                }
            }
            Ok(Msg::BackfillDone {
                pool,
                pg,
                pg_epoch,
                device,
            }) => {
                // A marked PG's acting set only shrinks until it flips
                // (D187): a member that joined would hold the PG without
                // what moved to its sibling. Backfill tries again after.
                let marked = self
                    .map
                    .borrow()
                    .pools
                    .get(&pool)
                    .is_some_and(|p| p.split.as_ref().is_some_and(|s| s.marked.contains(&pg)));
                let ok = !marked
                    && self
                        .map
                        .borrow_mut()
                        .backfill_done(pool, pg, pg_epoch, device);
                let epoch = self.map.borrow().epoch;
                if ok {
                    Msg::BackfillOk { map_epoch: epoch }
                } else {
                    Msg::Error {
                        code: Code::StaleMap,
                        map_epoch: epoch,
                        detail: "PG changed since the backfill started".into(),
                    }
                }
            }
            Ok(Msg::Ping) => Msg::Pong,
            Ok(Msg::PortReport { node, ports }) => {
                if self.beats.borrow().contains_key(&node) {
                    self.fabric.borrow_mut().note(node, ports, Instant::now());
                }
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            // Who a device serves without a certificate (§33.4): its
            // whole list each time, kept by the leader in memory.
            Ok(Msg::Unauthenticated { device, mut peers }) => {
                peers.truncate(UNAUTHENTICATED_MAX);
                peers.retain(|(a, _)| a.len() <= 64);
                self.unauthenticated
                    .borrow_mut()
                    .insert(device, (Instant::now(), peers));
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            // D348: a node's host name, kept with the map once it changes.
            Ok(Msg::NodeHost { node, name }) => {
                if !crate::realms::valid_host(&name) {
                    return Msg::Error {
                        code: Code::Invalid,
                        map_epoch: self.published.borrow().epoch,
                        detail: format!(
                            "host name {name:?}: 1 to 64 letters, digits, '.', '-' and '_'"
                        ),
                    };
                }
                let mut map = self.map.borrow_mut();
                if map.nodes.contains_key(&node) && map.host_names.get(&node) != Some(&name) {
                    map.host_names.insert(node, name);
                    map.epoch += 1;
                }
                drop(map);
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            Ok(Msg::FsHeartbeat { id, addr }) => self.fs_heartbeat(id, &addr),
            Ok(Msg::FsBeat { id, addr, rooms }) => match self.fs_heartbeat(id, &addr) {
                Msg::Noted { map_epoch } => {
                    let (version, all) = &*self.fs_rooms.borrow();
                    Msg::FsBeatOk {
                        map_epoch,
                        version: *version,
                        rooms: if *version == rooms {
                            Vec::new()
                        } else {
                            all.clone()
                        },
                    }
                }
                m => m,
            },
            Ok(Msg::FsOwner { name, groups }) => self.fs_owner(&name, &groups),
            Ok(Msg::FsIdmap {
                tenant,
                project,
                fs,
            }) => self.fs_idmap(tenant, project, &fs),
            Ok(Msg::PerfReport { report }) => {
                self.perf.borrow_mut().note(report);
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            Ok(Msg::PgUsage { device, full, pgs }) => Msg::PgUsageOk {
                known: self.note_usage(device, full, &pgs),
            },
            // A device the engine can no longer write: out at once, without
            // waiting for the down-out interval (09-replication.md §15).
            Ok(Msg::DeviceFailed { device }) => {
                let mut map = self.map.borrow_mut();
                if map.fail_device(device) {
                    eprintln!("hyperstor-meta: device {device} failed; placing its PGs elsewhere");
                    map.recompute();
                }
                Msg::Noted {
                    map_epoch: map.epoch,
                }
            }
            // A fence for an epoch newer than this leader's map was left
            // by a leader that never published it (a change it couldn't
            // commit before it lost the lead): nothing lifts it until a
            // map that new comes, so this map takes that epoch (I276).
            // Raising the epoch is always safe; an epoch a past leader did
            // commit is in this map already.
            Ok(Msg::Stuck { device, pgs }) => {
                let fence = pgs.iter().map(|&(_, _, e)| e).max().unwrap_or(0);
                {
                    let mut map = self.map.borrow_mut();
                    if fence > map.epoch {
                        eprintln!(
                            "hyperstor-meta: device {device} holds a fence for map epoch {fence}, past this leader's {}: the map takes that epoch",
                            map.epoch
                        );
                        map.epoch = fence;
                    }
                }
                self.stuck
                    .borrow_mut()
                    .insert(device, (Instant::now(), pgs));
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            Ok(Msg::StuckState) => Msg::StuckStateOk {
                stuck: self.stuck_now(Instant::now()),
            },
            // Reads past the timeout (D543): failed only when slow
            // alone for the grace; while most devices are slow, none is.
            Ok(Msg::DeviceSlow { device }) => {
                let now = Instant::now();
                let mut map = self.map.borrow_mut();
                let first = !self.slow.borrow().knows(device);
                self.slow.borrow_mut().report(device, now);
                if first {
                    eprintln!("hyperstor-meta: device {device} reports slow reads");
                }
                let v = self.slow.borrow_mut().decide(&map, now);
                let mut changed = false;
                for d in v.fail {
                    if map.fail_device(d) {
                        eprintln!(
                            "hyperstor-meta: device {d} failed: its reads were slow for {} s while most devices' weren't; placing its PGs elsewhere",
                            slow::SLOW_GRACE.as_secs()
                        );
                        changed = true;
                    }
                }
                if first && v.held.contains(&device) {
                    eprintln!(
                        "hyperstor-meta: devices {:?} report slow reads together: the storage under them is slow; failing none while that lasts",
                        v.held
                    );
                }
                if changed {
                    map.recompute();
                }
                Msg::Noted {
                    map_epoch: map.epoch,
                }
            }
            Ok(Msg::BacklogState) => Msg::BacklogStateOk {
                backlogs: self.backlogs_now(Instant::now()),
            },
            Ok(Msg::DedupBacklog { device, pools }) => {
                if self.map.borrow().devices.contains_key(&device) {
                    self.backlogs
                        .borrow_mut()
                        .insert(device, (Instant::now(), pools));
                }
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            Ok(Msg::SlowState) => Msg::SlowStateOk {
                slow: self.slow_now(Instant::now()),
            },
            Ok(Msg::DriveState) => Msg::DriveStateOk {
                drives: self.drives_not_answering(),
            },
            Ok(Msg::FormatState) => Msg::FormatStateOk {
                formats: self.device_formats().into_iter().collect(),
            },
            Ok(Msg::LeaderState) => {
                let v = self.own_view(Instant::now());
                Msg::LeaderStateOk {
                    heard: v
                        .heard
                        .iter()
                        .map(|(n, d)| (*n, d.as_millis() as u64))
                        .collect(),
                    inconsistent: v
                        .inconsistent
                        .iter()
                        .map(|(&(p, g), &k)| (p, g, k))
                        .collect(),
                    flapping: v.flapping.into_iter().collect(),
                    space: v.space.iter().map(|(&d, &(t, f))| (d, t, f)).collect(),
                }
            }
            Ok(Msg::PgSplit {
                pool,
                pg,
                pg_epoch,
                device,
            }) => {
                {
                    // A report from before the PG's last change is stale;
                    // a newer one starts the count again.
                    let mut r = self.split_reports.borrow_mut();
                    let e = r.entry((pool, pg)).or_default();
                    if pg_epoch > e.0 {
                        *e = (pg_epoch, BTreeSet::new());
                    }
                    if pg_epoch == e.0 {
                        e.1.insert(device);
                    }
                }
                self.advance_splits();
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            Ok(Msg::CacheRelease { pool, pg }) => {
                let mut map = self.map.borrow_mut();
                if map.release_cache_pg(pool, pg) {
                    eprintln!(
                        "hyperstor-meta: cache PG {pool}.{pg} written while waiting: it moves now, starting empty"
                    );
                }
                Msg::Noted {
                    map_epoch: map.epoch,
                }
            }
            Ok(Msg::DeviceKind { device, kind }) => {
                if let Some(k) = hyperstor_map::DeviceKind::from_code(kind)
                    && self.map.borrow().devices.contains_key(&device)
                {
                    let known = self.map.borrow().kinds.get(&device) == Some(&k);
                    if !known {
                        self.kind_reports.borrow_mut().insert(device, k);
                        self.apply_kinds();
                    }
                }
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            // D274: a device converted is no longer asked to convert.
            Ok(Msg::DeviceFormat { device, format }) => {
                if self.map.borrow().devices.contains_key(&device) {
                    self.formats.borrow_mut().insert(device, format);
                    let mut map = self.map.borrow_mut();
                    if format >= 2 && map.upgrades.remove(&device) {
                        map.epoch += 1;
                    }
                    // HS22 X4c: on the on-device index's final layout.
                    if format >= INDEX_FORMAT && map.tree_upgrades.remove(&device) {
                        map.epoch += 1;
                    }
                }
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            Ok(Msg::DeviceSpace {
                device,
                total_bytes,
                free_bytes,
            }) => {
                self.space
                    .borrow_mut()
                    .insert(device, (total_bytes, free_bytes));
                self.auto_weights();
                self.note_backfillfull(device, total_bytes, free_bytes);
                self.note_fullness(device, total_bytes, free_bytes);
                Msg::Noted {
                    map_epoch: self.published.borrow().epoch,
                }
            }
            // D91: only the PG's primary, at the PG's current epoch.
            Ok(Msg::MemberSlow {
                reporter,
                pool,
                pg,
                pg_epoch,
                device,
            }) => {
                let mut map = self.map.borrow_mut();
                let from_primary = map.pg(pool, pg).and_then(|i| i.primary()) == Some(reporter);
                // A primary its peers report silent may be the one cut
                // off: its reports wait until that is decided (D40).
                let node = map.devices.get(&reporter).map(|d| d.node);
                let doubted = node.is_some_and(|n| {
                    self.suspect.borrow().contains(&n)
                        || self.reports.borrow().get(&n).is_some_and(|r| !r.is_empty())
                });
                if from_primary && !doubted && map.drop_member(pool, pg, pg_epoch, device) {
                    eprintln!(
                        "hyperstor-meta: device {device} too slow for PG {pool}.{pg}; backfilling it"
                    );
                }
                Msg::Noted {
                    map_epoch: map.epoch,
                }
            }
            Ok(Msg::ScrubReport {
                pool,
                pg,
                unresolved,
            }) => {
                self.scrub_reported(pool, pg, unresolved, detail);
                Msg::Noted {
                    map_epoch: self.map.borrow().epoch,
                }
            }
            Ok(Msg::ScrubAges { pool }) => {
                let records = self.scrubs.borrow();
                let map = self.published.borrow();
                Msg::ScrubAgesOk {
                    pgs: map
                        .pgs
                        .range((pool, 0)..=(pool, u32::MAX))
                        .map(|(&(_, g), _)| {
                            let r = records.get(&(pool, g));
                            (
                                g,
                                r.map_or(0, |r| r.light_at()),
                                r.map_or(0, |r| r.deep_at()),
                            )
                        })
                        .collect(),
                }
            }
            Ok(Msg::Blocklist { .. }) => Msg::Error {
                code: Code::Invalid,
                map_epoch: self.map.borrow().epoch,
                detail: "blocklist requests are answered by `Meta::blocklist`".into(),
            },
            Ok(Msg::FsFloor { .. }) => Msg::Error {
                code: Code::Invalid,
                map_epoch: self.map.borrow().epoch,
                detail: "write floors are answered by `Meta::fs_floor`".into(),
            },
            Ok(Msg::Timestamps { .. }) => Msg::Error {
                code: Code::Invalid,
                map_epoch: self.map.borrow().epoch,
                detail: "timestamp requests are answered by `Meta::timestamps`".into(),
            },
            _ => Msg::Error {
                code: Code::Invalid,
                map_epoch: self.map.borrow().epoch,
                detail: "unsupported request".into(),
            },
        }
    }
}

pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The ports nodes reported, by `NODE/NETDEV`, with the published map.
pub type PortsView = (BTreeMap<String, fabric::Seen>, ClusterMap);

/// Serves the map service on `listener` until the reactor stops.
pub async fn serve(listener: hyperstor_reactor::net::TcpListener, meta: Rc<Meta>) {
    use hyperstor_proto::*;
    use hyperstor_reactor::spawn;
    loop {
        let Ok((s, _)) = listener.accept().await else {
            continue;
        };
        let meta = meta.clone();
        spawn(async move {
            let s = Rc::new(s);
            // Where the caller reached this member: a redirect names the
            // leader's address on the same network (D457).
            let local = s.local_addr().ok();
            let (tx, rx) = hyperstor_reactor::chan::channel::<hyperstor_rpc::Frame>();
            spawn(hyperstor_rpc::writer(s.clone(), rx));
            // Who the caller proved to be (D373), and the map epoch its
            // certificate was last checked against the revoked list at.
            let mut peer: Option<hyperstor_rpc::tls::Peer> = None;
            let mut checked = 0;
            // The caller offered to keep its session (D406).
            let mut offered = false;
            // Logged once it is refused something (D377).
            let mut refused = false;
            loop {
                let (r, hb) = s.read_exact(vec![0; HEADER_LEN]).await;
                if r.is_err() {
                    return;
                }
                let Ok(h) = Header::decode(hb[..].try_into().unwrap()) else {
                    return;
                };
                let (r, body) = s
                    .read_exact(vec![0; (h.body_len + h.payload_len) as usize])
                    .await;
                if r.is_err() {
                    return;
                }
                let msg = Msg::decode(h.kind, &body[..h.body_len as usize]);
                // TLS on this connection (D373): the handshake runs here,
                // before the next frame is read.
                if let Ok(Msg::StartTls | Msg::StartTlsOffer { .. }) = msg {
                    let offer = match msg {
                        Ok(Msg::StartTlsOffer { encrypt }) => Some(encrypt),
                        _ => None,
                    };
                    offered = offer.is_some();
                    let no = Msg::Error {
                        code: hyperstor_proto::Code::Invalid,
                        map_epoch: meta.map.borrow().epoch,
                        detail: "the map service doesn't start TLS: it has no identity, or the cluster's mode is off".into(),
                    };
                    let tls = meta.answering_tls(s.local_addr().ok());
                    match hyperstor_rpc::answer_start_tls(&s, &tx, h.req, &tls, no, offer).await {
                        // A revoked certificate is refused at the
                        // handshake (D384).
                        Ok(Some(p))
                            if hyperstor_client::cert_revoked(&meta.published.borrow(), &p) =>
                        {
                            meta.refuse_revoked(&s, &p);
                            return;
                        }
                        Ok(who) => {
                            checked = meta.published.borrow().epoch;
                            peer = who;
                        }
                        Err(_) => {
                            let _ = s.shutdown();
                            return;
                        }
                    }
                    continue;
                }
                // And once it is revoked later: dropped at its next
                // request, checked once a map.
                if let Some(p) = &peer {
                    let map = meta.published.borrow();
                    if map.epoch != checked {
                        checked = map.epoch;
                        if hyperstor_client::cert_revoked(&map, p) {
                            drop(map);
                            meta.refuse_revoked(&s, p);
                            return;
                        }
                        // In plaintext, where the address is now
                        // encrypted (D405): dropped, and called again.
                        if offered
                            && !p.encrypted
                            && s.local_addr().is_ok_and(|a| map.encrypts(a.ip()))
                        {
                            drop(map);
                            let _ = s.shutdown();
                            return;
                        }
                    }
                }
                // By the caller's certificate (D377), and in `require`
                // only what a connection starts with before one is shown.
                if let Ok(m) = &msg {
                    let map = meta.published.borrow();
                    if let Err(why) = hyperstor_client::may_send(
                        map.data_tls == DataTls::Require,
                        peer.as_ref().map(|p| &p.who),
                        m,
                        &map,
                    ) {
                        if !refused {
                            refused = true;
                            eprintln!(
                                "hyperstor-meta: {} refused: {why}",
                                s.peer_addr().map_or("?".into(), |a| a.to_string())
                            );
                        }
                        let no = Msg::Error {
                            code: hyperstor_proto::Code::Denied,
                            map_epoch: map.epoch,
                            detail: why,
                        };
                        drop(map);
                        if tx.send(encode_frame(h.req, &no, &[]).into()).is_err() {
                            return;
                        }
                        continue;
                    }
                }
                // Answered later, from a task of its own: it waits for the
                // map to reach every node.
                if let Ok(Msg::Blocklist { ids }) = msg {
                    let (meta, tx) = (meta.clone(), tx.clone());
                    spawn(async move {
                        let reply = meta.clone().blocklist(ids).await;
                        let reply = meta.redirect_for(local, reply);
                        let _ = tx.send(encode_frame(h.req, &reply, &[]).into());
                    });
                    continue;
                }
                // Answered later too, as a blocklist is.
                if let Ok(Msg::FsFloor {
                    lineage,
                    branch,
                    epoch,
                }) = msg
                {
                    let (meta, tx) = (meta.clone(), tx.clone());
                    spawn(async move {
                        let reply = meta.clone().fs_floor(lineage, branch, epoch).await;
                        let reply = meta.redirect_for(local, reply);
                        let _ = tx.send(encode_frame(h.req, &reply, &[]).into());
                    });
                    continue;
                }
                // Answered later: the store is written first (D513).
                if let Ok(Msg::KvHold { name, ts }) = msg {
                    let (meta, tx) = (meta.clone(), tx.clone());
                    spawn(async move {
                        let reply = meta.clone().kv_hold_msg(name, ts).await;
                        let reply = meta.redirect_for(local, reply);
                        let _ = tx.send(encode_frame(h.req, &reply, &[]).into());
                    });
                    continue;
                }
                // Answered later: the store may be written first (D512).
                if let Ok(Msg::SafePoint { below, pgs }) = msg {
                    let (meta, tx) = (meta.clone(), tx.clone());
                    spawn(async move {
                        let reply = meta.clone().safe_point(below, pgs).await;
                        let reply = meta.redirect_for(local, reply);
                        let _ = tx.send(encode_frame(h.req, &reply, &[]).into());
                    });
                    continue;
                }
                // Answered later too: the store may be written first.
                if let Ok(Msg::DedupSweep {
                    pool,
                    pgs,
                    bytes,
                    freed,
                }) = msg
                {
                    let (meta, tx) = (meta.clone(), tx.clone());
                    spawn(async move {
                        let reply = meta.clone().dedup_sweep(pool, pgs, bytes, freed).await;
                        let reply = meta.redirect_for(local, reply);
                        let _ = tx.send(encode_frame(h.req, &reply, &[]).into());
                    });
                    continue;
                }
                // Answered later too: a reservation may be made first.
                if let Ok(Msg::Timestamps { count }) = msg {
                    let (meta, tx) = (meta.clone(), tx.clone());
                    spawn(async move {
                        let reply = meta.clone().timestamps(count).await;
                        let reply = meta.redirect_for(local, reply);
                        let _ = tx.send(encode_frame(h.req, &reply, &[]).into());
                    });
                    continue;
                }
                // Answered with a payload: the heads, when they changed (D335).
                if let Ok(Msg::PgSpace {
                    device,
                    full,
                    heads,
                }) = msg
                {
                    let (reply, payload) =
                        meta.pg_space(device, full, heads, &body[h.body_len as usize..]);
                    let reply = meta.redirect_for(local, reply);
                    if tx
                        .send(encode_frame(h.req, &reply, &payload).into())
                        .is_err()
                    {
                        return;
                    }
                    continue;
                }
                let reply =
                    meta.redirect_for(local, meta.handle_with(msg, &body[h.body_len as usize..]));
                if tx.send(encode_frame(h.req, &reply, &[]).into()).is_err() {
                    return;
                }
            }
        });
    }
}

/// Checks a pool's class set (24-pools-and-devices.md §27.3, §27.4;
/// D172): its devices that are in must span at least as many failure
/// domains as `pool` keeps copies, and its classes may hold hard disks and
/// flash both only when forced or for a cache pool. Returns whether they
/// mix.
/// A pool's name is 1 to 64 characters, without spaces, and doesn't
/// start with a dot. Why: names with a dot are the system's (`.meta`).
pub(crate) fn check_pool_name(name: &str) -> Result<(), String> {
    if name.is_empty()
        || name.len() > 64
        || name.starts_with('.')
        || name.contains(char::is_whitespace)
    {
        return Err(format!(
            "{name:?}: a pool's name is 1 to 64 characters, without spaces, not starting with a dot"
        ));
    }
    Ok(())
}

fn check_class_set(map: &ClusterMap, pool: &PoolInfo, force: bool) -> Result<bool, String> {
    use hyperstor_placement::Domain;
    let what = || {
        let mut w = if pool.classes.is_empty() {
            "any".to_string()
        } else {
            pool.classes.join(",")
        };
        for d in &pool.added {
            w.push_str(&format!(" +{d}"));
        }
        for d in &pool.removed {
            w.push_str(&format!(" -{d}"));
        }
        w
    };
    let mixed = mixes_disks_and_flash(map, pool);
    if mixed && !force && pool.kind != PoolKind::Cache {
        return Err(format!(
            "devices {} hold hard disks and flash: a write would wait for the slowest copy; --force allows it",
            what()
        ));
    }
    let domains = domains(map, pool);
    if domains < pool.size as usize {
        return Err(format!(
            "the devices of classes {} span {} {}(s); pool {} keeps {} copies",
            what(),
            domains,
            match pool.domain {
                Domain::Device => "device",
                Domain::Host => "host",
                Domain::Rack => "rack",
            },
            pool.id,
            pool.size
        ));
    }
    Ok(mixed)
}

/// How many failure domains, at `pool`'s level, its devices in placement
/// span: at most this many copies of a PG can be placed.
fn domains(map: &ClusterMap, pool: &PoolInfo) -> usize {
    use hyperstor_placement::Domain;
    map.devices
        .values()
        .filter(|d| d.up_in && pool.uses(d))
        .map(|d| match pool.domain {
            Domain::Device => d.id,
            Domain::Host => d.node,
            Domain::Rack => map.nodes.get(&d.node).map_or(0, |n| n.rack),
        })
        .collect::<BTreeSet<u32>>()
        .len()
}

/// About 100 PGs per device a pool may use, counting each copy
/// (24-pools-and-devices.md §27.5): what its devices call for.
pub fn target_pgs(devices: usize, copies: u8) -> u32 {
    (devices * 100 / copies.max(1) as usize) as u32
}

/// Whether the autoscaler doubles a pool of `pg_count` PGs on `devices`
/// devices (D184): when they call for at least twice as many, up to
/// 65,536.
pub fn autoscale_wants(devices: usize, copies: u8, pg_count: u32) -> bool {
    pg_count < 1 << 16 && target_pgs(devices, copies) >= pg_count.saturating_mul(2)
}

/// The PG count a new pool gets when none is given (24-pools-and-devices.md
/// §27.5): about 100 PGs per device it may use, counting each copy, as a
/// power of two, at least 8.
pub fn default_pg_count(devices: usize, copies: u8) -> u32 {
    let want = (devices * 100 / (copies.max(1) as usize)).max(8) as u32;
    want.next_power_of_two().min(1 << 16)
}

/// Whether `classes` hold hard disks and flash both (D172, D179): `file`
/// mixes with any kind, and a class whose devices haven't reported a kind
/// counts as neither.
pub fn mixes_disks_and_flash(map: &ClusterMap, pool: &PoolInfo) -> bool {
    use hyperstor_map::DeviceKind;
    // A pool without classes uses every device, as pools made before class
    // sets do (D171): the rule is about the sets operators choose.
    if pool.classes.is_empty() {
        return false;
    }
    // The kinds of the devices it uses, and of a class named after a kind
    // that has no device yet.
    let mut kinds: Vec<DeviceKind> = map
        .devices
        .values()
        .filter(|d| pool.uses(d))
        .filter_map(|d| map.kinds.get(&d.id).copied())
        .collect();
    kinds.extend(
        pool.classes
            .iter()
            .filter(|c| map.class_kind(c, None).is_none())
            .filter_map(|c| DeviceKind::from_name(c)),
    );
    kinds.contains(&DeviceKind::Hdd)
        && kinds
            .iter()
            .any(|k| matches!(k, DeviceKind::Nvme | DeviceKind::Ssd))
}

/// A device class: 1 to 32 lowercase letters, digits and dashes
/// (`nvme`, `nvme-qlc`), as labels are (24-pools-and-devices.md §27.2.4).
pub fn valid_class(c: &str) -> bool {
    (1..=32).contains(&c.len())
        && c.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Why [`Meta::nodes_read`] can't say every node is new enough yet.
enum NotRead {
    /// A node speaks an older protocol.
    Old(String),
    /// Some devices haven't said which protocol they speak; they are
    /// being asked.
    Asking(String),
}

impl std::fmt::Display for NotRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotRead::Old(why) | NotRead::Asking(why) => f.write_str(why),
        }
    }
}

#[cfg(test)]
mod tests {

    /// #515: only a node whose map is current is blamed for dropping an
    /// encrypted session; one behind is asked again, and a slow one is
    /// only silent.
    #[test]
    fn a_drop_by_a_node_behind_is_asked_again() {
        assert_eq!(Kept::Dropped.or_behind(true), Kept::Behind);
        assert_eq!(Kept::Dropped.or_behind(false), Kept::Dropped);
        assert_eq!(Kept::Yes.or_behind(true), Kept::Yes);
        assert_eq!(Kept::NoAnswer.or_behind(true), Kept::NoAnswer);
    }
    use super::*;
    use hyperstor_placement::Domain;

    /// A change of a network that names neither its transports nor its
    /// traffic class (a service level, or a DSCP value and a priority)
    /// keeps them (13-protocol.md §13.2): the web UI sends neither, and
    /// `hsctl network set` only those given.
    #[test]
    fn a_network_change_keeps_what_it_doesnt_name_of_its_transports() {
        use hyperstor_map::{NetworkDef, Transports};
        let def = || NetworkDef::parse("data", false, "subnet 192.0.2.0/24").unwrap();
        let ib3 = def().carried_by("tcp,ib", 3).unwrap();
        let keep = Carriage::default();
        let named = |t: Option<&str>, l: Option<u32>| Carriage {
            transports: t.map(str::to_string),
            service_level: l,
            ..Carriage::default()
        };
        // A new network: tcp, level 0.
        let new = keep.onto(def(), None).unwrap();
        assert_eq!((new.transports, new.service_level), (Transports::TCP, 0));
        // A change of its trust alone: as it was.
        let trusted = NetworkDef::parse("data", true, "subnet 192.0.2.0/24").unwrap();
        let kept = keep.onto(trusted, Some(&ib3)).unwrap();
        assert_eq!(
            (kept.trusted, kept.transports, kept.service_level),
            (true, Transports::TCP_IB, 3)
        );
        // The level alone, or the transports alone.
        let l5 = named(None, Some(5)).onto(def(), Some(&ib3)).unwrap();
        assert_eq!((l5.transports, l5.service_level), (Transports::TCP_IB, 5));
        let tcp = named(Some("tcp"), None).onto(def(), Some(&ib3)).unwrap();
        assert_eq!((tcp.transports, tcp.service_level), (Transports::TCP, 0));
        // What can't be is still refused.
        assert!(named(Some("tcp"), Some(3)).onto(def(), Some(&ib3)).is_err());
        assert!(named(None, Some(16)).onto(def(), Some(&ib3)).is_err());
        assert!(named(None, Some(3)).onto(def(), None).is_err());
        // The same of a RoCE network's DSCP value and priority: kept
        // when unnamed, each changed alone, gone with `roce`.
        let roce = def()
            .carried_by("tcp,roce", 0)
            .and_then(|d| d.in_class(26, 3))
            .unwrap();
        let class = |d: Option<u32>, p: Option<u32>| Carriage {
            dscp: d,
            priority: p,
            ..Carriage::default()
        };
        let of = |n: &NetworkDef| (n.transports, n.dscp, n.priority);
        let kept = keep.onto(def(), Some(&roce)).unwrap();
        assert_eq!(of(&kept), (Transports::TCP_ROCE, 26, 3));
        let d8 = class(Some(8), None).onto(def(), Some(&roce)).unwrap();
        assert_eq!(of(&d8), (Transports::TCP_ROCE, 8, 3));
        let p1 = class(None, Some(1)).onto(def(), Some(&roce)).unwrap();
        assert_eq!(of(&p1), (Transports::TCP_ROCE, 26, 1));
        let tcp = named(Some("tcp"), None).onto(def(), Some(&roce)).unwrap();
        assert_eq!(of(&tcp), (Transports::TCP, 0, 0));
        // To the other fabric: its own class starts at nothing.
        let ib = named(Some("tcp,ib"), None)
            .onto(def(), Some(&roce))
            .unwrap();
        assert_eq!((of(&ib), ib.service_level), ((Transports::TCP_IB, 0, 0), 0));
        let back = named(Some("tcp,roce"), None)
            .onto(def(), Some(&ib3))
            .unwrap();
        assert_eq!(
            (of(&back), back.service_level),
            ((Transports::TCP_ROCE, 0, 0), 0)
        );
        assert!(class(Some(64), None).onto(def(), Some(&roce)).is_err());
        assert!(class(None, Some(8)).onto(def(), Some(&roce)).is_err());
        assert!(class(Some(26), None).onto(def(), Some(&ib3)).is_err());
        assert!(class(Some(26), None).onto(def(), None).is_err());
    }

    /// D229: a PG asked to scrub isn't asked again for a while, unless deep
    /// after only light; a light ask finds a deep one standing for it.
    #[test]
    fn a_deep_scrub_is_asked_for_after_a_light_one() {
        let mut asked = HashMap::new();
        let (k, t) = ((1, 7), Instant::now());
        assert!(ask_scrub_now(&mut asked, k, false, t));
        assert!(!ask_scrub_now(&mut asked, k, false, t));
        assert!(ask_scrub_now(&mut asked, k, true, t));
        assert!(!ask_scrub_now(&mut asked, k, true, t));
        assert!(!ask_scrub_now(&mut asked, k, false, t));
        let later = t + SCRUB_ASK_AGAIN;
        assert!(ask_scrub_now(&mut asked, k, false, later));
        assert!(ask_scrub_now(&mut asked, (1, 8), true, t));
    }

    /// I471 (#479): a PG its primary didn't take is asked for again
    /// SCRUB_RETRY after, not SCRUB_ASK_AGAIN; a newer ask stands.
    #[test]
    fn a_scrub_ask_not_taken_is_asked_again_soon() {
        let mut asked = HashMap::new();
        // Dated far enough from the process's start to date back.
        let t = Instant::now() + SCRUB_ASK_AGAIN;
        let (a, b) = ((1, 7), (1, 8));
        assert!(ask_scrub_now(&mut asked, a, true, t));
        assert!(ask_scrub_now(&mut asked, b, false, t));
        let noted: Vec<_> = [a, b].iter().map(|k| (*k, asked[k])).collect();
        // b is asked deep meanwhile: that ask isn't the one not taken.
        assert!(ask_scrub_now(&mut asked, b, true, t));
        retry_scrub_soon(&mut asked, &noted);
        assert!(!ask_scrub_now(&mut asked, a, true, t + SCRUB_RETRY / 2));
        assert!(ask_scrub_now(&mut asked, a, true, t + SCRUB_RETRY));
        assert!(asked[&a].1, "still a deep ask");
        assert!(!ask_scrub_now(&mut asked, b, true, t + SCRUB_RETRY));
        // Too soon after start to date back: asked again at the next look.
        let mut fresh = HashMap::new();
        let early = Instant::now();
        if early.checked_sub(SCRUB_ASK_AGAIN).is_none() {
            assert!(ask_scrub_now(&mut fresh, a, false, early));
            let n = vec![(a, fresh[&a])];
            retry_scrub_soon(&mut fresh, &n);
            assert!(ask_scrub_now(&mut fresh, a, false, early));
        }
    }

    /// Hosts that join (19-administration.md §23.4.2) are added down, get the
    /// next node number, grow `.meta`, and get their node back when they
    /// join again with the same addresses.
    #[test]
    fn joined_hosts_are_added_to_an_empty_map() {
        let m = parse_cluster("cluster 3\npool 1 vol replicated size 3 min 2 pgs 16 domain host\n")
            .unwrap();
        assert!(m.nodes.is_empty());
        let meta = Meta::new(m);
        let addr = |p: u16| -> SocketAddr { format!("127.0.0.1:{p}").parse().unwrap() };
        assert_eq!(meta.add_node(0, &[addr(9000), addr(9001)]), Ok(0));
        assert_eq!(meta.add_node(1, &[addr(9100)]), Ok(1));
        assert_eq!(meta.add_node(0, &[addr(9200)]), Ok(2));
        let map = meta.map.borrow().clone();
        assert_eq!(map.devices.len(), 4);
        assert_eq!(
            (map.nodes[&0].up, map.nodes[&1].rack),
            (false, 1),
            "down until it beats"
        );
        assert_eq!(map.pools[&META_POOL].size, 3, ".meta grows to three copies");
        assert_eq!(map.pools[&META_POOL].min_size, 2);
        // Installed again: the same node; other addresses: refused.
        assert_eq!(meta.add_node(0, &[addr(9100)]), Ok(1));
        assert!(meta.add_node(0, &[addr(9300), addr(9100)]).is_err());
        assert!(meta.add_node(0, &[addr(9100), addr(9000)]).is_err());
        assert!(meta.add_node(0, &[]).is_err());
        let epoch = meta.map.borrow().epoch;
        assert_eq!(meta.add_node(0, &[addr(9100)]), Ok(1));
        assert_eq!(meta.map.borrow().epoch, epoch, "nothing changed");
        // Installed again with a device more (D167): appended, at weight 0.
        assert_eq!(meta.add_node(0, &[addr(9100), addr(9300)]), Ok(1));
        let map = meta.map.borrow().clone();
        let d = &map.devices[&1001];
        assert_eq!((d.addr, d.shard, d.weight), (addr(9300), 1, 0.0));
        assert_eq!(map.nodes[&1].reactors, 2);
    }

    /// D181: a deleted pool leaves the map; `.meta` and a pool that isn't
    /// there are refused; a new pool doesn't get its id.
    #[test]
    fn a_pool_is_deleted_and_its_id_not_given_again() {
        let meta = Meta::new(map());
        assert!(meta.delete_pool(0).unwrap_err().contains(".meta"));
        assert!(meta.delete_pool(9).unwrap_err().contains("no pool 9"));
        let top = *meta.map.borrow().pools.keys().next_back().unwrap();
        meta.delete_pool(top).unwrap();
        assert!(meta.delete_pool(top).unwrap_err().contains("no pool"));
        let m = meta.map.borrow().clone();
        assert!(!m.pools.contains_key(&top) && m.deleted_pools.contains(&top));
        assert_eq!(m.next_pool_id(), top + 1);
    }

    /// §27.3.2: a pool is renamed, unless another has the name or it
    /// starts with a dot; its failure domain changes when its devices
    /// span enough of the new one, and its PGs follow it.
    #[test]
    fn a_pool_is_renamed_and_its_domain_changed() {
        use hyperstor_placement::Domain;
        let meta = Meta::new(map());
        let change = |name: Option<&str>, domain: Option<Domain>| {
            meta.set_pool(
                1,
                PoolChange {
                    name: name.map(str::to_string),
                    domain,
                    ..Default::default()
                },
                false,
            )
        };
        assert!(
            change(None, None)
                .unwrap_err()
                .contains("nothing to change")
        );
        assert!(
            change(Some("ec"), None)
                .unwrap_err()
                .contains("already named ec")
        );
        assert!(
            change(Some(".x"), None)
                .unwrap_err()
                .contains("not starting with a dot")
        );
        let before = meta.map.borrow().epoch;
        let (epoch, _) = change(Some("blocks"), None).unwrap();
        assert!(epoch > before);
        assert_eq!(meta.map.borrow().pools[&1].name, "blocks");
        // Renaming to its own name changes nothing.
        assert_eq!(change(Some("blocks"), None).unwrap().0, epoch);
        // Every node is in rack 0: one rack for 3 copies.
        assert!(
            change(None, Some(Domain::Rack))
                .unwrap_err()
                .contains("span 1 rack(s)")
        );
        change(None, Some(Domain::Device)).unwrap();
        let host_of = |d: u32| d / 1000;
        let shared = |m: &ClusterMap| {
            m.pgs.iter().any(|(k, p)| {
                k.0 == 1 && {
                    let hosts: BTreeSet<u32> = p.up.iter().map(|&d| host_of(d)).collect();
                    hosts.len() < p.up.len()
                }
            })
        };
        assert_eq!(meta.map.borrow().pools[&1].domain, Domain::Device);
        // Back to a host per copy: no PG has two copies on one host.
        change(None, Some(Domain::Host)).unwrap();
        assert!(!shared(&meta.map.borrow()));
        assert!(
            meta.set_pool(
                0,
                PoolChange {
                    name: Some("m".into()),
                    ..Default::default()
                },
                false
            )
            .unwrap_err()
            .contains(".meta")
        );
    }

    /// D180: a device outside a pool's classes is added to it, one of
    /// them removed and taken back; each checked as a class set is (too
    /// few hosts, hard disks with flash unless forced); `.meta` refused.
    #[test]
    fn devices_are_added_to_and_removed_from_a_pool() {
        use hyperstor_map::DeviceKind;
        let meta = Meta::new(map());
        {
            let mut m = meta.map.borrow_mut();
            for n in 0..4u32 {
                m.set_kind(n * 1000, DeviceKind::Nvme);
                m.set_kind(n * 1000 + 1, DeviceKind::Hdd);
            }
            m.recompute();
        }
        meta.set_pool_classes(1, vec!["nvme".into()], false)
            .unwrap();
        let uses = |d: u32| {
            meta.map
                .borrow()
                .pgs
                .iter()
                .any(|(k, p)| k.0 == 1 && p.up.contains(&d))
        };
        assert!(
            meta.set_pool_device(0, 0, false, false)
                .unwrap_err()
                .contains(".meta")
        );
        assert!(
            meta.set_pool_device(1, 99, true, false)
                .unwrap_err()
                .contains("no device 99")
        );
        // An NVMe device out: 3 hosts left for 3 copies.
        meta.set_pool_device(1, 3000, false, false).unwrap();
        assert!(!uses(3000));
        assert_eq!(
            meta.map.borrow().pools[&1]
                .removed
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            [3000]
        );
        assert!(
            meta.set_pool_device(1, 2000, false, false)
                .unwrap_err()
                .contains("span 2 host(s)")
        );
        // A hard disk in: refused unless forced.
        assert!(
            meta.set_pool_device(1, 1, true, false)
                .unwrap_err()
                .contains("--force")
        );
        assert_eq!(
            meta.set_pool_device(1, 1, true, true).map(|r| r.1),
            Ok(true)
        );
        assert!(uses(1) || meta.map.borrow().pools[&1].added.contains(&1));
        // Back as they were.
        meta.set_pool_device(1, 1, false, false).unwrap();
        meta.set_pool_device(1, 3000, true, false).unwrap();
        let m = meta.map.borrow().clone();
        assert!(m.pools[&1].added.is_empty() && m.pools[&1].removed.is_empty());
        drop(m);
        assert!(uses(3000));
    }

    /// D163, D171: a pool is made with its classes, checked as `SetPool`
    /// checks them, the next id and, unless given, about 100 PGs per
    /// device per copy; its PGs are placed on its classes only.
    #[test]
    fn pools_are_made_with_their_classes() {
        use hyperstor_map::DeviceKind;
        let meta = Meta::new(map());
        {
            let mut m = meta.map.borrow_mut();
            for n in 0..4u32 {
                m.set_kind(n * 1000, DeviceKind::Nvme);
                m.set_kind(n * 1000 + 1, DeviceKind::Hdd);
            }
            m.recompute();
        }
        let new = |name: &str, classes: &[&str]| NewPool {
            name: name.into(),
            kind: PoolKind::Replicated,
            size: 3,
            min_size: 2,
            pg_count: None,
            chunk_size: 4 << 20,
            domain: hyperstor_placement::Domain::Host,
            classes: classes.iter().map(|c| c.to_string()).collect(),
            force: false,
            autoscale: true,
            cache_grace: None,
        };
        assert!(
            meta.create_pool(new("fast", &[]))
                .unwrap_err()
                .contains("names its device classes")
        );
        assert!(
            meta.create_pool(new("rbd", &["nvme"]))
                .unwrap_err()
                .contains("already named rbd")
        );
        assert!(meta.create_pool(new(".x", &["nvme"])).is_err());
        assert!(
            meta.create_pool(NewPool {
                min_size: 4,
                ..new("m", &["nvme"])
            })
            .is_err()
        );
        assert!(
            meta.create_pool(NewPool {
                pg_count: Some(100),
                ..new("p", &["nvme"])
            })
            .is_err()
        );
        assert!(
            meta.create_pool(new("bulk", &["nvme", "hdd"]))
                .unwrap_err()
                .contains("--force")
        );
        assert!(
            meta.create_pool(new("none", &["archive"]))
                .unwrap_err()
                .contains("span 0")
        );
        let next = meta.map.borrow().next_pool_id();
        let (id, pgs, _, mixed) = meta.create_pool(new("fast", &["nvme"])).unwrap();
        // 4 NVMe devices, 3 copies: 133 PGs wanted, so 256.
        assert_eq!((id, pgs, mixed), (next, 256, false));
        assert_eq!(default_pg_count(6, 3), 256, "the design's example");
        let m = meta.map.borrow().clone();
        assert_eq!(m.pools[&id].classes, ["nvme"]);
        let on = m.pgs.iter().filter(|(k, _)| k.0 == id);
        assert_eq!(on.clone().count(), 256);
        assert!(
            on.into_iter()
                .all(|(_, p)| p.up.len() == 3 && p.up.iter().all(|d| d % 1000 == 0))
        );
        let (id2, _, _, mixed) = meta
            .create_pool(NewPool {
                force: true,
                ..new("bulk", &["nvme", "hdd"])
            })
            .unwrap();
        assert!(mixed && id2 == id + 1);
    }

    /// D164, D172: a pool's class set is refused for `.meta`, when its
    /// devices span fewer failure domains than the pool's copies, and when
    /// it holds hard disks and flash both unless forced (or a cache pool);
    /// PGs then place only on its classes.
    #[test]
    fn pool_class_sets_are_checked_and_placed_on() {
        use hyperstor_map::DeviceKind;
        let meta = Meta::new(map());
        {
            let mut m = meta.map.borrow_mut();
            // Device 0 of each of the 4 nodes NVMe, device 1 a hard disk.
            for n in 0..4u32 {
                m.set_kind(n * 1000, DeviceKind::Nvme);
                m.set_kind(n * 1000 + 1, DeviceKind::Hdd);
            }
            m.recompute();
        }
        let set = |p: u32, c: &[&str], force: bool| {
            meta.set_pool_classes(p, c.iter().map(|c| c.to_string()).collect(), force)
        };
        assert!(set(0, &["nvme"], false).unwrap_err().contains(".meta"));
        assert!(set(9, &["nvme"], false).unwrap_err().contains("no pool 9"));
        // Only one class spans 4 hosts, enough for 3 copies.
        let (_, mixed) = set(1, &["nvme"], false).unwrap();
        assert!(!mixed);
        let m = meta.map.borrow().clone();
        assert!(
            m.pgs
                .iter()
                .filter(|(k, _)| k.0 == 1)
                .all(|(_, p)| p.up.iter().all(|d| d % 1000 == 0))
        );
        // A class of no device spans nothing.
        assert!(
            set(1, &["archive"], false)
                .unwrap_err()
                .contains("span 0 host(s)")
        );
        // Hard disks and flash: refused, forced, then marked mixed.
        assert!(
            set(1, &["nvme", "hdd"], false)
                .unwrap_err()
                .contains("--force")
        );
        assert_eq!(set(1, &["nvme", "hdd"], true).map(|r| r.1), Ok(true));
        assert_eq!(meta.map.borrow().pools[&1].classes, ["hdd", "nvme"]);
        // Every device again.
        assert_eq!(set(1, &[], false).map(|r| r.1), Ok(false));
        assert!(meta.map.borrow().pools[&1].classes.is_empty());
    }

    /// D178: kinds wait in memory until every device of a node that is up
    /// has reported (a node from before kinds couldn't read the map);
    /// then each device without an operator's class takes its kind, and
    /// an operator can set a class that fits, or go back to the kind.
    #[test]
    fn kinds_are_applied_once_every_live_device_has_reported() {
        use hyperstor_map::DeviceKind;
        use hyperstor_proto::Msg;
        let meta = Meta::new(map());
        let devices: Vec<u32> = meta.map.borrow().devices.keys().copied().collect();
        let report = |d: u32, k: DeviceKind| {
            meta.handle(Ok(Msg::DeviceKind {
                device: d,
                kind: k.code(),
            }))
        };
        let kind = |d: u32| {
            if d.is_multiple_of(1000) {
                DeviceKind::Nvme
            } else {
                DeviceKind::File
            }
        };
        for &d in &devices[1..] {
            report(d, kind(d));
        }
        assert!(meta.map.borrow().kinds.is_empty(), "one hasn't reported");
        // A device of a node that is down doesn't hold the others back.
        let first = devices[0];
        meta.map
            .borrow_mut()
            .nodes
            .get_mut(&(first / 1000))
            .unwrap()
            .up = false;
        report(devices[1], kind(devices[1]));
        assert_eq!(
            meta.map.borrow().kinds.len(),
            devices.len() - 1,
            "applied without the down node's device"
        );
        meta.map
            .borrow_mut()
            .nodes
            .get_mut(&(first / 1000))
            .unwrap()
            .up = true;
        report(first, kind(first));
        let m = meta.map.borrow().clone();
        assert_eq!(m.kinds.len(), devices.len());
        assert!(m.devices.values().all(|d| d.class == kind(d.id).name()));
        // An operator's class, which must fit the kind.
        assert!(meta.set_device_class(1, Some("nvme")).is_err());
        assert_eq!(
            meta.set_device_class(1, Some("scratch")).map(|r| r.1),
            Ok("scratch".into())
        );
        report(1, DeviceKind::File);
        assert_eq!(meta.map.borrow().devices[&1].class, "scratch", "kept");
        assert_eq!(
            meta.set_device_class(1, None).map(|r| r.1),
            Ok("file".into())
        );
        assert!(meta.set_device_class(99, None).is_err());
    }

    /// A device appended to a running node (D167) starts at weight 0, so
    /// nothing moves until it reports; addresses in use, unknown nodes and
    /// bad classes are refused.
    #[test]
    fn a_device_is_added_to_a_node_and_weighted_once_it_reports() {
        let meta = Meta::new(map());
        let addr: SocketAddr = "127.0.0.1:7901".parse().unwrap();
        let before = meta.map.borrow().clone();
        let (id, epoch) = meta.add_device(1, addr, None).unwrap();
        let map = meta.map.borrow().clone();
        assert_eq!(epoch, map.epoch);
        let d = &map.devices[&id];
        assert_eq!(
            (d.node, d.addr, d.weight, d.class.as_str()),
            (1, addr, 0.0, "nvme")
        );
        assert!(
            map.pgs.iter().all(|(k, p)| p.up == before.pgs[k].up),
            "nothing moves before it reports"
        );
        assert!(
            meta.add_device(1, addr, None)
                .unwrap_err()
                .contains("already device")
        );
        assert!(
            meta.add_device(99, "127.0.0.1:7902".parse().unwrap(), None)
                .unwrap_err()
                .contains("no node 99")
        );
        assert!(
            meta.add_device(1, "127.0.0.1:7902".parse().unwrap(), Some("NVMe!"))
                .is_err()
        );
        // Its first report weights it by capacity; PGs move onto it.
        meta.handle(Ok(hyperstor_proto::Msg::DeviceSpace {
            device: id,
            total_bytes: 1 << 40,
            free_bytes: 1 << 40,
        }));
        let map = meta.map.borrow().clone();
        assert_eq!(map.devices[&id].weight, 1.0);
        assert!(map.pgs.values().any(|p| p.up.contains(&id)));
    }

    /// A drain's dry run changes nothing and says what a drain moves; the
    /// drain takes every device of the node out.
    /// §27.5, D187: a split marks clean PGs, at most `SPLITS_AT_ONCE`;
    /// a marked PG flips once every member of its acting set has reported
    /// it split at its epoch (a report at an older epoch doesn't count),
    /// and refuses a member joining by backfill until then; the last flip
    /// doubles the count.
    #[test]
    fn splits_flip_pgs_once_every_member_reports() {
        use hyperstor_proto::Msg;
        let meta = Meta::new(map());
        let n = meta.map.borrow().pools[&1].pg_count;
        let change = |pg_count| PoolChange {
            pg_count: Some(pg_count),
            ..Default::default()
        };
        assert!(
            meta.set_pool(1, change(n + 1), false)
                .unwrap_err()
                .contains("doubles")
        );
        meta.set_pool(1, change(n * 2), false).unwrap();
        assert!(
            meta.set_pool(1, change(n * 2), false)
                .unwrap_err()
                .contains("already")
        );
        let marked = || {
            meta.map.borrow().pools[&1]
                .split
                .as_ref()
                .map(|s| s.marked.clone())
        };
        let first = marked().unwrap();
        assert_eq!(first.len(), SPLITS_AT_ONCE);
        let report = |pg: u32, device: u32, pg_epoch: u64| {
            meta.handle(Ok(Msg::PgSplit {
                pool: 1,
                pg,
                pg_epoch,
                device,
            }))
        };
        let pg = *first.iter().next().unwrap();
        let info = meta.map.borrow().pgs[&(1, pg)].clone();
        // Backfill to it is refused while it is marked.
        assert!(matches!(
            meta.handle(Ok(Msg::BackfillDone {
                pool: 1,
                pg,
                pg_epoch: info.epoch,
                device: 9999,
            })),
            Msg::Error { .. }
        ));
        for (i, d) in info.acting.iter().enumerate() {
            assert!(
                marked().unwrap().contains(&pg),
                "flipped before every member"
            );
            // A report at an older epoch first: not counted.
            report(pg, *d, info.epoch - 1);
            if i + 1 < info.acting.len() {
                report(pg, *d, info.epoch);
            }
        }
        assert!(marked().unwrap().contains(&pg));
        report(pg, *info.acting.last().unwrap(), info.epoch);
        let m = meta.map.borrow().clone();
        let s = m.pools[&1].split.as_ref().unwrap();
        assert!(s.done.contains(&pg) && !s.marked.contains(&pg));
        assert_eq!(s.marked.len(), SPLITS_AT_ONCE, "the next one marked");
        assert_eq!(m.pgs[&(1, pg + n)].acting, info.acting);
        // Every other PG, by every member.
        while let Some(marked) = marked() {
            for pg in marked {
                let i = meta.map.borrow().pgs[&(1, pg)].clone();
                for d in &i.acting {
                    report(pg, *d, i.epoch);
                }
            }
        }
        let p = meta.map.borrow().pools[&1].clone();
        assert_eq!((p.pg_count, p.placement, p.split), (n * 2, n, None));
        // The new PGs move a few at a time (D173), only while the pool's
        // PGs are all clean; no split until they have.
        assert!(
            meta.set_pool(1, change(n * 4), false)
                .unwrap_err()
                .contains("still moving")
        );
        let placement = || meta.map.borrow().pools[&1].placement;
        let settle = || {
            for (k, pg) in meta.map.borrow_mut().pgs.iter_mut() {
                if k.0 == 1 {
                    pg.acting = pg.up.clone();
                }
            }
        };
        settle();
        meta.advance_splits();
        assert_eq!(placement(), n + SPLITS_AT_ONCE as u32);
        // Unclean: wait.
        {
            let mut m = meta.map.borrow_mut();
            let pg = m.pgs.get_mut(&(1, 0)).unwrap();
            pg.acting.rotate_left(1);
        }
        meta.advance_splits();
        assert_eq!(placement(), n + SPLITS_AT_ONCE as u32);
        while placement() < n * 2 {
            settle();
            meta.advance_splits();
        }
        meta.set_pool(1, change(n * 4), false).unwrap();
    }

    /// D174, D184: the autoscaler splits the first pool whose devices
    /// call for at least twice its PGs, one pool at a time, not while a PG
    /// is unclean, never `.meta` nor a pool with autoscale off.
    #[test]
    fn the_autoscaler_grows_one_pool_at_a_time() {
        assert!(autoscale_wants(8, 3, 64) && !autoscale_wants(3, 3, 64));
        assert!(!autoscale_wants(1 << 20, 1, 1 << 16), "at most 65,536");
        let splitting = |meta: &Meta| -> Vec<u32> {
            meta.map
                .borrow()
                .pools
                .values()
                .filter(|p| p.split.is_some())
                .map(|p| p.id)
                .collect()
        };
        let meta = Meta::new(map());
        // Eight devices call for about 266 PGs of pool 1's 64; one PG
        // unclean: nothing.
        meta.map
            .borrow_mut()
            .pgs
            .get_mut(&(2, 0))
            .unwrap()
            .acting
            .rotate_left(1);
        meta.autoscale();
        assert!(splitting(&meta).is_empty());
        meta.map
            .borrow_mut()
            .pgs
            .get_mut(&(2, 0))
            .unwrap()
            .acting
            .rotate_right(1);
        meta.autoscale();
        assert_eq!(splitting(&meta), [1]);
        meta.autoscale();
        assert_eq!(splitting(&meta), [1], "one pool at a time");
        // With autoscale off, pool 2 instead.
        let meta = Meta::new(map());
        let off = PoolChange {
            autoscale: Some(false),
            ..Default::default()
        };
        meta.set_pool(1, off, false).unwrap();
        meta.autoscale();
        assert_eq!(splitting(&meta), [2]);
        assert!(!meta.map.borrow().pools[&1].autoscale);
    }

    /// §27.2.5, D175, D186: a device is taken out to be removed unless a
    /// device taking its data would pass the `full` ratio, or a pool would keep
    /// fewer copies than its `min` (or, unforced, its `size`); it leaves
    /// the map once no PG lists it, its node with its last device, and
    /// neither id is given again.
    #[test]
    fn devices_are_removed_once_no_pg_lists_them() {
        let mut m = map();
        m.pools.get_mut(&2).unwrap().min_size = 2;
        let meta = Meta::new(m);
        assert!(
            meta.remove_device(9, false, true)
                .unwrap_err()
                .contains("no device 9")
        );
        // Every device 94% full, and every PG of pool 1 holding 20 bytes:
        // the devices that take device 3001's PGs would pass 95%.
        for d in meta.map.borrow().devices.keys() {
            meta.space.borrow_mut().insert(*d, (1000, 60));
        }
        let pgs: Vec<(u32, u32, u64)> = (0..64).map(|pg| (1, pg, 20)).collect();
        meta.note_usage(0, false, &pgs);
        let before = meta.map.borrow().clone();
        let e = meta.remove_device(3001, true, false).unwrap_err();
        assert!(e.contains("% full with device 3001's data"), "{e}");
        assert_eq!(*meta.map.borrow(), before, "refused, even forced");
        for d in meta.map.borrow().devices.keys() {
            meta.space.borrow_mut().insert(*d, (1000, 500));
        }
        let dry = meta.remove_device(3001, false, true).unwrap();
        assert_eq!(*meta.map.borrow(), before, "a dry run changes nothing");
        assert!(dry.short.is_empty() && !dry.moves.is_empty());
        assert!(
            dry.space
                .iter()
                .all(|&(_, used, total)| used >= 520 && total == 1000)
        );
        assert_eq!(meta.remove_device(3001, false, false).unwrap(), dry);
        let after = meta.map.borrow().clone();
        assert!(!after.devices[&3001].up_in);
        assert!(after.pgs.values().all(|pg| !pg.up.contains(&3001)));
        // Not while a PG still lists it, nor once it is back in.
        if after.pgs.values().any(|pg| pg.acting.contains(&3001)) {
            assert!(
                meta.finish_removal(3001)
                    .unwrap_err()
                    .contains("still lists")
            );
        }
        let settle = || {
            for pg in meta.map.borrow_mut().pgs.values_mut() {
                pg.acting = pg.up.clone();
            }
        };
        settle();
        meta.set_device_in(3001, true).unwrap();
        assert!(meta.finish_removal(3001).unwrap_err().contains("back in"));
        meta.set_device_in(3001, false).unwrap();
        settle();
        assert_eq!(meta.finish_removal(3001).unwrap().map(|r| r.0), Some(false));
        assert_eq!(meta.finish_removal(3001).unwrap(), None, "removed already");
        assert!(meta.map.borrow().removed_devices.contains(&3001));
        // With node 2 out, node 3's last device spans the third host of
        // pools that keep 3 copies.
        meta.drain(2, false).unwrap();
        settle();
        let e = meta.remove_device(3000, false, true).unwrap_err();
        assert!(e.contains("would keep 2 of its 3 copies; --force"), "{e}");
        let forced = meta.remove_device(3000, true, false).unwrap();
        assert_eq!(forced.short, vec![(1, 2, 3), (2, 2, 3)]);
        // Nothing is backfilled to a PG left short: device 3000 leaves its
        // acting set at once, or it never would.
        assert!(
            meta.map
                .borrow()
                .pgs
                .values()
                .all(|p| !p.acting.contains(&3000))
        );
        assert_eq!(meta.finish_removal(3000).unwrap().map(|r| r.0), Some(true));
        let m = meta.map.borrow().clone();
        assert!(!m.nodes.contains_key(&3) && m.removed_nodes.contains(&3));
        // Below a pool's min, not even forced: with device 1001 out, node
        // 1 goes with device 1000.
        meta.set_device_in(1001, false).unwrap();
        let e = meta.remove_device(1000, true, true).unwrap_err();
        assert!(e.contains("fewer than its min of 2"), "{e}");
        let a: SocketAddr = "127.0.0.1:7999".parse().unwrap();
        assert_eq!(
            meta.add_node(0, &[a]).unwrap(),
            4,
            "node 3's id isn't given again"
        );
    }

    /// §27.3.5, D287: a replicated pool's copies change. More copies keep
    /// each PG's members and primary and add one, which backfills; fewer
    /// drop the last-ranked members at once. Refused for other kinds, a
    /// bad `min`, too few failure domains, a `min` a PG can't meet now,
    /// and a device that would pass `backfillfull`; a dry run changes
    /// nothing.
    #[test]
    fn a_pools_copies_change_by_adding_or_dropping_members() {
        let meta = Meta::new(map());
        let err = |size, min| meta.set_pool_copies(1, size, min, true).unwrap_err();
        assert!(
            meta.set_pool_copies(9, 3, 2, true)
                .unwrap_err()
                .contains("no pool 9")
        );
        assert!(
            meta.set_pool_copies(2, 3, 2, true)
                .unwrap_err()
                .contains("isn't replicated")
        );
        assert!(err(3, 0).starts_with("min 0"));
        assert!(err(2, 3).starts_with("min 3"));
        assert!(err(5, 2).contains("span 4 failure domain(s)"), "four hosts");
        // A PG acting with one live copy can't take min 2.
        let short = meta.map.borrow().pgs[&(1, 0)].acting.clone();
        meta.map.borrow_mut().pgs.get_mut(&(1, 0)).unwrap().acting = short[..1].to_vec();
        assert!(err(3, 3).contains("PG 1.0 acts with 1 live copies"));
        meta.map.borrow_mut().pgs.get_mut(&(1, 0)).unwrap().acting = short;
        // Every device 85% full, every PG 50 bytes: a fourth copy passes
        // backfillfull (90%).
        for d in meta.map.borrow().devices.keys() {
            meta.space.borrow_mut().insert(*d, (1000, 150));
        }
        let pgs: Vec<(u32, u32, u64)> = (0..64).map(|pg| (1, pg, 50)).collect();
        meta.note_usage(0, false, &pgs);
        assert!(err(4, 2).contains("past backfillfull"), "{}", err(4, 2));
        for d in meta.map.borrow().devices.keys() {
            meta.space.borrow_mut().insert(*d, (100_000, 90_000));
        }
        // Four copies: each PG keeps its three, in order, and gains one.
        let before = meta.map.borrow().clone();
        let dry = meta.set_pool_copies(1, 4, 2, true).unwrap();
        assert_eq!(*meta.map.borrow(), before, "a dry run changes nothing");
        assert_eq!(dry.moves.len(), 64);
        for m in &dry.moves {
            assert_eq!(m.after.len(), 4);
            assert_eq!(m.after[..3], m.before[..], "PG {}.{}", m.pool, m.pg);
        }
        assert!(!dry.space.is_empty());
        let done = meta.set_pool_copies(1, 4, 2, false).unwrap();
        assert_eq!(done.moves, dry.moves);
        let m = meta.map.borrow().clone();
        assert_eq!((m.pools[&1].size, m.pools[&1].min_size), (4, 2));
        assert!(m.epoch > before.epoch);
        for (k, pg) in m.pgs.range((1, 0)..=(1, u32::MAX)) {
            assert_eq!(pg.up.len(), 4, "{k:?}");
            assert_eq!(pg.acting, before.pgs[k].acting, "backfills first");
        }
        for pg in meta.map.borrow_mut().pgs.values_mut() {
            pg.acting = pg.up.clone();
        }
        // Two copies, min 1: each PG keeps its first two at once.
        let full = meta.map.borrow().clone();
        let fewer = meta.set_pool_copies(1, 2, 1, false).unwrap();
        assert_eq!(fewer.moves.len(), 64);
        assert!(fewer.space.is_empty(), "nothing taken");
        let m = meta.map.borrow().clone();
        for (k, pg) in m.pgs.range((1, 0)..=(1, u32::MAX)) {
            assert_eq!(pg.acting, full.pgs[k].acting[..2], "{k:?}");
            assert_eq!(pg.up, pg.acting);
        }
        // The same copies again: nothing moves.
        let e = m.epoch;
        assert!(
            meta.set_pool_copies(1, 2, 1, false)
                .unwrap()
                .moves
                .is_empty()
        );
        assert_eq!(meta.map.borrow().epoch, e);
    }

    #[test]
    fn drains_move_every_pg_off_the_node() {
        let meta = Meta::new(map());
        let before = meta.map.borrow().clone();
        let dry = meta.drain(3, true).unwrap();
        assert!(!dry.is_empty());
        assert_eq!(*meta.map.borrow(), before, "a dry run changes nothing");
        // Every PG with a device of node 3 in its acting set moves, and
        // none of them goes back to it.
        let on3 = |v: &[u32]| v.iter().any(|d| *d / 1000 == 3);
        for (k, pg) in &before.pgs {
            assert_eq!(
                on3(&pg.acting),
                dry.iter().any(|m| (m.pool, m.pg) == *k),
                "{k:?}"
            );
        }
        assert!(dry.iter().all(|m| !on3(&m.after)));
        let moves = meta.drain(3, false).unwrap();
        assert_eq!(moves, dry, "the drain does what the dry run said");
        let after = meta.map.borrow().clone();
        assert!(
            after
                .devices
                .values()
                .filter(|d| d.node == 3)
                .all(|d| !d.up_in)
        );
        assert!(after.pgs.values().all(|pg| !on3(&pg.up)));
        assert!(meta.drain(9, true).is_err(), "no node 9");
    }

    fn map() -> ClusterMap {
        let mut m = ClusterMap::new(7);
        for n in 0..4 {
            let addrs: Vec<SocketAddr> = (0..2)
                .map(|i| format!("127.0.0.1:{}", 7000 + n * 10 + i).parse().unwrap())
                .collect();
            m.add_node(n, &addrs, 0);
        }
        m.add_pool(replicated_pool(1, "rbd", 3, 64));
        m.add_pool(PoolInfo {
            id: 2,
            name: "ec".into(),
            kind: PoolKind::Ec { k: 2, m: 1 },
            size: 3,
            min_size: 3,
            pg_count: 32,
            domain: Domain::Host,
            chunk_size: 4 << 20,
            classes: Vec::new(),
            added: Default::default(),
            removed: Default::default(),
            placement: 32,
            split: None,
            autoscale: true,
            cache_grace: CACHE_GRACE_SECS,
            scrub: ScrubSettings::default(),
            capabilities: false,
            dedup: None,
            dedup_off_rate: None,
        });
        m.recompute();
        m
    }

    #[test]
    fn losers_are_devices_that_lose_a_role() {
        let mut m = map();
        let before = m.clone();
        m.nodes.get_mut(&1).unwrap().up = false;
        m.recompute();
        let losers = Meta::losers(&before, &m);
        for (dev, pgs) in &losers {
            for k in pgs {
                let (o, n) = (&before.pgs[k], &m.pgs[k]);
                let removed = !n.acting.contains(dev);
                let lost_primary = o.primary() == Some(*dev) && n.primary() != Some(*dev);
                let moved_shard = k.0 == 2
                    && o.acting.iter().position(|d| d == dev)
                        != n.acting.iter().position(|d| d == dev);
                assert!(removed || lost_primary || moved_shard, "{dev} {k:?}");
            }
        }
        // Node 1's devices lost their roles everywhere they had one.
        for (k, o) in &before.pgs {
            for d in o.acting.iter().filter(|d| m.devices[d].node == 1) {
                assert!(losers.get(d).is_some_and(|v| v.contains(k)), "{d} {k:?}");
            }
        }
        // Survivors keep their positions and primacy: nothing else is fenced.
        assert!(losers.keys().all(|d| m.devices[d].node == 1));
        assert!(Meta::losers(&m, &m).is_empty());
    }

    /// D155: primaries' reports, a full one dropping what its sender no
    /// longer leads, and a version that moves only with a change.
    #[test]
    fn usage_reports_follow_the_primaries() {
        use hyperstor_proto::Msg;
        let m = Meta::with_lease(map(), Duration::from_millis(400));
        let pool = *m.published.borrow().pools.keys().next().unwrap();
        let n = m.published.borrow().pools[&pool].pg_count as usize;
        let (v0, Some(none)) = m.pool_usage(pool, 0).unwrap() else {
            panic!("bytes")
        };
        assert!(none.len() == n && none.iter().all(Option::is_none));
        let report = |device, full, pgs: Vec<(u32, u32, u64)>| match m.handle(Ok(Msg::PgUsage {
            device,
            full,
            pgs,
        })) {
            Msg::PgUsageOk { known } => known,
            other => panic!("{other:?}"),
        };
        assert_eq!(report(7, true, vec![(pool, 0, 4096), (pool, 1, 0)]), 2);
        assert_eq!(report(8, false, vec![(pool, 2, 8192)]), 1);
        let (v1, Some(b)) = m.pool_usage(pool, v0).unwrap() else {
            panic!("bytes")
        };
        assert!(v1 > v0);
        assert_eq!(b[..3], [Some(4096), Some(0), Some(8192)]);
        // The same numbers again change nothing.
        assert_eq!(report(8, false, vec![(pool, 2, 8192)]), 1);
        assert_eq!(m.pool_usage(pool, v1).unwrap(), (v1, None));
        // Device 7 is no longer PG 0's primary.
        assert_eq!(report(7, true, vec![(pool, 1, 0)]), 1);
        let (_, Some(b)) = m.pool_usage(pool, v1).unwrap() else {
            panic!("bytes")
        };
        assert_eq!(b[..3], [None, Some(0), Some(8192)]);
        assert!(m.pool_usage(pool + 100, 0).is_err());
    }

    /// I198: peers' reports about a node not heard from yet (still
    /// opening its devices) don't mark it down; once it has heartbeated,
    /// they do.
    #[test]
    fn reports_about_a_starting_node_wait_for_its_first_heartbeat() {
        use hyperstor_proto::Msg;
        let m = Meta::with_lease(map(), Duration::from_millis(400));
        for n in [0, 1] {
            m.handle(Ok(Msg::Heartbeat { node: n }));
        }
        let report = |reporter| {
            m.handle(Ok(Msg::PeerDown { reporter, peer: 3 }));
        };
        let timeout = Duration::from_secs(3);
        report(0);
        report(1);
        assert!(!m.liveness_tick(timeout, Instant::now()));
        assert!(m.map.borrow().nodes[&3].up, "still starting");
        m.handle(Ok(Msg::Heartbeat { node: 3 }));
        report(0);
        report(1);
        assert!(m.liveness_tick(timeout, Instant::now()));
        assert!(!m.map.borrow().nodes[&3].up, "silent once it had started");
    }

    /// D210: an endpoint two nodes report silent is down while its node
    /// stays up and keeps its lease; one reporter isn't enough. Once the
    /// reports stop it comes back after its hold, which doubles when it
    /// flaps. Reports about addresses the map doesn't have are dropped.
    #[test]
    fn two_reports_mark_an_endpoint_down_not_its_node() {
        use hyperstor_proto::Msg;
        let mut map = map();
        map.networks.insert(
            "fast".into(),
            hyperstor_map::NetworkDef::parse("data", true, "subnet 127.0.0.2/32").unwrap(),
        );
        let ep = |p: u16| SocketAddr::from(([127, 0, 0, 2], p));
        map.endpoints.insert(
            3000,
            vec![("fast".into(), ep(9000)), ("fast".into(), ep(9001))],
        );
        let m = Meta::with_lease(map, Duration::from_millis(400));
        for n in 0..4 {
            m.handle(Ok(Msg::Heartbeat { node: n }));
        }
        let timeout = Duration::from_secs(3);
        assert!(!m.liveness_tick(timeout, Instant::now()));
        let report = |reporter: u32, addr: SocketAddr| {
            assert_eq!(
                m.handle(Ok(Msg::EndpointDown { reporter, addr })),
                Msg::PeerDownOk
            );
        };
        report(0, ep(9000));
        report(0, ep(7777));
        assert!(!m.liveness_tick(timeout, Instant::now()), "one reporter");
        report(1, ep(9000));
        let t0 = Instant::now();
        assert!(m.liveness_tick(timeout, t0));
        {
            let map = m.map.borrow();
            assert_eq!(map.endpoints_down, [ep(9000)].into());
            assert!(map.nodes[&3].up);
            assert_eq!(map.device_addrs_on(3000, &["fast".into()]), vec![ep(9001)]);
        }
        assert!(matches!(
            m.handle(Ok(Msg::Heartbeat { node: 3 })),
            Msg::HeartbeatOk { lease_ms, .. } if lease_ms > 0
        ));
        // The reports stop (fresh for half the timeout): held for the
        // first hold, then up. Nodes stay within the timeout throughout.
        let quiet = t0 + Duration::from_millis(1600);
        assert!(!m.liveness_tick(timeout, quiet));
        assert!(m.map.borrow().endpoints_down.contains(&ep(9000)));
        let first = flap_hold(1);
        assert!(m.liveness_tick(timeout, t0 + first + Duration::from_millis(1)));
        assert!(m.map.borrow().endpoints_down.is_empty());
        // Down again: held twice as long.
        report(0, ep(9000));
        report(2, ep(9000));
        let t1 = Instant::now();
        assert!(m.liveness_tick(timeout, t1));
        assert!(!m.liveness_tick(timeout, t1 + Duration::from_millis(2500)));
        assert_eq!(
            m.endpoint_damping.borrow()[&ep(9000)].hold_until,
            Some(t1 + flap_hold(2))
        );
    }

    /// D189: a node down, cache pools wait for it up to their grace,
    /// health warns rather than errs, a write's release moves one PG, and
    /// once the grace has passed the rest move; a pool with grace 0 never
    /// waits. `--cache-grace` is refused for other pools and past an hour.
    #[test]
    fn cache_pools_wait_for_a_down_node_up_to_their_grace() {
        use hyperstor_proto::Msg;
        let mut map = map();
        for (id, grace) in [(3, CACHE_GRACE_SECS), (4, 0)] {
            let mut p = replicated_pool(id, &format!("c{id}"), 1, 16);
            p.kind = PoolKind::Cache;
            p.min_size = 1;
            p.cache_grace = grace;
            map.add_pool(p);
        }
        map.recompute();
        let m = Meta::with_lease(map, Duration::from_millis(400));
        for n in 0..4 {
            m.handle(Ok(Msg::Heartbeat { node: n }));
        }
        let timeout = Duration::from_secs(3);
        assert!(!m.liveness_tick(timeout, Instant::now()));
        let node = 3;
        let pgs_on = |pool: u32| -> Vec<u32> {
            let map = m.map.borrow();
            (0..16)
                .filter(|pg| map.devices[&map.pgs[&(pool, *pg)].acting[0]].node == node)
                .collect()
        };
        let (on3, on4) = (pgs_on(3), pgs_on(4));
        assert!(!on3.is_empty() && !on4.is_empty());
        for reporter in [0, 1] {
            m.handle(Ok(Msg::PeerDown {
                reporter,
                peer: node,
            }));
        }
        assert!(m.liveness_tick(timeout, Instant::now()));
        m.map.borrow_mut().recompute();
        {
            let map = m.map.borrow();
            assert_eq!(map.cache_held, [(3, node)].into(), "pool 4's grace is 0");
            assert!(on3.iter().all(|pg| map.cache_waiting(3, *pg)));
            assert!(on4.iter().all(|pg| map.live(map.pgs[&(4, *pg)].acting[0])));
            let r = health::report(&map);
            assert!(
                r.reasons
                    .iter()
                    .any(|(h, w)| *h == health::Health::Warn && w.contains("waiting up to 60 s")),
                "{r:?}"
            );
            assert!(
                !r.reasons
                    .iter()
                    .any(|(_, w)| w.contains("pool c3: ") && w.contains("without copies"))
            );
        }
        // A write to one waiting PG releases it.
        let w = on3[0];
        let epoch = m.map.borrow().epoch;
        match m.handle(Ok(Msg::CacheRelease { pool: 3, pg: w })) {
            Msg::Noted { map_epoch } => assert!(map_epoch > epoch),
            other => panic!("{other:?}"),
        }
        assert!(!m.map.borrow().cache_waiting(3, w));
        // The grace passes with the node down: the rest move.
        let long_ago = Instant::now()
            .checked_sub(Duration::from_secs(CACHE_GRACE_SECS as u64 + 1))
            .unwrap();
        m.down_since.borrow_mut().insert(node, long_ago);
        assert!(m.liveness_tick(timeout, Instant::now()));
        m.map.borrow_mut().recompute();
        let map = m.map.borrow();
        assert!(map.cache_held.is_empty() && map.cache_released.is_empty());
        assert!(on3.iter().all(|pg| map.live(map.pgs[&(3, *pg)].acting[0])));
        drop(map);
        let set = |pool, grace| {
            m.set_pool(
                pool,
                PoolChange {
                    cache_grace: Some(grace),
                    ..Default::default()
                },
                false,
            )
        };
        assert!(set(1, 30).unwrap_err().contains("for cache pools"));
        assert!(set(3, 3601).unwrap_err().contains("at most 3600"));
        set(3, 300).unwrap();
        assert_eq!(m.map.borrow().pools[&3].cache_grace, 300);
    }

    #[test]
    fn two_peer_reports_mark_a_node_down_and_stop_its_lease() {
        use hyperstor_proto::Msg;
        let m = Meta::with_lease(map(), Duration::from_millis(400));
        let beat = |n: u32| match m.handle(Ok(Msg::Heartbeat { node: n })) {
            Msg::HeartbeatOk { lease_ms, .. } => lease_ms,
            other => panic!("{other:?}"),
        };
        for n in 0..4 {
            assert_eq!(beat(n), 400);
        }
        let timeout = Duration::from_secs(3);
        assert!(!m.liveness_tick(timeout, Instant::now()));
        // One reporter is not enough.
        m.handle(Ok(Msg::PeerDown {
            reporter: 0,
            peer: 3,
        }));
        assert!(!m.liveness_tick(timeout, Instant::now()));
        assert!(m.map.borrow().nodes[&3].up);
        // Two are, even though node 3's heartbeats still arrive.
        m.handle(Ok(Msg::PeerDown {
            reporter: 1,
            peer: 3,
        }));
        assert!(m.liveness_tick(timeout, Instant::now()));
        assert!(!m.map.borrow().nodes[&3].up);
        assert_eq!(beat(3), 0, "no lease while reported");
        assert_eq!(beat(0), 400);
        // Reports go stale; heartbeats bring it back.
        let later = Instant::now() + timeout;
        beat(0);
        beat(1);
        beat(2);
        m.beats.borrow_mut().insert(3, later);
        for n in 0..3 {
            m.beats.borrow_mut().insert(n, later);
        }
        assert!(m.liveness_tick(timeout, later));
        assert!(m.map.borrow().nodes[&3].up);
        assert_eq!(beat(3), 400);
    }

    /// D149: a node that went down stays down for its hold, which doubles
    /// with each further down within the window, up to a minute; health
    /// warns while it flaps; ten quiet minutes start it afresh. A report
    /// still takes its lease at once.
    #[test]
    fn a_flapping_node_is_held_down_longer_each_time() {
        use hyperstor_proto::Msg;
        let m = Meta::with_lease(map(), Duration::from_millis(400));
        let timeout = Duration::from_secs(3);
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let beats = |t: Instant| {
            for n in 0..4 {
                m.beats.borrow_mut().insert(n, t);
            }
        };
        let report = |t: Instant| {
            m.reports
                .borrow_mut()
                .insert(3, [(0, t), (1, t)].into_iter().collect());
        };
        let up = || m.map.borrow().nodes[&3].up;
        // Reported: down at once, and no lease.
        beats(at(0));
        report(at(0));
        assert!(m.liveness_tick(timeout, at(0)));
        assert!(!up());
        match m.handle(Ok(Msg::Heartbeat { node: 3 })) {
            Msg::HeartbeatOk { lease_ms, .. } => assert_eq!(lease_ms, 0, "no lease while reported"),
            other => panic!("{other:?}"),
        }
        // Reports gone and heartbeats fresh, but held for 2 s.
        m.reports.borrow_mut().clear();
        beats(at(1900));
        assert!(!m.liveness_tick(timeout, at(1900)), "held down");
        assert!(!up());
        beats(at(2100));
        assert!(m.liveness_tick(timeout, at(2100)));
        assert!(up());
        // Down again within the window: held twice as long.
        beats(at(3000));
        report(at(3000));
        assert!(m.liveness_tick(timeout, at(3000)));
        m.reports.borrow_mut().clear();
        beats(at(6900));
        assert!(!m.liveness_tick(timeout, at(6900)), "held 4 s now");
        beats(at(7100));
        assert!(m.liveness_tick(timeout, at(7100)));
        assert!(up());
        // Health warns about it.
        let f = m.flapping(at(7100));
        assert_eq!(f, [(3, 2)].into_iter().collect::<Flapping>());
        let s = api::status(
            &m.map.borrow(),
            None,
            &Default::default(),
            &f,
            "127.0.0.1:8849",
        );
        assert_eq!(s.health, hyperstor_api::Health::HEALTH_WARN);
        assert!(
            s.reasons
                .iter()
                .any(|r| r.text == "node 3 flapping (2 transitions in 10 min)"),
            "{:?}",
            s.reasons
        );
        // The hold doubles up to a minute.
        assert_eq!(flap_hold(1), Duration::from_secs(2));
        assert_eq!(flap_hold(3), Duration::from_secs(8));
        assert_eq!(flap_hold(6), Duration::from_secs(60));
        assert_eq!(flap_hold(100), Duration::from_secs(60));
        // Ten quiet minutes: no longer flapping, and the next hold is 2 s.
        let quiet = 7100 + 600_000;
        assert!(m.flapping(at(quiet)).is_empty());
        beats(at(quiet));
        report(at(quiet));
        assert!(m.liveness_tick(timeout, at(quiet)));
        m.reports.borrow_mut().clear();
        beats(at(quiet + 2100));
        assert!(m.liveness_tick(timeout, at(quiet + 2100)), "back after 2 s");
        assert!(up());
    }

    /// D459 (#419): while a node flaps, PGs its copies would lead once
    /// caught up are led by other copies, at each publish; ten quiet
    /// minutes after its last down, the liveness tick gives them back as
    /// placement orders them.
    #[test]
    fn a_flapping_node_leads_no_pg_until_quiet() {
        let m = Meta::with_lease(map(), Duration::from_millis(400));
        let timeout = Duration::from_secs(3);
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let beats = |t: Instant| {
            for n in 0..4 {
                m.beats.borrow_mut().insert(n, t);
            }
        };
        let report = |t: Instant| {
            m.reports
                .borrow_mut()
                .insert(3, [(0, t), (1, t)].into_iter().collect());
        };
        let leads = |m: &Meta| {
            let map = m.map.borrow();
            map.pgs
                .iter()
                .filter(|(k, pg)| {
                    k.0 == 1 && pg.primary().is_some_and(|d| map.devices[&d].node == 3)
                })
                .count()
        };
        // Its copies caught up: acting as placement wants it (backfill
        // done), which would make node 3 primary of its PGs again.
        let caught_up = |m: &Meta| {
            let mut map = m.map.borrow_mut();
            for pg in map.pgs.values_mut() {
                pg.acting = pg.up.clone();
            }
        };
        assert!(leads(&m) > 0, "node 3 leads some PGs to start with");
        // Down twice within the window, back after each hold.
        for (down, back) in [(0, 2100), (3000, 7100)] {
            beats(at(down));
            report(at(down));
            assert!(m.liveness_tick(timeout, at(down)));
            m.reports.borrow_mut().clear();
            beats(at(back));
            assert!(m.liveness_tick(timeout, at(back)));
        }
        assert_eq!(
            m.flapping(at(7100)).keys().copied().collect::<Vec<_>>(),
            [3]
        );
        // `up` itself is led away, so its copies rejoin last, and a clean
        // PG keeps `acting` equal to `up`.
        caught_up(&m);
        assert_eq!(leads(&m), 0, "no PG led by the flapping node");
        assert!(m.map.borrow().pgs.values().all(|pg| pg.acting == pg.up));
        // What publish does before it commits a map: nothing more to move.
        assert!(!m.lead_away_from_flapping(at(7200)));
        // Ten quiet minutes: placement's primaries again.
        let quiet = 7100 + 600_000;
        beats(at(quiet));
        assert!(m.liveness_tick(timeout, at(quiet)));
        assert!(leads(&m) > 0, "node 3 leads its PGs again");
    }

    /// D149 (I284): a node not yet heard from goes down when the timeout
    /// passes, but that is starting, not flapping: no hold, so its first
    /// heartbeat brings it up, and it doesn't count toward the warning.
    /// Its first real down after that is held as usual.
    #[test]
    fn a_starting_node_is_down_but_not_flapping() {
        let m = Meta::with_lease(map(), Duration::from_millis(400));
        let timeout = Duration::from_millis(800);
        let t0 = m.started.get();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        let up = || m.map.borrow().nodes[&3].up;
        // Nodes 0 to 2 heartbeat; node 3 is still opening its devices.
        for n in 0..3 {
            m.beats.borrow_mut().insert(n, at(850));
        }
        assert!(m.liveness_tick(timeout, at(900)));
        assert!(!up(), "down until it is heard");
        assert!(m.flapping(at(900)).is_empty());
        // Its first heartbeat brings it up at once: no hold.
        let beats = |t: Instant| {
            for n in 0..4 {
                m.beats.borrow_mut().insert(n, t);
            }
        };
        beats(at(1000));
        assert!(m.liveness_tick(timeout, at(1000)));
        assert!(up());
        // Killed: down, held 2 s, and one transition is not flapping.
        for n in 0..3 {
            m.beats.borrow_mut().insert(n, at(2000));
        }
        assert!(m.liveness_tick(timeout, at(2000)));
        assert!(!up());
        assert!(m.flapping(at(2000)).is_empty(), "one down after starting");
        beats(at(3500));
        assert!(!m.liveness_tick(timeout, at(3500)), "held down");
        beats(at(4100));
        assert!(m.liveness_tick(timeout, at(4100)));
        assert!(up());
        // A second down within the window is flapping, as before.
        for n in 0..3 {
            m.beats.borrow_mut().insert(n, at(5000));
        }
        assert!(m.liveness_tick(timeout, at(5000)));
        assert_eq!(
            m.flapping(at(5000)),
            [(3, 2)].into_iter().collect::<Flapping>()
        );
    }

    /// D91: a slow member leaves a PG on its primary's report only; a
    /// primary that peers report silent may be the one cut off, so its
    /// reports are ignored. A failed device leaves placement at once.
    #[test]
    fn slow_members_leave_on_their_primarys_word_and_failed_devices_at_once() {
        use hyperstor_proto::Msg;
        let m = Meta::new(map());
        let pg = m.map.borrow().pg(1, 5).unwrap().clone();
        let (primary, second, third) = (pg.acting[0], pg.acting[1], pg.acting[2]);
        let slow = |reporter, device| {
            m.handle(Ok(Msg::MemberSlow {
                reporter,
                pool: 1,
                pg: 5,
                pg_epoch: pg.epoch,
                device,
            }));
            !m.map.borrow().pg(1, 5).unwrap().acting.contains(&device)
        };
        assert!(!slow(second, third), "only the primary reports");
        // Reported silent by a peer: its own reports wait.
        let pnode = m.map.borrow().devices[&primary].node;
        m.reports
            .borrow_mut()
            .entry(pnode)
            .or_default()
            .insert(99, Instant::now());
        assert!(!slow(primary, third));
        m.reports.borrow_mut().clear();
        assert!(slow(primary, third));
        let e = m.map.borrow().epoch;
        m.handle(Ok(Msg::DeviceFailed { device: second }));
        let map = m.map.borrow();
        assert!(map.failed.contains(&second) && map.epoch > e);
        assert!(map.pgs.values().all(|p| !p.up.contains(&second)));
    }

    /// D156: the leader keeps each device's last space report, out of the
    /// map, so it changes no epoch.
    #[test]
    fn device_space_is_kept_out_of_the_map() {
        use hyperstor_proto::Msg;
        let m = Meta::new(map());
        let epoch = m.map.borrow().epoch;
        for free in [600, 500] {
            let r = m.handle(Ok(Msg::DeviceSpace {
                device: 7,
                total_bytes: 1000,
                free_bytes: free,
            }));
            assert!(matches!(r, Msg::Noted { map_epoch } if map_epoch == epoch));
        }
        assert_eq!(m.space.borrow().get(&7), Some(&(1000, 500)));
        assert_eq!(m.map.borrow().epoch, epoch);
    }

    /// D348: a node's host name goes into the map once it changes; the
    /// same name again changes nothing, and a bad name or an unknown node
    /// is not kept.
    #[test]
    fn nodes_report_their_host_names() {
        use hyperstor_proto::Msg;
        let m = Meta::new(map());
        let node = *m.map.borrow().nodes.keys().next().unwrap();
        let report = |node: u32, name: &str| {
            m.handle(Ok(Msg::NodeHost {
                node,
                name: name.into(),
            }))
        };
        let epoch = m.map.borrow().epoch;
        assert!(matches!(report(node, "storage-a"), Msg::Noted { .. }));
        assert_eq!(
            m.map.borrow().host_names.get(&node).map(String::as_str),
            Some("storage-a")
        );
        assert_eq!(m.map.borrow().epoch, epoch + 1);
        report(node, "storage-a");
        assert_eq!(m.map.borrow().epoch, epoch + 1, "the same name again");
        report(node, "storage-b");
        assert_eq!(m.map.borrow().host_names[&node], "storage-b");
        assert_eq!(m.map.borrow().epoch, epoch + 2);
        assert!(matches!(
            report(node, "bad name"),
            Msg::Error {
                code: hyperstor_proto::Code::Invalid,
                ..
            }
        ));
        report(9999, "elsewhere");
        assert_eq!(m.map.borrow().host_names.len(), 1);
        assert_eq!(m.map.borrow().epoch, epoch + 2);
        // Not in the encoding clients read: their maps are as before.
        let back = hyperstor_map::ClusterMap::decode(&m.map.borrow().encode()).unwrap();
        assert!(back.host_names.is_empty());
    }

    /// D274: devices convert only once each has reported its format,
    /// which nodes before v0.0.8 never do (the map would be a format they
    /// can't read); a device that reports the new format is asked no more.
    #[test]
    fn only_devices_that_report_a_format_are_converted() {
        use hyperstor_proto::Msg;
        let m = Meta::new(map());
        let devices: Vec<u32> = m.map.borrow().devices.keys().copied().collect();
        let report = |device: u32, format: u8| m.handle(Ok(Msg::DeviceFormat { device, format }));
        let (first, rest) = devices.split_first().unwrap();
        report(*first, 2);
        let err = m.upgrade_devices(&[], true).unwrap_err();
        assert!(err.contains("hasn't reported its format"), "{err}");
        assert!(m.map.borrow().upgrades.is_empty());
        for d in rest {
            report(*d, 1);
        }
        let epoch = m.map.borrow().epoch;
        let (e, asked, done) = m.upgrade_devices(&[], true).unwrap();
        assert_eq!((asked.as_slice(), done.as_slice()), (rest, &[*first][..]));
        assert_eq!(e, epoch + 1);
        assert_eq!(m.map.borrow().upgrades.len(), rest.len());
        assert!(
            m.upgrade_devices(&[99_999], false)
                .unwrap_err()
                .starts_with("no device")
        );
        // Formats stay out of the map; a converted device leaves the list.
        report(rest[0], 2);
        assert!(!m.map.borrow().upgrades.contains(&rest[0]));
        assert_eq!(m.device_formats().get(&rest[0]), Some(&2));
    }

    /// HS22 X4c (D445, D451, D452): devices asked to convert to the
    /// on-device index are those not yet at format 6; one that reports 6
    /// leaves the list, and the v0.0.8 request for a device stays apart
    /// from it.
    #[test]
    fn devices_convert_to_the_tree_until_they_report_format_6() {
        use hyperstor_proto::Msg;
        let m = Meta::new(map());
        let devices: Vec<u32> = m.map.borrow().devices.keys().copied().collect();
        let report = |device: u32, format: u8| m.handle(Ok(Msg::DeviceFormat { device, format }));
        let (first, rest) = devices.split_first().unwrap();
        report(*first, 6);
        let err = m.upgrade_devices_to_tree(&[], true).unwrap_err();
        assert!(err.contains("hasn't reported its format"), "{err}");
        for d in rest {
            report(*d, 2);
        }
        let (_, asked, done) = m.upgrade_devices_to_tree(&[], true).unwrap();
        assert_eq!((asked.as_slice(), done.as_slice()), (rest, &[*first][..]));
        assert_eq!(m.map.borrow().tree_upgrades.len(), rest.len());
        assert!(m.map.borrow().upgrades.is_empty());
        // At format 3 (block maps in the tree), 4 (checksums in a table)
        // and 5 (no checksums in the links) still asked; at 6, done.
        for f in [3, 4, 5] {
            report(rest[0], f);
            assert!(m.map.borrow().tree_upgrades.contains(&rest[0]), "{f}");
        }
        report(rest[0], 6);
        assert!(!m.map.borrow().tree_upgrades.contains(&rest[0]));
    }

    /// D158: weights follow each device's capacity in TiB, all at once
    /// when every live device has reported; an operator's weight stays
    /// until set back to auto; a joining host's devices start at 0.
    #[test]
    fn device_weights_follow_capacity() {
        use hyperstor_proto::Msg;
        const TIB: u64 = 1 << 40;
        let m = Meta::new(map());
        let report = |device: u32, total: u64| {
            m.handle(Ok(Msg::DeviceSpace {
                device,
                total_bytes: total,
                free_bytes: total / 2,
            }))
        };
        let weight = |d: u32| m.map.borrow().devices[&d].weight;
        let devices: Vec<u32> = m.map.borrow().devices.keys().copied().collect();
        let epoch = m.map.borrow().epoch;
        // Half a TiB each, device 1 two TiB: nothing until the last report.
        for (i, d) in devices.iter().enumerate() {
            assert_eq!(m.map.borrow().epoch, epoch, "changed before every report");
            report(*d, if *d == 1 { 2 * TIB } else { TIB / 2 });
            assert_eq!(weight(*d), if i + 1 < devices.len() { 1.0 } else { 0.5 });
        }
        assert_eq!(m.map.borrow().epoch, epoch + 1, "one change for all");
        assert!(
            devices
                .iter()
                .all(|d| weight(*d) == if *d == 1 { 2.0 } else { 0.5 })
        );
        // Within 1 %: left as it is.
        report(0, TIB / 2 + TIB / 400);
        assert_eq!((weight(0), m.map.borrow().epoch), (0.5, epoch + 1));
        // An operator's weight stays, and shows in the map until auto.
        assert_eq!(m.set_device_weight(0, Some(0.25)), Ok((epoch + 2, 0.25)));
        report(0, TIB);
        assert_eq!(weight(0), 0.25);
        assert!(m.map.borrow().fixed_weights.contains(&0));
        assert_eq!(m.set_device_weight(0, None), Ok((epoch + 3, 1.0)));
        assert!(m.map.borrow().fixed_weights.is_empty());
        assert!(m.set_device_weight(0, Some(-1.0)).is_err());
        assert!(m.set_device_weight(0, Some(f64::NAN)).is_err());
        assert!(m.set_device_weight(99, Some(1.0)).is_err());
        // A host joining: weight 0, nothing placed on it, until it reports.
        let node = m.add_node(0, &["127.0.0.1:7900".parse().unwrap()]).unwrap();
        let new = node * 1000;
        assert_eq!(weight(new), 0.0);
        assert!(m.map.borrow().pgs.values().all(|p| !p.up.contains(&new)));
        report(new, TIB);
        assert_eq!(weight(new), 1.0);
    }

    #[test]
    fn copies_are_compared_object_by_object() {
        use super::{CopyState as C, MemberHolds, compare_copies};
        use hyperstor_proto::{DAMAGED, WireKey};
        let k = |n: u8| WireKey {
            ns: 1,
            name: vec![n],
            version: 1,
        };
        let held = |d: Vec<(WireKey, u64)>| {
            Ok(MemberHolds {
                blocks: Some(d.iter().map(|(k, _)| (k.clone(), 4)).collect()),
                digests: d,
            })
        };
        let members = vec![
            (3001, held(vec![(k(1), 7), (k(2), 8), (k(3), 9)])),
            (1002, held(vec![(k(1), 7), (k(2), DAMAGED)])),
            (2, Err("no answer".to_string())),
        ];
        let rows = compare_copies(&members);
        assert_eq!(rows.len(), 3);
        // Alike where both answered; the silent member doesn't count.
        assert!(!rows[0].differ);
        assert_eq!(
            rows[0].copies,
            vec![
                (C::Present(7), Some(4)),
                (C::Present(7), Some(4)),
                (C::Unknown, None)
            ]
        );
        // Damaged on one, missing from another: both differ.
        assert!(rows[1].differ);
        assert_eq!(rows[1].copies[1].0, C::Damaged);
        assert!(rows[2].differ);
        assert_eq!(rows[2].copies[1], (C::Missing, None));
        // Two digests that differ.
        let rows = compare_copies(&[(1, held(vec![(k(1), 7)])), (2, held(vec![(k(1), 6)]))]);
        assert!(rows[0].differ);
    }

    /// D359: the member promoted is the only one holding anything, or the
    /// first of those holding the same, or the one named; never one that
    /// holds nothing, and not while copies differ or a member is silent.
    #[test]
    fn the_member_promoted_holds_the_copy() {
        use hyperstor_proto::WireKey;
        let k = |n: u8, v: u64| WireKey {
            ns: 0,
            name: vec![n],
            version: v,
        };
        let old = vec![(k(1, 0), 10), (k(2, 0), 20)];
        let newer = vec![(k(1, 0), 10), (k(2, 0), 21)];
        let held = |v: Vec<Held>| v;
        // The old copy and an empty new member: the old copy.
        let h = held(vec![(1002, Some(Vec::new())), (3001, Some(old.clone()))]);
        assert_eq!(choose_promoted(&h, None), (0, Ok(3001)));
        assert!(choose_promoted(&h, Some(1002)).1.is_err(), "holds nothing");
        assert!(choose_promoted(&h, Some(7)).1.is_err(), "not a candidate");
        // The same copy twice: the first.
        let h = held(vec![(1002, Some(old.clone())), (3001, Some(old.clone()))]);
        assert_eq!(choose_promoted(&h, None), (0, Ok(1002)));
        // Different copies: nothing says which is newer, unless named.
        let h = held(vec![(1002, Some(newer)), (3001, Some(old.clone()))]);
        let (differ, r) = choose_promoted(&h, None);
        assert_eq!(differ, 1);
        assert!(r.unwrap_err().contains("--device"));
        assert_eq!(choose_promoted(&h, Some(3001)), (1, Ok(3001)));
        // A member that didn't answer might hold a copy.
        let h = held(vec![(1002, None), (3001, Some(old))]);
        assert!(choose_promoted(&h, None).1.is_err());
        assert!(choose_promoted(&h, Some(1002)).1.is_err());
        assert_eq!(choose_promoted(&h, Some(3001)).1, Ok(3001));
        // Nothing anywhere: it would serve zeros.
        let h = held(vec![(1002, Some(Vec::new())), (3001, Some(Vec::new()))]);
        assert!(choose_promoted(&h, None).1.is_err());
        assert!(choose_promoted(&[], None).1.is_err());
    }

    /// D224, D226: scrub settings change in the map; weakening them is
    /// refused unless asked for, and cache pools have none to change.
    /// D371: a pool's capability requirement is set and lifted with
    /// `set_pool`, each a new map; `.meta` keeps none.
    #[test]
    fn a_pool_is_made_to_require_capabilities_and_not() {
        let m = Meta::new(map());
        let pool = *m
            .map
            .borrow()
            .pools
            .keys()
            .find(|p| **p != META_POOL)
            .unwrap();
        let epoch = m.map.borrow().epoch;
        let set = |pool, on| {
            m.set_pool(
                pool,
                PoolChange {
                    capabilities: Some(on),
                    ..Default::default()
                },
                false,
            )
        };
        assert!(!m.map.borrow().pools[&pool].capabilities);
        let (e, _) = set(pool, true).unwrap();
        assert!(e > epoch && m.map.borrow().pools[&pool].capabilities);
        // Asked again: nothing changes, and no new map.
        assert_eq!(set(pool, true).unwrap().0, e);
        let (e2, _) = set(pool, false).unwrap();
        assert!(e2 > e && !m.map.borrow().pools[&pool].capabilities);
        assert!(set(META_POOL, true).is_err());
        assert!(set(9999, true).is_err());
    }

    #[test]
    fn scrub_settings_are_set_and_weakening_is_asked_for() {
        let m = Meta::new(map());
        let pool = *m.map.borrow().pools.keys().next().unwrap();
        let epoch = m.map.borrow().epoch;
        let six = ScrubChange {
            hours: Some(6),
            deep_every: Some(2),
            ..Default::default()
        };
        let (e, was, now) = m.set_scrub(pool, six, false).unwrap();
        assert_eq!(
            (e, was, now.hours, now.deep_every),
            (epoch + 1, ScrubSettings::default(), 6, 2)
        );
        assert_eq!(m.map.borrow().pools[&pool].scrub, now);
        let report = ScrubChange {
            hole_repair: Some(false),
            ..Default::default()
        };
        assert_eq!(
            m.set_scrub(pool, report, false),
            Err(ScrubRefused::Weakens(vec!["holes only reported".into()]))
        );
        assert_eq!(m.map.borrow().pools[&pool].scrub, now, "refused: unchanged");
        let (_, _, now) = m.set_scrub(pool, report, true).unwrap();
        assert!(!now.hole_repair);
        // Out of range.
        let bad = ScrubChange {
            hours: Some(1000),
            ..Default::default()
        };
        assert!(matches!(
            m.set_scrub(pool, bad, true),
            Err(ScrubRefused::Invalid(_))
        ));
        assert!(matches!(
            m.set_scrub(999, six, false),
            Err(ScrubRefused::Invalid(_))
        ));
    }

    /// D567: an undo's budget is the pool's writes, copies counted, split
    /// over the devices asked; a budget too small for each to get
    /// UNDO_MIN_KIB asks fewer, in turn.
    #[test]
    fn an_undo_budget_is_split_over_devices_and_copies() {
        let m = map();
        let (rep, ec) = (&m.pools[&1], &m.pools[&2]);
        // 1 MiB/s over 3 copies and 16 devices: 21 KiB/s each, 48 MiB/s
        // no longer (#743).
        assert_eq!(undo_share(1, rep, 16), (16, 21));
        // 1,000 devices: 21 of them at a time, 16 KiB/s each.
        assert_eq!(undo_share(1, rep, 1000), (21, 16));
        // EC 2+1 writes 1.5 times what it rewrites.
        assert_eq!(undo_share(1, ec, 4), (4, 170));
        assert_eq!(undo_share(1024, rep, 0), (1, 349525));
    }

    /// D570: turned off, a pool keeps the rate it had for its sweeps, or
    /// the one given; turned on again, it keeps that rate unless given
    /// another; the default rate isn't kept.
    #[test]
    fn a_pool_keeps_its_dedup_rate_while_off() {
        use hyperstor_map::DedupSettings;
        let on = |rate_mib| DedupChange::On {
            cold_after: Some(60),
            every_hours: None,
            rate_mib,
        };
        let paced = DedupSettings {
            rate_mib: 1,
            ..DedupSettings::new(60)
        };
        let off = DedupChange::Off { rate_mib: None };
        assert_eq!(off.apply(Some(paced), None), Ok((None, Some(1))));
        assert_eq!(
            off.apply(Some(DedupSettings::new(60)), None),
            Ok((None, None)),
            "the default isn't kept"
        );
        assert_eq!(off.apply(None, Some(4)), Ok((None, Some(4))));
        let given = DedupChange::Off { rate_mib: Some(8) };
        assert_eq!(given.apply(Some(paced), None), Ok((None, Some(8))));
        assert_eq!(given.apply(None, Some(4)), Ok((None, Some(8))));
        assert_eq!(
            DedupChange::Off { rate_mib: Some(64) }.apply(None, Some(4)),
            Ok((None, None))
        );
        assert!(
            DedupChange::Off { rate_mib: Some(0) }
                .apply(None, None)
                .is_err()
        );
        assert!(
            DedupChange::Off {
                rate_mib: Some(1025)
            }
            .apply(None, None)
            .is_err()
        );
        assert_eq!(
            on(None).apply(None, Some(4)),
            Ok((
                Some(DedupSettings {
                    rate_mib: 4,
                    ..DedupSettings::new(60)
                }),
                None
            ))
        );
        assert_eq!(
            on(Some(16)).apply(None, Some(4)),
            Ok((
                Some(DedupSettings {
                    rate_mib: 16,
                    ..DedupSettings::new(60)
                }),
                None
            ))
        );
        assert_eq!(
            on(None).apply(None, None),
            Ok((Some(DedupSettings::new(60)), None))
        );
        assert_eq!(on(None).apply(Some(paced), None), Ok((Some(paced), None)));
    }

    /// D555: `UndoDedup`'s round is refused for a pool with dedup on and
    /// a pool that isn't there, and asks nothing once the pool is
    /// nearfull, saying so; pools' sweeps are answered with what the last
    /// measured.
    #[test]
    fn dedup_undo_stops_at_nearfull_and_is_refused_with_dedup_on() {
        use hyperstor_proto::Msg;
        let mut mp = map();
        mp.pools.get_mut(&2).unwrap().dedup = Some(DedupSettings::new(60));
        let m = Meta::new(mp);
        hyperstor_reactor::block_on(async move {
            let e = m.clone().dedup_undo_round(2, None).await.unwrap_err();
            assert!(e.contains("has dedup on"), "{e}");
            let e = m.clone().dedup_undo_round(9, None).await.unwrap_err();
            assert!(e.contains("no pool 9"), "{e}");
            let devices: Vec<u32> = m.published.borrow().devices.keys().copied().collect();
            for &d in &devices {
                m.handle(Ok(Msg::DeviceSpace {
                    device: d,
                    total_bytes: 1000,
                    free_bytes: 100,
                }));
            }
            let r = m.clone().dedup_undo_round(1, None).await.unwrap();
            let why = r.nearfull.as_deref().unwrap_or_default();
            assert!(why.contains("pool 1 is nearfull"), "{r:?}");
            assert!(why.contains("90.0% used, past 85.0%"), "{r:?}");
            assert_eq!((r.rewritten, r.finished, r.total), (0, false, 64));
            assert!(m.dedup_sweeps().is_empty(), "never swept");
        });
    }

    /// D27, D182: ratios are set together or one at a time, checked; a
    /// device past `backfillfull` is marked in the map from its report,
    /// and cleared a percent below.
    #[test]
    fn full_ratios_and_devices_past_backfillfull() {
        use hyperstor_proto::Msg;
        let m = Meta::new(map());
        let report = |device: u32, used: u64| {
            m.handle(Ok(Msg::DeviceSpace {
                device,
                total_bytes: 1000,
                free_bytes: 1000 - used,
            }))
        };
        let epoch = m.map.borrow().epoch;
        let (e, r) = m.set_full_ratios(None, None, Some(970)).unwrap();
        assert_eq!(
            (e, r.nearfull, r.backfillfull, r.full),
            (epoch + 1, 850, 900, 970)
        );
        assert_eq!(
            m.set_full_ratios(None, None, Some(970)),
            Ok((epoch + 1, r)),
            "no change"
        );
        assert!(
            m.set_full_ratios(Some(950), None, None).is_err(),
            "nearfull above backfillfull"
        );
        assert!(
            m.set_full_ratios(None, None, Some(995)).is_err(),
            "past 99 %"
        );
        assert_eq!(
            m.map.borrow().full_ratios,
            r,
            "a refused change leaves them"
        );
        report(0, 900);
        assert!(m.map.borrow().backfillfull.is_empty(), "at it, not past it");
        report(0, 901);
        assert!(m.map.borrow().backfillfull.contains(&0));
        let marked = m.map.borrow().epoch;
        assert!(marked > epoch + 1);
        report(0, 895);
        assert_eq!(m.map.borrow().epoch, marked, "within a percent: kept");
        report(0, 890);
        assert!(m.map.borrow().backfillfull.is_empty());
        report(99, 999);
        assert!(m.map.borrow().backfillfull.is_empty(), "no such device");
        // Each change of a device's fullness is noted (and audited), at
        // once when the ratios change.
        report(1, 650);
        m.set_full_ratios(Some(500), Some(600), Some(700)).unwrap();
        assert_eq!(
            m.fullness.borrow().get(&1),
            Some(&fullness::Level::Backfillfull)
        );
        assert!(m.map.borrow().backfillfull.contains(&1));
        report(1, 750);
        assert_eq!(m.fullness.borrow().get(&1), Some(&fullness::Level::Full));
    }

    /// A replicated member (D72, D73): a follower serves the map and
    /// redirects the leader's requests; a new leader grants leases at
    /// once but changes no role until 1.25 leases have passed; a member
    /// that loses the lead stops changing roles.
    #[test]
    fn members_redirect_and_a_new_leader_waits_out_old_leases() {
        use hyperstor_proto::*;
        use replica::{Leading, ToReactor};
        let lease = Duration::from_millis(200);
        let (commits, mut committed) = tokio::sync::mpsc::unbounded_channel::<replica::Commit>();
        let m = Meta::replicated(map(), lease, commits);
        let leader: SocketAddr = "127.0.0.1:7777".parse().unwrap();
        hyperstor_reactor::block_on(async move {
            let (tx, rx) = hyperstor_reactor::chan::channel();
            hyperstor_reactor::spawn(m.clone().follow(rx));
            let settle = || hyperstor_reactor::time::sleep(Duration::from_millis(20));
            // Before an election: a follower with no leader to name.
            let beat = || m.handle(Ok(Msg::Heartbeat { node: 1 }));
            assert!(
                matches!(beat(), Msg::Error { code: Code::NotLeader, ref detail, .. } if detail.is_empty())
            );
            let space = Msg::DeviceSpace {
                device: 0,
                total_bytes: 1 << 30,
                free_bytes: 1 << 29,
            };
            assert!(matches!(
                m.handle(Ok(space)),
                Msg::Error {
                    code: Code::NotLeader,
                    ..
                }
            ));
            assert!(m.space.borrow().is_empty());
            // A metadata server's heartbeats, both kinds: one this member
            // kept to itself would never count with the leader.
            let (id, addr) = ("fsmeta-1".to_string(), "127.0.0.1:7450".to_string());
            for beat in [
                Msg::FsHeartbeat {
                    id: id.clone(),
                    addr: addr.clone(),
                },
                Msg::FsBeat { id, addr, rooms: 0 },
            ] {
                let r = m.handle(Ok(beat));
                assert!(
                    matches!(
                        r,
                        Msg::Error {
                            code: Code::NotLeader,
                            ..
                        }
                    ),
                    "{r:?}"
                );
            }
            assert!(m.fs_beats.borrow().is_empty());
            assert!(matches!(
                m.handle(Ok(Msg::GetMap { have_epoch: 0 })),
                Msg::Map { .. }
            ));
            tx.send(ToReactor::Leader(Leading::Other(leader))).unwrap();
            settle().await;
            assert!(
                matches!(beat(), Msg::Error { code: Code::NotLeader, ref detail, .. } if *detail == leader.to_string())
            );
            assert!(m.set_device_in(0, false).is_err());
            // The store's map arrives; then this member is elected.
            tx.send(ToReactor::Applied(Box::new(m.published.borrow().clone())))
                .unwrap();
            tx.send(ToReactor::Leader(Leading::Me)).unwrap();
            settle().await;
            assert!(matches!(m.role(), Role::Leader { .. }));
            assert!(
                matches!(beat(), Msg::HeartbeatOk { lease_ms: 200, .. }),
                "leases at once"
            );
            assert!(
                !m.may_change_roles(),
                "no role changes before the old leases end"
            );
            hyperstor_reactor::time::sleep(lease + lease / 4).await;
            assert!(m.may_change_roles());
            // A change it publishes goes through the group first.
            m.set_device_in(0, false).unwrap();
            let pub_ = hyperstor_reactor::spawn(m.clone().publisher());
            let c = loop {
                if let Ok(c) = committed.try_recv() {
                    break c;
                }
                settle().await;
            };
            assert!(
                c.map.epoch > m.published.borrow().epoch,
                "not visible before it commits"
            );
            c.reply.send(Ok(())).unwrap();
            settle().await;
            assert_eq!(m.published.borrow().epoch, c.map.epoch);
            drop(pub_);
            // Lost the lead: back to redirecting.
            tx.send(ToReactor::Leader(Leading::Unknown)).unwrap();
            settle().await;
            assert!(!m.may_change_roles());
            assert!(matches!(
                beat(),
                Msg::Error {
                    code: Code::NotLeader,
                    ..
                }
            ));
        });
    }

    /// #369: a device reports a drive that isn't answering; the leader
    /// answers `DriveState` with it (what a follower's status asks), its own
    /// view has it, and health warns of it. A later report that answers
    /// clears it.
    #[test]
    fn a_drive_not_answering_reaches_health() {
        use hyperstor_proto::*;
        let meta = Meta::new(map());
        let report = |note: &str| {
            meta.handle(Ok(Msg::PerfReport {
                report: perf::PerfReport {
                    device: 1000,
                    window_ms: 5000,
                    drive: Some(perf::Drive {
                        smart_note: note.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            }))
        };
        assert!(matches!(
            report("controller resetting: not read"),
            Msg::Noted { .. }
        ));
        let want = vec![(1000, "controller resetting: not read".to_string())];
        assert!(
            matches!(meta.handle(Ok(Msg::DriveState)), Msg::DriveStateOk { drives } if drives == want)
        );
        let v = meta.own_view(Instant::now());
        assert_eq!(v.drives, want);
        let mut s = crate::api::status(
            &meta.map.borrow(),
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        crate::api::drives(&mut s, &v.drives);
        assert_eq!(s.health, hyperstor_api::Health::HEALTH_WARN);
        assert!(
            s.reasons.iter().any(|r| r.text
                == "device 1000's drive isn't answering (controller resetting: not read)"),
            "{:?}",
            s.reasons
        );
        report("");
        assert!(
            matches!(meta.handle(Ok(Msg::DriveState)), Msg::DriveStateOk { drives } if drives.is_empty())
        );
    }

    /// I276: a device reports a fence for an epoch past the leader's map
    /// (left by a leader that never published it): the map takes that
    /// epoch, so publishing lifts it; an older fence, or a primary that
    /// can't peer (epoch 0), changes nothing. Both are listed as stuck,
    /// and health shows them as errors.
    #[test]
    fn a_fence_past_the_map_raises_its_epoch() {
        use hyperstor_proto::*;
        let meta = Meta::new(map());
        let e = meta.map.borrow().epoch;
        let stuck = |pgs: Vec<(u32, u32, u64)>| meta.handle(Ok(Msg::Stuck { device: 1000, pgs }));
        assert!(matches!(
            stuck(vec![(1, 2, e), (1, 3, 0)]),
            Msg::Noted { .. }
        ));
        assert_eq!(meta.map.borrow().epoch, e, "nothing past the map");
        assert!(matches!(stuck(vec![(1, 2, e + 40)]), Msg::Noted { .. }));
        assert_eq!(meta.map.borrow().epoch, e + 40);
        assert_eq!(meta.stuck_now(Instant::now()), vec![(1000, 1, 2, e + 40)]);
        meta.handle(Ok(Msg::Stuck {
            device: 2000,
            pgs: vec![(1, 5, 0)],
        }));
        let mut s = crate::api::status(
            &meta.map.borrow(),
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        );
        crate::api::stuck(&mut s, &meta.stuck_now(Instant::now()));
        assert_eq!(s.health, hyperstor_api::Health::HEALTH_ERROR);
        let text: Vec<&str> = s.reasons.iter().map(|r| r.text.as_str()).collect();
        assert!(
            text.iter()
                .any(|t| t.contains(&format!("fenced for map epoch {}", e + 40))
                    && t.contains("1.2 on device 1000")),
            "{text:?}"
        );
        assert!(
            text.iter()
                .any(|t| t.contains("failed to peer") && t.contains("1.5 on device 2000")),
            "{text:?}"
        );
        // A report counts for a few seconds only.
        assert!(meta.stuck_now(Instant::now() + STUCK_FOR).is_empty());
    }

    /// D236: a change to the map is answered once the map that has it is
    /// published, not when the working map has it; a change the map
    /// service can't commit in time is answered `NOT_PUBLISHED`.
    #[test]
    fn map_changes_are_answered_once_published() {
        use hyperstor_reactor::chan::{channel, oneshot};
        use hyperstor_reactor::time::sleep;
        use replica::{Leading, ToReactor};
        let lease = Duration::from_millis(100);
        let (commits, committed) = tokio::sync::mpsc::unbounded_channel::<replica::Commit>();
        let m = Meta::replicated(map(), lease, commits);
        hyperstor_reactor::block_on(async move {
            let (tx, rx) = channel();
            hyperstor_reactor::spawn(m.clone().follow(rx));
            tx.send(ToReactor::Applied(Box::new(m.published.borrow().clone())))
                .unwrap();
            tx.send(ToReactor::Leader(Leading::Me)).unwrap();
            sleep(lease + lease / 2).await;
            assert!(m.may_change_roles());
            let (admin, requests) = channel();
            hyperstor_reactor::spawn(m.clone().admin(requests, "127.0.0.1:1".parse().unwrap()));
            hyperstor_reactor::spawn(m.clone().publisher());
            let add = |port: u16| {
                let (reply, rx) = oneshot();
                admin
                    .send(Admin::AddDevice {
                        node: 3,
                        addr: format!("127.0.0.1:{port}").parse().unwrap(),
                        class: None,
                        reply,
                    })
                    .ok()
                    .unwrap();
                rx
            };
            let committed = Rc::new(RefCell::new(committed));
            let next_commit = move || {
                let committed = committed.clone();
                async move {
                    loop {
                        if let Ok(c) = committed.borrow_mut().try_recv() {
                            break c;
                        }
                        sleep(Duration::from_millis(5)).await;
                    }
                }
            };
            // Held at the commit: no answer, though the working map has it.
            let answer = Rc::new(RefCell::new(None));
            let rx = add(9001);
            let a = answer.clone();
            hyperstor_reactor::spawn(async move {
                *a.borrow_mut() = rx.recv().await;
            });
            let c = next_commit().await;
            sleep(Duration::from_millis(200)).await;
            assert!(
                answer.borrow().is_none(),
                "answered before it was published"
            );
            assert!(m.map.borrow().devices.contains_key(&3002));
            c.reply.send(Ok(())).unwrap();
            while answer.borrow().is_none() {
                sleep(Duration::from_millis(5)).await;
            }
            let (device, epoch) = answer.take().unwrap().unwrap();
            assert_eq!(device, 3002);
            assert!(m.published.borrow().epoch >= epoch);
            assert!(m.published.borrow().devices.contains_key(&3002));
            // Never committed: answered as not published, in time.
            let refuse = Rc::new(Cell::new(true));
            let r = refuse.clone();
            let next = next_commit.clone();
            hyperstor_reactor::spawn(async move {
                while r.get() {
                    let c = next().await;
                    let _ = c.reply.send(Err("no majority".into()));
                }
            });
            let t = Instant::now();
            let e = add(9002).recv().await.unwrap().unwrap_err();
            refuse.set(false);
            assert!(e.starts_with(NOT_PUBLISHED), "{e}");
            assert!(t.elapsed() < 4 * lease + Duration::from_secs(3));
        });
    }

    /// D259: a change to the hosts' realm bindings is answered once every
    /// storage node that is up holds the map that has it, or has lost its
    /// map lease, as a blocklist is, since nodes decide attaches by their
    /// own map; an unchanged view is answered at once.
    #[test]
    fn realm_bindings_are_answered_once_nodes_hold_them() {
        use hyperstor_reactor::chan::{channel, oneshot};
        use hyperstor_reactor::time::sleep;
        use replica::{Leading, ToReactor};
        let lease = Duration::from_millis(200);
        let (commits, committed) = tokio::sync::mpsc::unbounded_channel::<replica::Commit>();
        let m = Meta::replicated(map(), lease, commits);
        hyperstor_reactor::block_on(async move {
            let (tx, rx) = channel();
            hyperstor_reactor::spawn(m.clone().follow(rx));
            tx.send(ToReactor::Applied(Box::new(m.published.borrow().clone())))
                .unwrap();
            tx.send(ToReactor::Leader(Leading::Me)).unwrap();
            sleep(lease + lease / 2).await;
            assert!(m.may_change_roles());
            let (admin, requests) = channel();
            hyperstor_reactor::spawn(m.clone().admin(requests, "127.0.0.1:1".parse().unwrap()));
            hyperstor_reactor::spawn(m.clone().publisher());
            let up: Vec<u32> = {
                let p = m.published.borrow();
                p.devices
                    .values()
                    .filter(|d| p.nodes.get(&d.node).is_some_and(|n| n.up))
                    .map(|d| d.id)
                    .collect()
            };
            assert!(!up.is_empty(), "no storage node up to wait for");
            let committed = Rc::new(RefCell::new(committed));
            // Commits every change; the test's devices answer no pushes.
            let c2 = committed.clone();
            hyperstor_reactor::spawn(async move {
                loop {
                    if let Ok(c) = c2.borrow_mut().try_recv() {
                        let _ = c.reply.send(Ok(()));
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            });
            let bind = |realms: Vec<u32>| {
                let mut r = realms::Realms::default();
                r.hosts.insert("hv".into(), realms);
                let (reply, rx) = oneshot();
                admin
                    .send(Admin::SyncRealms {
                        realms: r,
                        projects: Default::default(),
                        reply,
                    })
                    .ok()
                    .unwrap();
                rx
            };
            // No node acknowledges the map: answered after 1.25 leases.
            let t = Instant::now();
            let epoch = bind(vec![1]).recv().await.unwrap().unwrap();
            assert!(t.elapsed() >= lease + lease / 4, "{:?}", t.elapsed());
            assert_eq!(m.published.borrow().host_realms["hv"], vec![1]);
            // Every node acknowledges it: answered as soon as they do.
            let rx = bind(vec![1, 2]);
            let answer = Rc::new(RefCell::new(None));
            let a = answer.clone();
            hyperstor_reactor::spawn(async move {
                *a.borrow_mut() = rx.recv().await;
            });
            while m.published.borrow().epoch <= epoch {
                sleep(Duration::from_millis(5)).await;
            }
            sleep(Duration::from_millis(20)).await;
            assert!(
                answer.borrow().is_none(),
                "answered before the nodes held it"
            );
            let now = m.published.borrow().epoch;
            let t = Instant::now();
            for d in &up {
                m.acked.borrow_mut().insert(*d, now);
            }
            while answer.borrow().is_none() {
                sleep(Duration::from_millis(5)).await;
            }
            assert!(t.elapsed() < lease / 2, "{:?}", t.elapsed());
            assert_eq!(answer.borrow_mut().take().unwrap(), Ok(now));
            // Unchanged: answered at once.
            let t = Instant::now();
            assert_eq!(bind(vec![1, 2]).recv().await.unwrap(), Ok(now));
            assert!(t.elapsed() < lease / 2, "{:?}", t.elapsed());
        });
    }

    /// I197: a follower's view of what only the leader knows comes from
    /// the leader over the map protocol, kept a second; with no leader,
    /// none. Devices' shard formats too (#497).
    #[test]
    fn a_follower_asks_the_leader_for_its_view() {
        use hyperstor_proto::*;
        use hyperstor_reactor::{block_on, net::*, spawn};
        use replica::{Leading, ToReactor};
        let leader = Meta::new(map());
        leader.handle(Ok(Msg::Heartbeat { node: 1 }));
        leader.handle(Ok(Msg::DeviceSpace {
            device: 7,
            total_bytes: 1 << 30,
            free_bytes: 1 << 29,
        }));
        leader.inconsistent.borrow_mut().insert((1, 2), 3);
        let formatted = *leader.map.borrow().devices.keys().next().unwrap();
        leader.handle(Ok(Msg::DeviceFormat {
            device: formatted,
            format: 4,
        }));
        let (commits, _committed) = tokio::sync::mpsc::unbounded_channel::<replica::Commit>();
        let f = Meta::replicated(map(), Duration::from_millis(200), commits);
        block_on(async move {
            assert_eq!(f.leader_view().await, None, "no leader known");
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = l.local_addr().unwrap();
            spawn(serve(l, leader.clone()));
            let (tx, rx) = hyperstor_reactor::chan::channel();
            spawn(f.clone().follow(rx));
            tx.send(ToReactor::Leader(Leading::Other(addr))).unwrap();
            hyperstor_reactor::time::sleep(Duration::from_millis(20)).await;
            let v = f.leader_view().await.expect("the leader's view");
            assert_eq!(v.space.get(&7), Some(&(1 << 30, 1 << 29)));
            assert_eq!(v.inconsistent.get(&(1, 2)), Some(&3));
            assert!(v.heard[&1] < Duration::from_secs(1), "{v:?}");
            assert_eq!(v.formats.get(&formatted), Some(&4), "{v:?}");
            // Kept a second: a change on the leader shows after.
            leader.handle(Ok(Msg::DeviceSpace {
                device: 7,
                total_bytes: 1 << 30,
                free_bytes: 1 << 28,
            }));
            assert_eq!(f.leader_view().await.unwrap().space[&7].1, 1 << 29);
            hyperstor_reactor::time::sleep(LEADER_VIEW_FOR).await;
            assert_eq!(f.leader_view().await.unwrap().space[&7].1, 1 << 28);
            // The leader answers only as leader.
            assert!(matches!(
                f.handle(Ok(Msg::LeaderState)),
                Msg::Error {
                    code: Code::NotLeader,
                    ..
                }
            ));
        });
    }

    /// #796: scrub records the store refuses are written again at the next
    /// interval, as they are by then, with no new report; those refused in
    /// an earlier lead are not.
    #[test]
    fn scrub_records_refused_are_written_again() {
        use hyperstor_reactor::{block_on, spawn};
        const EVERY: Duration = Duration::from_millis(20);
        let dir = tempfile::tempdir().unwrap();
        let db = std::sync::Arc::new(store::Db::create(dir.path().join("map.redb")).unwrap());
        let m = Meta::new(map());
        let at = *m.published.borrow().pgs.keys().next().unwrap();
        let (tried, tries) = std::sync::mpsc::channel();
        let mut refuse = 3;
        m.keep_scrubs_by(db.clone(), move |db, batch| {
            let _ = tried.send(batch.len());
            if refuse > 0 {
                refuse -= 1;
                return Err("refused for the test".into());
            }
            scrubs::write(db, batch)
        });
        let detail = hyperstor_proto::ScrubDetail {
            started: 1_700_000_000,
            compared: 12,
            ..Default::default()
        };
        m.scrub_reported(at.0, at.1, 0, Some(&detail));
        // As if refused before this member lost the lead and took it again.
        let gone = (u32::MAX, 0);
        let of_term = |t: u64| {
            let s = m.scrub_store.borrow();
            s.as_ref().unwrap().refused.lock().unwrap().push((t, gone));
        };
        of_term(m.lead_gen.get() + 1);
        let pgs = m.published.borrow().pgs.len();
        block_on(async move {
            spawn(m.clone().scrub_writer(EVERY));
            let t = Instant::now();
            loop {
                let kept = scrubs::load(&db).unwrap();
                if kept.len() == pgs {
                    assert_eq!(kept[&at].light_at(), 1_700_000_000);
                    break;
                }
                assert!(t.elapsed() < Duration::from_secs(10), "never written");
                hyperstor_reactor::time::sleep(EVERY).await;
            }
            // Once written, nothing is left to write.
            hyperstor_reactor::time::sleep(EVERY * 5).await;
        });
        assert_eq!(tries.try_iter().collect::<Vec<_>>(), [pgs; 4]);
    }

    #[test]
    fn map_service_answers() {
        use hyperstor_proto::*;
        use hyperstor_reactor::{block_on, net::*, spawn};
        let m = Meta::new(map());
        let want = m.map.borrow().clone();
        block_on(async move {
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = l.local_addr().unwrap();
            spawn(serve(l, m));
            let s = TcpStream::connect(addr).await.unwrap();
            let (w, _) = s
                .write_all(encode_frame(9, &Msg::GetMap { have_epoch: 0 }, &[]))
                .await;
            w.unwrap();
            let (r, hb) = s.read_exact(vec![0; HEADER_LEN]).await;
            r.unwrap();
            let h = Header::decode(hb[..].try_into().unwrap()).unwrap();
            assert_eq!(h.req, 9);
            let (r, body) = s.read_exact(vec![0; h.body_len as usize]).await;
            r.unwrap();
            let Msg::Map { epoch, map } = Msg::decode(h.kind, &body).unwrap() else {
                panic!()
            };
            assert_eq!(epoch, want.epoch);
            assert_eq!(ClusterMap::decode(&map).unwrap(), want);
        });
    }
}
