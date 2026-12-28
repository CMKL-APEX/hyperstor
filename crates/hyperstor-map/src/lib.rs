//! The cluster map (spec/06-metadata.md §4.1): nodes, devices (one per engine
//! shard), pools and each PG's acting set; the first member of an acting
//! set is the PG's primary. [`ClusterMap::recompute`] places every PG with
//! `hyperstor-placement`; EC pools keep shard positions across changes
//! (01-implementation-notes.md I16). Each device records the address its
//! reactor listens on.
//!
//! Its own crate so that clients (`hyperstor-client`) and the map service
//! (`hyperstor-meta`, which re-exports it) can both use it, and the map
//! service can use the client.

use hyperstor_codec::{Dec, DecodeError, Enc};
use hyperstor_placement::{Device, Domain, Rule, Topology, assign_positions};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

pub use hyperstor_fabric::model::{Lending, Role as PortRole};

#[derive(Debug, Clone, PartialEq)]
pub struct NodeInfo {
    pub id: u32,
    pub reactors: u32,
    pub rack: u32,
    pub up: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeviceInfo {
    pub id: u32,
    pub node: u32,
    /// The engine shard, and so the reactor, that serves this device.
    pub shard: u32,
    /// Where that reactor listens.
    pub addr: SocketAddr,
    pub weight: f64,
    pub class: String,
    pub up_in: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolKind {
    Replicated,
    Ec {
        k: u8,
        m: u8,
    },
    /// Recomputable data (04-decisions.md D45, 09-replication.md §8.7): `size`
    /// copies, lost without recovery.
    Cache,
}

/// The cluster's mode for the data path's mutual TLS (D373;
/// 30-data-path-tls.md §33.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DataTls {
    /// No connection authenticates: `StartTls` is refused. What a cluster
    /// from before it runs in until an operator says otherwise (D380).
    #[default]
    Off,
    /// A caller with an identity asks, and is authenticated; one that
    /// doesn't ask is still served.
    Allow,
    /// Only `Hello`, `Ping` and `StartTls` are served before the
    /// handshake.
    Require,
}

impl DataTls {
    pub const ALL: [DataTls; 3] = [DataTls::Off, DataTls::Allow, DataTls::Require];

    pub fn as_str(self) -> &'static str {
        match self {
            DataTls::Off => "off",
            DataTls::Allow => "allow",
            DataTls::Require => "require",
        }
    }

    pub fn parse(s: &str) -> Option<DataTls> {
        DataTls::ALL.into_iter().find(|m| m.as_str() == s)
    }
}

impl ClusterMap {
    /// Whether an authenticated session to or from `ip` stays encrypted
    /// (D25, D405; 30-data-path-tls.md §33.9): the cluster encrypts, and
    /// `ip` is on no network marked trusted. An address on no network is
    /// encrypted: only a network the operator named can be marked
    /// trusted. A loopback address never leaves the host: encrypted only
    /// where a network not marked trusted names it.
    pub fn encrypts(&self, ip: std::net::IpAddr) -> bool {
        if !self.data_tls_encrypt || self.data_tls == DataTls::Off {
            return false;
        }
        let ip = match ip {
            std::net::IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, std::net::IpAddr::V4),
            v4 => v4,
        };
        let mut on = self.networks.values().filter(|n| n.contains(ip));
        if ip.is_loopback() {
            let named: Vec<_> = on.collect();
            !named.is_empty() && named.iter().all(|n| !n.trusted)
        } else {
            !on.any(|n| n.trusted)
        }
    }

    /// Whether sessions to or from `ip` may move to queue pairs
    /// (13-protocol.md §13.2), and then on which fabric and in which
    /// traffic class (D31): `ip` is on a network that carries data and
    /// lists `ib` or `roce`, by its subnet or as the address of an
    /// endpoint there (a network matched by an InfiniBand subnet prefix
    /// holds no address of its own). The first such network by name.
    /// None where they stay on TCP.
    ///
    /// Both ends ask it of the address the caller dialled, so with the
    /// same map they agree; with different ones the session stays on
    /// TCP, since the caller doesn't ask or the answerer refuses.
    pub fn rdma(&self, ip: std::net::IpAddr) -> Option<Rdma> {
        let ip = match ip {
            std::net::IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, std::net::IpAddr::V4),
            v4 => v4,
        };
        let endpoint_on = |name: &str| {
            self.endpoints
                .values()
                .flatten()
                .any(|(net, a)| net == name && a.ip() == ip)
        };
        self.networks
            .iter()
            .find(|(name, n)| {
                n.transports != Transports::TCP
                    && n.kind != NetKind::Control
                    && (n.contains(ip) || endpoint_on(name))
            })
            .map(|(_, n)| match n.transports.roce() {
                true => Rdma::Roce {
                    dscp: n.dscp,
                    priority: n.priority,
                    subnet: n.subnet,
                },
                false => Rdma::Ib {
                    service_level: n.service_level,
                },
            })
    }
}

/// A revoked certificate or identity as the map carries it (D384;
/// 30-data-path-tls.md §33.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevokedCert {
    /// Refused until then (Unix seconds): its certificate is useless
    /// after.
    pub until_unix: u64,
    /// When it was revoked: an identity's revocation covers certificates
    /// issued until then.
    pub revoked_unix: u64,
}

/// What a whole identity's revocation is keyed by in
/// [`ClusterMap::revoked`], before the identity's URI; a certificate's is
/// keyed by its serial.
pub const REVOKED_ID_PREFIX: &str = "id:";

#[derive(Debug, Clone, PartialEq)]
pub struct PoolInfo {
    pub id: u32,
    pub name: String,
    pub kind: PoolKind,
    /// Copies (replicated) or k + m (EC).
    pub size: u8,
    pub min_size: u8,
    pub pg_count: u32,
    pub domain: Domain,
    pub chunk_size: u32,
    /// The device classes the pool places on (D164); empty: every device,
    /// as pools made before class sets do (D171).
    pub classes: Vec<String>,
    /// Devices added to the pool beyond its classes, and devices removed
    /// from it (D180).
    pub added: BTreeSet<u32>,
    pub removed: BTreeSet<u32>,
    /// The PGs placed on their own (D173): a PG at or past it is placed
    /// as its parent ([`PoolInfo::placed_as`]), so a PG a split made stays
    /// on its parent's devices until this rises past it. `pg_count` but
    /// after a split, until it has risen.
    pub placement: u32,
    /// A split under way (D187): the count doubles PG by PG.
    pub split: Option<Split>,
    /// Whether the map service doubles the PG count as devices are added
    /// (D174, D184).
    pub autoscale: bool,
    /// Cache pools: how long, in seconds, a PG waits for a down member
    /// before moving to devices without its data (D189); 0 moves at once.
    /// Other kinds keep the default and don't use it.
    pub cache_grace: u32,
    /// How scrub checks the pool's copies (D224).
    pub scrub: ScrubSettings,
    /// Whether the pool's reactors serve a client only what it has shown
    /// a sealed capability for (D371; 29-hsfs.md §32.6). Off: as before.
    pub capabilities: bool,
    /// Dedup (34-dedup.md §37.10.7, D494): on with its settings; None:
    /// off, as by default.
    pub dedup: Option<DedupSettings>,
    /// While dedup is off: the rate, in MiB/s a device, that the pool's
    /// sweeps write at while content objects are left (D570), kept from
    /// when dedup was on or set with it off. None: the default,
    /// [`DedupSettings::RATE_MIB`]; always None while dedup is on, whose
    /// settings carry the rate.
    pub dedup_off_rate: Option<u16>,
}

/// A pool's dedup settings while dedup is on (34-dedup.md §37.10.3, D503,
/// D546).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupSettings {
    /// The seconds a head chunk's revision must hold before the pass takes
    /// it (`cold-after`, D503).
    pub cold_after: u32,
    /// A chunk version the pass hashed is read again, at the same
    /// revision, once in this many hours: a round (D546).
    pub every_hours: u16,
    /// The most a pass reads, per device, in MiB a second (D546).
    pub rate_mib: u16,
}

impl DedupSettings {
    /// A day, as D503 has it.
    pub const COLD_AFTER: u32 = 86_400;
    /// A round a day, as scrub's interval (D224).
    pub const EVERY_HOURS: u16 = 24;
    /// As deep scrub's rate (D224).
    pub const RATE_MIB: u16 = 64;

    /// The defaults with `cold_after`.
    pub fn new(cold_after: u32) -> Self {
        DedupSettings {
            cold_after,
            every_hours: Self::EVERY_HOURS,
            rate_mib: Self::RATE_MIB,
        }
    }

    /// Whether the round and rate are the defaults: then the map needn't
    /// carry them (format 32).
    pub fn paced_by_default(&self) -> bool {
        self.every_hours == Self::EVERY_HOURS && self.rate_mib == Self::RATE_MIB
    }

    /// Why the settings are out of range, if they are.
    pub fn check(&self) -> Result<(), String> {
        if !(1..=720).contains(&self.every_hours) {
            return Err(format!(
                "dedup every {} hours is outside 1-720",
                self.every_hours
            ));
        }
        // As low as 1 MiB/s, so passes fit a cluster's write cap (D566).
        if !(1..=1024).contains(&self.rate_mib) {
            return Err(format!(
                "a dedup rate of {} MiB/s is outside 1-1024",
                self.rate_mib
            ));
        }
        Ok(())
    }
}

/// A pool's scrub settings (D224; 28-scrub.md §31.2). Every pool has
/// them; cache pools aren't scrubbed and keep the defaults unused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrubSettings {
    /// Every PG is light-scrubbed once in this many hours; 0: scrub off.
    pub hours: u16,
    /// Every this-many passes, the first included, is deep.
    pub deep_every: u8,
    /// Copies holding zeros where another has holes are replaced (D223,
    /// D225); off, they are only reported (the dry run).
    pub hole_repair: bool,
    /// The most a deep scrub reads, per device, in MiB a second.
    pub deep_rate_mib: u16,
}

impl Default for ScrubSettings {
    fn default() -> Self {
        ScrubSettings {
            hours: 24,
            deep_every: 7,
            hole_repair: true,
            deep_rate_mib: 64,
        }
    }
}

impl ScrubSettings {
    /// The longest interval that isn't weakening (D226): a week.
    pub const HOURS_WEAK: u16 = 168;
    /// The slowest deep rate that isn't weakening (D226).
    pub const RATE_WEAK: u16 = 32;

    /// Why the settings are out of range, if they are.
    pub fn check(&self) -> Result<(), String> {
        if self.hours > 720 {
            return Err(format!(
                "scrub hours {} is past 720 (30 days); 0 turns scrub off",
                self.hours
            ));
        }
        if !(1..=28).contains(&self.deep_every) {
            return Err(format!(
                "deep every {} passes is outside 1-28",
                self.deep_every
            ));
        }
        if !(8..=1024).contains(&self.deep_rate_mib) {
            return Err(format!(
                "a deep rate of {} MiB/s is outside 8-1024",
                self.deep_rate_mib
            ));
        }
        Ok(())
    }

    /// What in these settings checks less than the defaults (D226), in
    /// words; empty if nothing does.
    pub fn weakened(&self) -> Vec<String> {
        let d = ScrubSettings::default();
        let mut w = Vec::new();
        if self.hours == 0 {
            w.push("scrub is off".to_string());
        } else if self.hours > Self::HOURS_WEAK {
            w.push(format!("scrub every {} hours", self.hours));
        }
        if self.deep_every > d.deep_every {
            w.push(format!("deep every {} passes", self.deep_every));
        }
        if !self.hole_repair {
            w.push("holes only reported".to_string());
        }
        if self.deep_rate_mib < Self::RATE_WEAK {
            w.push(format!("deep scrub at {} MiB/s", self.deep_rate_mib));
        }
        w
    }

    /// What `new` weakens compared with `self` (D226): each setting that
    /// newly checks less than the defaults, or less than it did.
    pub fn weakens(&self, new: &ScrubSettings) -> Vec<String> {
        let was = self.weakened();
        let mut w: Vec<String> = new
            .weakened()
            .into_iter()
            .filter(|x| !was.contains(x))
            .collect();
        // Already weak, and weaker still.
        if w.is_empty() {
            let less = (new.hours == 0 && self.hours != 0)
                || (self.hours != 0 && new.hours > self.hours.max(Self::HOURS_WEAK))
                || new.deep_every > self.deep_every.max(ScrubSettings::default().deep_every)
                || new.deep_rate_mib < self.deep_rate_mib.min(Self::RATE_WEAK);
            if less {
                w = new.weakened();
            }
        }
        w
    }
}

/// How long a cache PG waits for a down member unless its pool says
/// otherwise (D189): longer than a host's restart.
pub const CACHE_GRACE_SECS: u32 = 60;

/// A pool's split under way (24-pools-and-devices.md §27.5, D187): to
/// twice `pg_count` PGs, PG by PG. A marked PG's members move the objects
/// of its new sibling (`pg + pg_count`) to its keys and report it; once
/// all have, it flips: the sibling joins the map on the PG's devices,
/// and keys go to it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Split {
    /// PGs being split now.
    pub marked: BTreeSet<u32>,
    /// PGs split: their siblings are in the map.
    pub done: BTreeSet<u32>,
}

impl PoolInfo {
    /// The pool's PGs: `0..pg_count`, and the siblings of the PGs a split
    /// under way has flipped.
    pub fn pgs(&self) -> impl Iterator<Item = u32> + '_ {
        let n = self.pg_count;
        (0..n).chain(
            self.split
                .iter()
                .flat_map(move |s| s.done.iter().map(move |p| p + n)),
        )
    }

    /// The PG whose placement PG `pg` takes (D173): itself below the
    /// placement count, else its parent, the PG it was split from. Raising
    /// the count by k moves k PGs to their own devices and no other.
    pub fn placed_as(&self, pg: u32) -> u32 {
        let full = if self.split.is_some() {
            self.pg_count * 2
        } else {
            self.pg_count
        };
        if pg < self.placement || full < 2 {
            pg
        } else {
            pg - full / 2
        }
    }

    /// The PG of a stored key (24-pools-and-devices.md §27.5): by
    /// [`hyperstor_placement::key_pg`], under twice the count for a key
    /// whose PG a split under way has flipped.
    pub fn pg_of_key(&self, ns: u8, name: &[u8]) -> u32 {
        let Some(s) = &self.split else {
            return hyperstor_placement::key_pg(ns, name, self.pg_count);
        };
        let q = hyperstor_placement::key_pg(ns, name, self.pg_count * 2);
        let parent = q % self.pg_count;
        if q != parent && !s.done.contains(&parent) {
            parent
        } else {
            q
        }
    }

    /// Whether the pool may place on `device` (D164, D180): of one of its
    /// classes (any, without classes) or added to it, and not removed.
    /// Whether the device is in, weighted and not a hard disk for `.meta`
    /// is placement's to check.
    pub fn uses(&self, device: &DeviceInfo) -> bool {
        !self.removed.contains(&device.id)
            && (self.classes.is_empty()
                || self.classes.contains(&device.class)
                || self.added.contains(&device.id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgInfo {
    /// Map epoch of the last change to this PG's `up` or `acting` set.
    pub epoch: u64,
    /// Devices that hold every acknowledged write and serve the PG,
    /// primary first (07-placement.md §5.3). For EC pools the position is the shard
    /// index, and a missing shard is `NO_DEVICE`.
    pub acting: Vec<u32>,
    /// Where placement wants the PG. Members of `up` not in `acting` are
    /// being backfilled: they receive new writes and a copy of every
    /// object, then join `acting`.
    pub up: Vec<u32>,
}

impl PgInfo {
    pub fn primary(&self) -> Option<u32> {
        self.acting.first().copied().filter(|d| *d != NO_DEVICE)
    }

    /// Members of `up` still being backfilled.
    pub fn backfilling(&self) -> impl Iterator<Item = u32> + '_ {
        self.up
            .iter()
            .copied()
            .filter(|d| *d != NO_DEVICE && !self.acting.contains(d))
    }

    /// Devices with a live copy in `acting`.
    pub fn acting_count(&self) -> usize {
        self.acting.iter().filter(|d| **d != NO_DEVICE).count()
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ClusterMap {
    pub epoch: u64,
    pub cluster_id: u128,
    pub nodes: BTreeMap<u32, NodeInfo>,
    pub devices: BTreeMap<u32, DeviceInfo>,
    pub pools: BTreeMap<u32, PoolInfo>,
    pub pgs: BTreeMap<(u32, u32), PgInfo>,
    /// Client instances storage nodes refuse (06-metadata.md §4.1, §9): the
    /// map epoch each was added at, and when it expires (Unix seconds).
    pub blocklist: BTreeMap<u64, Blocked>,
    /// Devices marked out because their node stayed down past the
    /// down-out interval (07-placement.md §5.3); marked in again when it
    /// returns. Devices an operator marked out are not here.
    pub auto_out: BTreeSet<u32>,
    /// Devices that failed (09-replication.md §15): out until an operator
    /// marks them in.
    pub failed: BTreeSet<u32>,
    /// Devices whose weight an operator set (04-decisions.md D158): the map
    /// service keeps it as set instead of following the device's capacity.
    pub fixed_weights: BTreeSet<u32>,
    /// Each device's kind, as its node reports it (24-pools-and-devices.md
    /// §27.2.4, D178).
    pub kinds: BTreeMap<u32, DeviceKind>,
    /// Devices whose class an operator set (`SetDeviceClass`, or a class
    /// given to `AddDevice`); the others take their kind as class (D178).
    pub fixed_classes: BTreeSet<u32>,
    /// The ids of deleted pools (24-pools-and-devices.md §27.3.4, D181):
    /// never given again, and a device deletes what it still holds of
    /// them. Why: clients, the host read cache and copies on devices that
    /// were down name data by pool id.
    pub deleted_pools: BTreeSet<u32>,
    /// The ids of removed devices and nodes (24-pools-and-devices.md
    /// §27.2.5, D186): never given again. Why: a device's id is in its
    /// superblock and a node's in its devices' ids; one given again would
    /// let an old device or host pass for the new one.
    pub removed_devices: BTreeSet<u32>,
    pub removed_nodes: BTreeSet<u32>,
    /// Each cache PG's generation (D188), where it isn't 0: it moves when
    /// a member joins without the PG's data, and a device drops what it
    /// holds of a PG whose generation isn't the one it last served.
    pub cache_gens: BTreeMap<(u32, u32), u64>,
    /// Cache PGs the next [`ClusterMap::recompute`] backfills if it moves
    /// them, rather than starting their new members empty (D188); empty
    /// after it, and not in the encoding.
    pub keep_acting: BTreeSet<(u32, u32)>,
    /// Flapping nodes whose copies lead no replicated PG another copy can
    /// lead (D459): their devices go last in `up` and `acting` where they
    /// would be first. The leader's, from its flap damping; not in the
    /// encoding.
    pub lead_away: BTreeSet<u32>,
    /// Down nodes that cache pools wait for (D189), as (pool, node): their
    /// devices count as live for the pool's placement, so its PGs keep
    /// them, and the data on them, until the node is back or the pool's
    /// grace has passed. The map service's leader keeps it.
    pub cache_held: BTreeSet<(u32, u32)>,
    /// Cache PGs whose wait a write ended (D189): placed without the held
    /// nodes, so they move now. Dropped with their pool's last held node.
    pub cache_released: BTreeSet<(u32, u32)>,
    /// The fullness thresholds every device is held to (04-decisions.md
    /// D27, D182).
    pub full_ratios: FullRatios,
    /// Devices past `backfillfull`, from their space reports to the
    /// leader (D182): primaries start no backfill to them.
    pub backfillfull: BTreeSet<u32>,
    /// The cluster's networks, by name (26-networks.md §29.3, D206).
    pub networks: BTreeMap<String, NetworkDef>,
    /// Devices' endpoints beyond `addr` (D207): the reactor listens on
    /// each, as (network, address).
    pub endpoints: BTreeMap<u32, Vec<(String, SocketAddr)>>,
    /// Endpoints peers report silent (D210): senders take the device's
    /// others. The leader keeps it from peer reports.
    pub endpoints_down: BTreeSet<SocketAddr>,
    /// Nodes' network ports, as `NODE/NETDEV` (26-networks.md §29.3,
    /// §29.8; D209, D237): the role the operator set, and the fabric
    /// reconciler's leases and weights, which the leader keeps.
    pub ports: BTreeMap<String, PortInfo>,
    /// Orchestrators' claims on ports, by `NODE/NETDEV` (26-networks.md
    /// §29.9, D205, D239): one holder per port, until it lapses.
    pub claims: BTreeMap<String, ClaimInfo>,
    /// When `compute` ports are lent to storage (D209): the cluster's
    /// setting, `None` for the default (`idle`, D238), and ports' own.
    pub lending: Option<Lending>,
    pub port_lending: BTreeMap<String, Lending>,
    /// Hosts bound to realms (20-tenants.md §24.8, D251, D259), by the
    /// name each gives at `Hello` (D261): a bound host attaches only
    /// volumes of its realms. The map service mirrors them from its
    /// realm rows.
    pub host_realms: BTreeMap<String, Vec<u32>>,
    /// Tenants not in the realm `default` (D248), while any host is
    /// bound: what storage nodes need to find a volume's realm.
    pub tenant_realms: BTreeMap<u32, u32>,
    /// Projects moved to another tenant since they were made (20-tenants.md
    /// §24.9.1, D303), and their tenant now, while any host is bound: a
    /// volume's header names its project and the tenant it was made in, so
    /// a moved project's volumes take their tenant from here.
    pub project_tenants: BTreeMap<u32, u32>,
    /// Whether connections on the storage network authenticate (D373;
    /// 30-data-path-tls.md §33.4).
    pub data_tls: DataTls,
    /// Whether authenticated sessions stay encrypted on networks not
    /// marked trusted (D405; 30-data-path-tls.md §33.9): off in an
    /// upgraded cluster until an operator turns it on.
    pub data_tls_encrypt: bool,
    /// Certificates and identities the data path refuses (D384), as the
    /// map service's list has them (19-administration.md §23.8): by
    /// serial, or by [`REVOKED_ID_PREFIX`] and an identity's URI. The map
    /// service mirrors them here only while the mode isn't `off` and every
    /// node reads the format.
    pub revoked: BTreeMap<String, RevokedCert>,
    /// Volumes whose dataset property `readonly` is on (29-hsfs.md §32.3,
    /// D420), by lineage and branch, as their chunks are named: their
    /// primaries refuse clients' writes. The map service works them out
    /// from the properties and the volumes.
    pub readonly: BTreeSet<(u128, u32)>,
    /// Buckets whose `readonly` is on (D420), by tenant and name: S3
    /// gateways refuse writes to their objects.
    pub readonly_buckets: BTreeSet<(u32, String)>,
    /// Devices an operator asked to convert to v0.0.8's shard format
    /// (D274, `hsctl device upgrade`): each node converts its own
    /// the next time it opens them, and the map service drops a device
    /// once it reports the new format.
    pub upgrades: BTreeSet<u32>,
    /// Devices an operator asked to convert to the on-device index (HS22
    /// X4c, `hsctl device upgrade --index tree`): each node converts its own
    /// the next time it opens them, and the map service drops a device
    /// once it reports the index's format (4).
    pub tree_upgrades: BTreeSet<u32>,
    /// hsfs metadata servers that heartbeat (D475; 29-hsfs.md §32.4), by
    /// their certificates' ids, with the address each serves at: a client
    /// picks one and moves to another when it fails. The map service lists
    /// one only once every storage node that is up reads the format.
    pub fsmeta: BTreeMap<String, SocketAddr>,
    /// hsfs write floors (D508; 29-hsfs.md §32.7), by filesystem lineage
    /// and branch: primaries refuse a file chunk's write under an older
    /// epoch, so a snapshot's epoch is closed once every node holds the
    /// map. The map service sets one only once every storage node that
    /// is up reads the format.
    pub fs_floors: BTreeMap<(u128, u32), u64>,
    /// hsfs filesystems at or past a `quota` or `refquota` (D558; 29-hsfs.md
    /// §32.12), by dataset id: their metadata servers refuse `EDQUOT` what
    /// would make bytes or inodes. The map service works them out from the
    /// leader's space view every 30 s, and sets one only once every
    /// storage node that is up reads the format.
    pub fs_over_quota: BTreeSet<u128>,
    /// Each node's host name, as it reports it (D348): for people, to find
    /// the machine. Not in the encoding, which clients read: the map
    /// service keeps them as rows of its own beside the map.
    pub host_names: BTreeMap<u32, String>,
}

/// An orchestrator's claim on a port (D205).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimInfo {
    /// Who holds it, as the orchestrator names it (`glidex job 42`).
    pub holder: String,
    /// Storage must leave the port; else it may stay, in its traffic
    /// class.
    pub exclusive: bool,
    /// When it lapses unless renewed (Unix ms).
    pub expires_ms: u64,
}

/// A node's network port in the map (D209, D237).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PortInfo {
    /// The role the operator set; `None`: by its endpoints (D237).
    pub role: Option<PortRole>,
    /// Its addresses, from its node's reports: an endpoint is on the port
    /// that has its address.
    pub addrs: Vec<IpAddr>,
    /// A `compute` port lent to storage (D209).
    pub lent: bool,
    /// Lent and being taken back until then (Unix ms): senders open no
    /// new requests on it.
    pub revoking: Option<u64>,
    /// Senders' weight for its endpoints, in MB/s; 0 takes them out.
    pub weight_mbs: u32,
    /// The last lend or return (Unix ms).
    pub last_change: Option<u64>,
}

/// What a network carries (D206).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetKind {
    Control,
    Data,
    Both,
}

impl NetKind {
    fn code(self) -> u8 {
        match self {
            NetKind::Control => 0,
            NetKind::Data => 1,
            NetKind::Both => 2,
        }
    }

    fn from_code(c: u8) -> Option<NetKind> {
        Some(match c {
            0 => NetKind::Control,
            1 => NetKind::Data,
            2 => NetKind::Both,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            NetKind::Control => "control",
            NetKind::Data => "data",
            NetKind::Both => "both",
        }
    }
}

/// What may carry a network's data sessions (13-protocol.md §13.2). TCP
/// always: every session starts on it (D25), and stays on it where an
/// end has nothing else there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transports(u8);

impl Default for Transports {
    fn default() -> Self {
        Transports::TCP
    }
}

impl Transports {
    /// The bits of the map's format.
    const TCP_BIT: u8 = 1;
    const ROCE_BIT: u8 = 2;
    const IB_BIT: u8 = 4;

    pub const TCP: Transports = Transports(Self::TCP_BIT);
    pub const TCP_ROCE: Transports = Transports(Self::TCP_BIT | Self::ROCE_BIT);
    pub const TCP_IB: Transports = Transports(Self::TCP_BIT | Self::IB_BIT);

    /// Whether sessions may move to InfiniBand queue pairs.
    pub fn ib(self) -> bool {
        self.0 & Self::IB_BIT != 0
    }

    /// Whether sessions may move to RoCE queue pairs.
    pub fn roce(self) -> bool {
        self.0 & Self::ROCE_BIT != 0
    }

    /// As the cluster file and `SetNetwork` list them: `tcp`,
    /// `tcp,roce` or `tcp,ib`.
    pub fn names(self) -> &'static str {
        match (self.ib(), self.roce()) {
            (true, _) => "tcp,ib",
            (false, true) => "tcp,roce",
            (false, false) => "tcp",
        }
    }

    /// From a list as [`Transports::names`] gives it, in any order. A
    /// network is on one fabric, so it lists `ib` or `roce`, not both:
    /// two ends must reach each other the same way.
    pub fn parse(list: &str) -> Result<Transports, String> {
        let mut bits = 0;
        for t in list.split(',') {
            bits |= match t {
                "tcp" => Self::TCP_BIT,
                "roce" => Self::ROCE_BIT,
                "ib" => Self::IB_BIT,
                _ => {
                    return Err(format!(
                        "a network's transports are tcp, roce and ib, not {t:?}"
                    ));
                }
            };
        }
        if bits & Self::TCP_BIT == 0 {
            return Err("every session starts on TCP: a network's transports list tcp".into());
        }
        if bits & Self::ROCE_BIT != 0 && bits & Self::IB_BIT != 0 {
            return Err(
                "a network is on one fabric: its transports list ib or roce, not both".into(),
            );
        }
        Ok(Transports(bits))
    }

    fn from_code(c: u8) -> Option<Transports> {
        [Self::TCP, Self::TCP_ROCE, Self::TCP_IB]
            .into_iter()
            .find(|t| t.0 == c)
    }
}

/// What a network's sessions move to, and their traffic class there
/// (D31): [`ClusterMap::rdma`]'s answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rdma {
    /// InfiniBand queue pairs, sending with this service level.
    Ib { service_level: u8 },
    /// RoCE v2 queue pairs, sending with this DSCP value in this PFC
    /// priority, on a GID in the network's subnet where the session's
    /// own address has none (D577).
    Roce {
        dscp: u8,
        priority: u8,
        subnet: Option<(std::net::IpAddr, u8)>,
    },
}

/// The highest service level InfiniBand has.
pub const MAX_SERVICE_LEVEL: u8 = 15;

/// The highest DSCP value an IP packet carries.
pub const MAX_DSCP: u8 = 63;

/// The highest priority Ethernet has (802.1p), and with it PFC.
pub const MAX_PRIORITY: u8 = 7;

/// A network of the cluster file (26-networks.md §29.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkDef {
    pub kind: NetKind,
    /// D25: plaintext after the handshake.
    pub trusted: bool,
    /// How a port is recognised as on it: `subnet 192.0.2.0/24` or
    /// `ib fe80:0000:0000:0000`.
    pub matches: String,
    /// What may carry its data sessions (13-protocol.md §13.2).
    pub transports: Transports,
    /// Its traffic class on InfiniBand (D31): the service level its
    /// sessions' queue pairs send with.
    pub service_level: u8,
    /// Its traffic class on RoCE (D31): the DSCP value its sessions'
    /// queue pairs send with, in their packets' IP headers.
    pub dscp: u8,
    /// And the priority they send in: the one the fabric keeps
    /// lossless for it with PFC.
    pub priority: u8,
    /// `matches`' subnet, read once: a client asks [`NetworkDef::contains`]
    /// on every request (whether its session is encrypted, or moves).
    subnet: Option<(std::net::IpAddr, u8)>,
}

impl NetworkDef {
    /// Whether `ip` is in the network's subnet (an InfiniBand network
    /// holds no IP address).
    pub fn contains(&self, ip: std::net::IpAddr) -> bool {
        self.subnet.is_some_and(|(net, len)| {
            ip.is_ipv4() == net.is_ipv4() && hyperstor_fabric::model::in_subnet(ip, net, len)
        })
    }

    /// The subnet a match `subnet IP/LEN` names.
    fn subnet_of(matches: &str) -> Option<(std::net::IpAddr, u8)> {
        let (net, len) = matches.strip_prefix("subnet ")?.split_once('/')?;
        Some((net.parse().ok()?, len.parse().ok()?))
    }

    /// A network from its parts as the cluster file and `SetNetwork`
    /// (D284) give them: its kind (`control`, `data` or `both`), and its
    /// match (`subnet IP/LEN`, or `ib PREFIX` in four groups).
    pub fn parse(kind: &str, trusted: bool, matches: &str) -> Result<NetworkDef, String> {
        let kind = match kind {
            "control" => NetKind::Control,
            "data" => NetKind::Data,
            "both" => NetKind::Both,
            _ => return Err("a network is control, data or both".into()),
        };
        let words: Vec<&str> = matches.split_whitespace().collect();
        let matches = match words[..] {
            ["subnet", cidr] => {
                let (ip, len) = cidr.split_once('/').ok_or("subnet IP/LEN")?;
                let ip: std::net::IpAddr = ip.parse().map_err(|_| "bad subnet")?;
                let len: u8 = len.parse().map_err(|_| "bad subnet length")?;
                if len > if ip.is_ipv4() { 32 } else { 128 } {
                    return Err("bad subnet length".into());
                }
                format!("subnet {ip}/{len}")
            }
            ["ib", prefix] if prefix.split(':').count() == 4 => format!("ib {prefix}"),
            _ => return Err("a network is matched by subnet CIDR or ib PREFIX".into()),
        };
        Ok(NetworkDef {
            kind,
            trusted,
            subnet: Self::subnet_of(&matches),
            matches,
            transports: Transports::TCP,
            service_level: 0,
            dscp: 0,
            priority: 0,
        })
    }

    /// The network with its transports (`tcp`, `tcp,roce` or `tcp,ib`)
    /// and the service level of its sessions on InfiniBand queue pairs
    /// (D31), as the cluster file and `SetNetwork` give them. A control
    /// network's sessions stay on TCP (D206), a service level is for a
    /// network that lists `ib`, and `roce` is for one matched by a
    /// subnet: RoCE reaches a port by its IP address. Its class on RoCE
    /// is given after ([`NetworkDef::in_class`]), and is none until then.
    pub fn carried_by(
        mut self,
        transports: &str,
        service_level: u32,
    ) -> Result<NetworkDef, String> {
        self.transports = Transports::parse(transports)?;
        if self.transports != Transports::TCP && self.kind == NetKind::Control {
            return Err("a control network's sessions stay on TCP: its transports are tcp".into());
        }
        if self.transports.roce() && self.subnet.is_none() {
            return Err("roce is for a network matched by a subnet".into());
        }
        if service_level > u32::from(MAX_SERVICE_LEVEL) {
            return Err(format!(
                "an InfiniBand service level is 0 to {MAX_SERVICE_LEVEL}, not {service_level}"
            ));
        }
        if service_level != 0 && !self.transports.ib() {
            return Err("a service level is for a network whose transports list ib".into());
        }
        self.service_level = service_level as u8;
        (self.dscp, self.priority) = (0, 0);
        Ok(self)
    }

    /// The network with its traffic class on RoCE (D31), as the cluster
    /// file and `SetNetwork` give it: the DSCP value and the PFC
    /// priority of its sessions on queue pairs. Both are for a network
    /// that lists `roce`.
    pub fn in_class(mut self, dscp: u32, priority: u32) -> Result<NetworkDef, String> {
        if dscp > u32::from(MAX_DSCP) {
            return Err(format!("a DSCP value is 0 to {MAX_DSCP}, not {dscp}"));
        }
        if priority > u32::from(MAX_PRIORITY) {
            return Err(format!(
                "a PFC priority is 0 to {MAX_PRIORITY}, not {priority}"
            ));
        }
        if (dscp != 0 || priority != 0) && !self.transports.roce() {
            return Err(
                "a DSCP value and a PFC priority are for a network whose transports list roce"
                    .into(),
            );
        }
        (self.dscp, self.priority) = (dscp as u8, priority as u8);
        Ok(self)
    }
}

/// Fullness thresholds, in thousandths of a device's data region
/// (04-decisions.md D27, D182): past `nearfull` a device warns, past
/// `backfillfull` it takes no backfill, past `full` it refuses what would
/// grow its used space.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullRatios {
    pub nearfull: u16,
    pub backfillfull: u16,
    pub full: u16,
}

impl Default for FullRatios {
    fn default() -> Self {
        Self {
            nearfull: 850,
            backfillfull: 900,
            full: 950,
        }
    }
}

impl FullRatios {
    /// Between 50 % and 99 %, each below the next (D27).
    pub fn check(&self) -> Result<(), String> {
        let ok = 500 <= self.nearfull
            && self.nearfull < self.backfillfull
            && self.backfillfull < self.full
            && self.full <= 990;
        if ok {
            Ok(())
        } else {
            Err(format!(
                "ratios must be between 50% and 99%, nearfull < backfillfull < full: got {}",
                self
            ))
        }
    }

    /// Used blocks a device of `total` blocks may have under `ratio`.
    pub fn limit(total: u64, ratio: u16) -> u64 {
        (total as u128 * ratio as u128 / 1000) as u64
    }
}

impl std::fmt::Display for FullRatios {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pct = |r: u16| format!("{}.{}%", r / 10, r % 10);
        write!(
            f,
            "nearfull {} backfillfull {} full {}",
            pct(self.nearfull),
            pct(self.backfillfull),
            pct(self.full)
        )
    }
}

/// What a device is (24-pools-and-devices.md §27.2.4), as its node
/// reports it: the default for its class, and what a class may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DeviceKind {
    /// An NVMe namespace.
    Nvme,
    /// Other flash: SATA or SAS SSDs.
    Ssd,
    /// A rotational disk.
    Hdd,
    /// A file on a filesystem: trials and tests. It mixes with any kind
    /// (D179).
    File,
}

impl DeviceKind {
    pub const ALL: [DeviceKind; 4] = [Self::Nvme, Self::Ssd, Self::Hdd, Self::File];

    pub fn name(self) -> &'static str {
        match self {
            Self::Nvme => "nvme",
            Self::Ssd => "ssd",
            Self::Hdd => "hdd",
            Self::File => "file",
        }
    }

    pub fn from_name(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.name() == s)
    }

    pub fn code(self) -> u8 {
        match self {
            Self::Nvme => 1,
            Self::Ssd => 2,
            Self::Hdd => 3,
            Self::File => 4,
        }
    }

    pub fn from_code(c: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.code() == c)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Blocked {
    pub epoch: u64,
    pub expires: u64,
}

/// How long a blocklist entry lasts (06-metadata.md §4.1). A blocklisted
/// client has long stopped writing by then: its lease renewals are refused.
pub const BLOCKLIST_FOR: std::time::Duration = std::time::Duration::from_secs(3600);

pub const NO_DEVICE: u32 = u32::MAX;

impl ClusterMap {
    /// Sets the hosts bound to realms and the tenants' realms storage nodes
    /// check them against (D259), as the map service's realm rows have
    /// them: true, and a new epoch, if that changes the map.
    pub fn set_realm_view(
        &mut self,
        hosts: BTreeMap<String, Vec<u32>>,
        tenants: BTreeMap<u32, u32>,
        projects: BTreeMap<u32, u32>,
    ) -> bool {
        if self.host_realms == hosts
            && self.tenant_realms == tenants
            && self.project_tenants == projects
        {
            return false;
        }
        self.host_realms = hosts;
        self.tenant_realms = tenants;
        self.project_tenants = projects;
        self.epoch += 1;
        true
    }

    /// The tenant of a volume whose header names `tenant` and `project`:
    /// a moved project's tenant now (D303), else the header's.
    pub fn volume_tenant(&self, tenant: u32, project: u32) -> u32 {
        self.project_tenants
            .get(&project)
            .copied()
            .unwrap_or(tenant)
    }

    /// Whether host `host` may attach a volume of `tenant` (D251, D259):
    /// an unbound host may attach any; a bound one only those of its
    /// realms, a tenant's realm being `default` (0) unless the map names
    /// another.
    pub fn host_may_attach(&self, host: &str, tenant: u32) -> bool {
        self.host_realms.get(host).is_none_or(|realms| {
            let realm = self.tenant_realms.get(&tenant).copied().unwrap_or(0);
            realms.contains(&realm)
        })
    }

    pub fn new(cluster_id: u128) -> Self {
        Self {
            epoch: 1,
            cluster_id,
            ..Default::default()
        }
    }

    /// Adds a node with one device (engine shard and reactor) per address
    /// in `addrs`; returns the device ids (`node * 1000 + shard`).
    pub fn add_node(&mut self, id: u32, addrs: &[SocketAddr], rack: u32) -> Vec<u32> {
        let devices: Vec<(u32, SocketAddr)> = addrs
            .iter()
            .enumerate()
            .map(|(i, a)| (id * 1000 + i as u32, *a))
            .collect();
        self.add_node_ids(id, &devices, rack)
    }

    /// As [`Self::add_node`], with each device's id given (D169): device
    /// `i` of `devices` is the node's shard `i`. The ids are the caller's
    /// to check ([`device_ids`]).
    pub fn add_node_ids(&mut self, id: u32, devices: &[(u32, SocketAddr)], rack: u32) -> Vec<u32> {
        self.nodes.insert(
            id,
            NodeInfo {
                id,
                reactors: devices.len() as u32,
                rack,
                up: true,
            },
        );
        devices
            .iter()
            .enumerate()
            .map(|(shard, &(dev, addr))| {
                self.devices.insert(
                    dev,
                    DeviceInfo {
                        id: dev,
                        node: id,
                        shard: shard as u32,
                        addr,
                        weight: 1.0,
                        class: "nvme".into(),
                        up_in: true,
                    },
                );
                dev
            })
            .collect()
    }

    /// Appends a device at `addr` to node `node` (24-pools-and-devices.md
    /// §27.2.1, D167): the node's next shard, with the id after the
    /// node's highest (D169: ids are never reused, so removing a device
    /// must keep its id taken), of class `class`, at weight 0 until it
    /// reports its capacity (D158), so nothing is placed on it before it
    /// runs. Returns its id; `None` when there is no such node or its ids
    /// are used up. The caller checks that the address is free and
    /// recomputes.
    pub fn add_device(&mut self, node: u32, addr: SocketAddr, class: &str) -> Option<u32> {
        let on_node = || self.devices.values().filter(|d| d.node == node);
        let shard = on_node().map(|d| d.shard + 1).max().unwrap_or(0);
        let gone = self
            .removed_devices
            .range(node * 1000..node * 1000 + 1000)
            .map(|d| d + 1);
        let id = on_node()
            .map(|d| d.id + 1)
            .chain(gone)
            .max()
            .unwrap_or(node * 1000);
        if id >= node * 1000 + 1000 {
            return None;
        }
        let n = self.nodes.get_mut(&node)?;
        n.reactors = n.reactors.max(shard + 1);
        self.devices.insert(
            id,
            DeviceInfo {
                id,
                node,
                shard,
                addr,
                weight: 0.0,
                class: class.into(),
                up_in: true,
            },
        );
        Some(id)
    }

    /// The kind of the devices of `class`, if one has reported its kind
    /// (all a class's devices are of one kind), leaving out `except`.
    pub fn class_kind(&self, class: &str, except: Option<u32>) -> Option<DeviceKind> {
        self.devices
            .values()
            .filter(|d| d.class == class && Some(d.id) != except)
            .find_map(|d| self.kinds.get(&d.id).copied())
    }

    /// Whether `device`, of `kind`, may have class `class`
    /// (24-pools-and-devices.md §27.2.4): a class named after a kind holds
    /// only that kind, and any other holds one kind, that of its first
    /// device.
    pub fn class_fits(&self, device: u32, class: &str, kind: DeviceKind) -> Result<(), String> {
        if let Some(named) = DeviceKind::from_name(class)
            && named != kind
        {
            return Err(format!(
                "class {class} is for {class} devices; device {device} is {}",
                kind.name()
            ));
        }
        match self.class_kind(class, Some(device)) {
            Some(k) if k != kind => Err(format!(
                "class {class} holds {} devices; device {device} is {}",
                k.name(),
                kind.name()
            )),
            _ => Ok(()),
        }
    }

    /// Records `device`'s kind (D178): a device whose class no operator
    /// set takes the kind as its class. Whether the map changed; the
    /// caller recomputes.
    pub fn set_kind(&mut self, device: u32, kind: DeviceKind) -> bool {
        let Some(d) = self.devices.get(&device) else {
            return false;
        };
        let mut changed = self.kinds.insert(device, kind) != Some(kind);
        if !self.fixed_classes.contains(&device) && d.class != kind.name() {
            if let Some(d) = self.devices.get_mut(&device) {
                d.class = kind.name().into();
            }
            changed = true;
        }
        changed
    }

    /// Sets `device`'s class as an operator chose it, or (`None`) lets it
    /// follow the device's kind again (D178). The device's kind must be
    /// known, and the class must fit it ([`Self::class_fits`]). Whether the
    /// map changed; the caller recomputes.
    pub fn set_class(&mut self, device: u32, class: Option<&str>) -> Result<bool, String> {
        if !self.devices.contains_key(&device) {
            return Err(format!("no device {device}"));
        }
        let Some(kind) = self.kinds.get(&device).copied() else {
            return Err(format!(
                "device {device} hasn't reported its kind yet: start its node first"
            ));
        };
        let fixed = class.is_some();
        let class = class.unwrap_or(kind.name());
        self.class_fits(device, class, kind)?;
        let d = self.devices.get_mut(&device).expect("checked");
        let changed = d.class != class;
        d.class = class.into();
        let was = if fixed {
            !self.fixed_classes.insert(device)
        } else {
            self.fixed_classes.remove(&device)
        };
        Ok(changed || was != fixed)
    }

    /// Adds or replaces network `name` (D284), or with `None` removes it.
    /// While devices have endpoints on it, it stays, keeps carrying data
    /// and keeps its match, so no endpoint is left on a network that
    /// doesn't reach it. Whether it changed; the epoch moves when it did.
    pub fn set_network(&mut self, name: &str, def: Option<NetworkDef>) -> Result<bool, String> {
        let used: Vec<u32> = self
            .endpoints
            .iter()
            .filter(|(_, eps)| eps.iter().any(|(n, _)| n == name))
            .map(|(d, _)| *d)
            .collect();
        let held = |what: &str| {
            format!(
                "devices {used:?} have endpoints on network {name}: {what}; set theirs elsewhere first"
            )
        };
        let old = self.networks.get(name);
        match def {
            None => {
                if old.is_none() {
                    return Err(format!("no network {name}"));
                }
                if !used.is_empty() {
                    return Err(held("it stays while they do"));
                }
                self.networks.remove(name);
            }
            Some(def) => {
                if old == Some(&def) {
                    return Ok(false);
                }
                if !used.is_empty() {
                    if def.kind == NetKind::Control {
                        return Err(held("it carries data while they do"));
                    }
                    if old.is_some_and(|o| o.matches != def.matches) {
                        return Err(held("its match stays while they do"));
                    }
                }
                self.networks.insert(name.to_string(), def);
            }
        }
        self.epoch += 1;
        Ok(true)
    }

    /// Replaces `device`'s endpoints (D215): each on a network of the map
    /// that carries data, a usable address, none twice. Whether they
    /// changed; the epoch moves when they did.
    pub fn set_endpoints(
        &mut self,
        device: u32,
        endpoints: Vec<(String, SocketAddr)>,
    ) -> Result<bool, String> {
        if !self.devices.contains_key(&device) {
            return Err(format!("no device {device}"));
        }
        for (i, (net, a)) in endpoints.iter().enumerate() {
            match self.networks.get(net) {
                None => return Err(format!("no network {net}")),
                Some(n) if n.kind == NetKind::Control => {
                    return Err(format!("network {net} carries no data"));
                }
                Some(_) => {}
            }
            if a.ip().is_unspecified() || a.port() == 0 {
                return Err(format!("{a}: not an address a reactor can listen on"));
            }
            if endpoints[..i].iter().any(|(n, x)| n == net && x == a) {
                return Err(format!("{net} {a} is given twice"));
            }
        }
        let old = self.endpoints.get(&device).cloned().unwrap_or_default();
        if old == endpoints {
            return Ok(false);
        }
        for (_, a) in &old {
            if !endpoints.iter().any(|(_, x)| x == a) {
                self.endpoints_down.remove(a);
            }
        }
        if endpoints.is_empty() {
            self.endpoints.remove(&device);
        } else {
            self.endpoints.insert(device, endpoints);
        }
        self.epoch += 1;
        Ok(true)
    }

    /// Adds the `.meta` pool (06-metadata.md §4.2) if the map lacks it:
    /// replicated, three copies (fewer on smaller clusters), 256 PGs.
    /// Whether it was added; the caller recomputes.
    pub fn ensure_meta_pool(&mut self) -> bool {
        if self.pools.contains_key(&META_POOL) {
            return false;
        }
        let size = self.nodes.len().clamp(1, 3) as u8;
        let mut p = replicated_pool(META_POOL, ".meta", size, 256);
        p.min_size = if size >= 3 { 2 } else { 1 };
        self.add_pool(p);
        true
    }

    /// Raises `.meta`'s copies as hosts join, to min(3, nodes), with `min`
    /// 2 from three copies (as [`Self::ensure_meta_pool`] sizes it). Never
    /// lowers it. Whether it changed; the caller recomputes.
    pub fn grow_meta_pool(&mut self) -> bool {
        let want = self.nodes.len().clamp(1, 3) as u8;
        match self.pools.get_mut(&META_POOL) {
            Some(p) if p.size < want => {
                p.size = want;
                p.min_size = if want >= 3 { 2 } else { 1 };
                true
            }
            _ => false,
        }
    }

    /// The id a new pool gets: after every pool's (24-pools-and-devices.md
    /// §27.3.1; ids of deleted pools are never reused once they are kept).
    /// The id for a new pool: after every pool's, deleted ones' too.
    pub fn next_pool_id(&self) -> u32 {
        let pools = self.pools.keys().next_back().map_or(1, |p| p + 1);
        let deleted = self.deleted_pools.last().map_or(1, |p| p + 1);
        pools.max(deleted).max(1)
    }

    /// Removes pool `id` and its PGs, keeping its id as deleted (D181);
    /// the epoch moves. Whether it was there.
    pub fn delete_pool(&mut self, id: u32) -> bool {
        if self.pools.remove(&id).is_none() {
            return false;
        }
        self.pgs.retain(|(pool, _), _| *pool != id);
        self.cache_gens.retain(|(pool, _), _| *pool != id);
        self.cache_held.retain(|(pool, _)| *pool != id);
        self.cache_released.retain(|(pool, _)| *pool != id);
        self.deleted_pools.insert(id);
        self.recompute();
        true
    }

    /// The id a new node gets: after every node's, removed ones' too
    /// (D186).
    pub fn next_node_id(&self) -> u32 {
        let nodes = self.nodes.keys().next_back().map_or(0, |n| n + 1);
        let removed = self.removed_nodes.last().map_or(0, |n| n + 1);
        nodes.max(removed)
    }

    /// Removes device `id` from the map, keeping its id as removed, and
    /// its node with it if that was the node's last device (D186); the
    /// epoch moves. Whether the device was there, and whether its node
    /// went too.
    pub fn remove_device(&mut self, id: u32) -> Option<bool> {
        let node = self.devices.remove(&id)?.node;
        self.removed_devices.insert(id);
        for set in [
            &mut self.auto_out,
            &mut self.failed,
            &mut self.fixed_weights,
            &mut self.fixed_classes,
            &mut self.upgrades,
            &mut self.tree_upgrades,
        ] {
            set.remove(&id);
        }
        self.kinds.remove(&id);
        for (_, a) in self.endpoints.remove(&id).unwrap_or_default() {
            self.endpoints_down.remove(&a);
        }
        for p in self.pools.values_mut() {
            p.added.remove(&id);
            p.removed.remove(&id);
        }
        let last = !self.devices.values().any(|d| d.node == node);
        if last {
            self.nodes.remove(&node);
            self.removed_nodes.insert(node);
            self.host_names.remove(&node);
            let prefix = format!("{node}/");
            self.ports.retain(|id, _| !id.starts_with(&prefix));
            self.claims.retain(|id, _| !id.starts_with(&prefix));
            self.port_lending.retain(|id, _| !id.starts_with(&prefix));
        }
        self.recompute();
        Some(last)
    }

    /// Starts doubling pool `pool`'s PG count (24-pools-and-devices.md
    /// §27.5, D187): nothing moves until PGs are marked. The epoch moves.
    pub fn start_split(&mut self, pool: u32) -> Result<(), String> {
        let p = self.pools.get_mut(&pool).ok_or(format!("no pool {pool}"))?;
        if p.split.is_some() {
            return Err(format!("pool {pool} is splitting already"));
        }
        if p.placement < p.pg_count {
            return Err(format!(
                "pool {pool}'s last split is still moving its new PGs ({} of {} placed)",
                p.placement, p.pg_count
            ));
        }
        if p.pg_count >= 1 << 16 {
            return Err(format!("pool {pool} has {} PGs, the most", p.pg_count));
        }
        p.split = Some(Split::default());
        self.epoch += 1;
        Ok(())
    }

    /// Marks PG `pg` of a splitting pool to split: its epoch moves, so its
    /// members' reports name this marking. Whether it was marked now.
    pub fn mark_split(&mut self, pool: u32, pg: u32) -> bool {
        let Some(p) = self.pools.get_mut(&pool) else {
            return false;
        };
        let n = p.pg_count;
        let Some(s) = p.split.as_mut() else {
            return false;
        };
        if pg >= n || s.done.contains(&pg) || !s.marked.insert(pg) {
            return false;
        }
        self.epoch += 1;
        if let Some(i) = self.pgs.get_mut(&(pool, pg)) {
            i.epoch = self.epoch;
        }
        true
    }

    /// Flips a marked PG whose members have all split it: its sibling
    /// `pg + pg_count` joins the map with the PG's `acting` and `up`, both
    /// at a new epoch, so requests by the old routing are told to retry.
    /// The last flip doubles `pg_count` and ends the split; the placement
    /// count stays (D173). Whether it flipped.
    pub fn flip_split(&mut self, pool: u32, pg: u32) -> bool {
        let Some(p) = self.pools.get_mut(&pool) else {
            return false;
        };
        let n = p.pg_count;
        let Some(s) = p.split.as_mut() else {
            return false;
        };
        if !s.marked.remove(&pg) {
            return false;
        }
        s.done.insert(pg);
        let last = s.done.len() as u32 == n;
        if last {
            p.pg_count = n * 2;
            p.split = None;
        }
        self.epoch += 1;
        let epoch = self.epoch;
        if let Some(i) = self.pgs.get_mut(&(pool, pg)) {
            i.epoch = epoch;
            let sibling = i.clone();
            self.pgs.insert((pool, pg + n), sibling);
            // Its objects are the parent's, moved: the same generation.
            if let Some(g) = self.cache_gens.get(&(pool, pg)).copied() {
                self.cache_gens.insert((pool, pg + n), g);
            }
        }
        true
    }

    pub fn add_pool(&mut self, pool: PoolInfo) {
        assert!(pool.pg_count.is_power_of_two());
        self.pools.insert(pool.id, pool);
    }

    /// Adds the nodes, devices and pools of `seed` (a cluster file) that
    /// this map lacks, and recomputes if any were. What this map has is
    /// kept as it is: removals go through `out` and `in`. Whether
    /// anything was added. Devices added start at weight 0, as a joining
    /// host's do (D158), and a node given more devices counts them.
    /// Removed devices and nodes stay removed (D186, #394): a cluster file
    /// written before their removal still lists them.
    pub fn merge_new(&mut self, seed: &ClusterMap) -> bool {
        let mut added = false;
        for (id, n) in &seed.nodes {
            if !self.nodes.contains_key(id) && !self.removed_nodes.contains(id) {
                self.nodes.insert(*id, n.clone());
                added = true;
            }
        }
        for (id, d) in &seed.devices {
            if !self.devices.contains_key(id)
                && !self.removed_devices.contains(id)
                && !self.removed_nodes.contains(&d.node)
            {
                self.devices.insert(
                    *id,
                    DeviceInfo {
                        weight: 0.0,
                        ..d.clone()
                    },
                );
                if let Some(n) = self.nodes.get_mut(&d.node) {
                    n.reactors = n.reactors.max(d.shard + 1);
                }
                added = true;
            }
        }
        for (id, p) in &seed.pools {
            if !self.pools.contains_key(id) {
                self.pools.insert(*id, p.clone());
                added = true;
            }
        }
        // Networks and endpoints (D206, D207) don't move data: new ones
        // are added, without a recompute.
        let mut more = false;
        for (name, n) in &seed.networks {
            if !self.networks.contains_key(name) {
                self.networks.insert(name.clone(), n.clone());
                more = true;
            }
        }
        for (dev, eps) in &seed.endpoints {
            if self.devices.contains_key(dev) && !self.endpoints.contains_key(dev) {
                self.endpoints.insert(*dev, eps.clone());
                more = true;
            }
        }
        if added {
            self.recompute();
        }
        added || more
    }

    /// Whether `device` is in placement and its node up: it can serve.
    pub fn live(&self, device: u32) -> bool {
        self.devices
            .get(&device)
            .is_some_and(|d| d.up_in && self.nodes.get(&d.node).is_some_and(|n| n.up))
    }

    /// Whether cache PG `pool`.`pg` is waiting for a down member (D189):
    /// it has members, none live, and its pool waits for one's node.
    pub fn cache_waiting(&self, pool: u32, pg: u32) -> bool {
        let Some(info) = self.pgs.get(&(pool, pg)) else {
            return false;
        };
        let members: Vec<u32> = info
            .acting
            .iter()
            .copied()
            .filter(|d| *d != NO_DEVICE)
            .collect();
        !members.is_empty()
            && members.iter().all(|d| !self.live(*d))
            && members.iter().any(|d| {
                self.devices
                    .get(d)
                    .is_some_and(|d| self.cache_held.contains(&(pool, d.node)))
            })
    }

    /// Sets the down nodes cache pools wait for (D189), dropping released
    /// PGs of pools that wait for none. Whether it changed; the caller
    /// recomputes.
    pub fn set_cache_held(&mut self, held: BTreeSet<(u32, u32)>) -> bool {
        if held == self.cache_held {
            return false;
        }
        self.cache_held = held;
        let waiting: BTreeSet<u32> = self.cache_held.iter().map(|(pool, _)| *pool).collect();
        self.cache_released
            .retain(|(pool, _)| waiting.contains(pool));
        true
    }

    /// Ends cache PG `pool`.`pg`'s wait, for a write to it (D189): it moves
    /// now, its generation moving with it. Whether it was waiting.
    pub fn release_cache_pg(&mut self, pool: u32, pg: u32) -> bool {
        if !self.cache_waiting(pool, pg) || !self.cache_released.insert((pool, pg)) {
            return false;
        }
        self.recompute();
        true
    }

    /// Members of a PG's `up` being backfilled now: not acting, and live.
    /// A member whose node is down waits, without moving data, until it
    /// returns or the down-out interval marks it out.
    pub fn filling(&self, pg: &PgInfo) -> Vec<u32> {
        pg.backfilling().filter(|d| self.live(*d)).collect()
    }

    /// Places every PG for the current devices and bumps the epoch
    /// (07-placement.md §5.3):
    /// - `up` is where placement wants the PG: every device in placement,
    ///   down or not, so a short reboot moves no data (down and out);
    ///   for cache pools, only live devices, since nothing is copied;
    /// - `acting` keeps its live members, in order, so a failed primary is
    ///   replaced by the next member, which has every acknowledged write;
    /// - a new PG, or one that lost every copy, starts with `acting = up`.
    ///
    /// PGs whose sets change get the new epoch.
    pub fn recompute(&mut self) {
        self.epoch += 1;
        let place = |live_only: bool| -> Vec<Device> {
            self.devices
                .values()
                .map(|d| {
                    let node = &self.nodes[&d.node];
                    Device {
                        id: d.id,
                        host: d.node,
                        rack: node.rack,
                        weight: d.weight,
                        class: d.class.clone(),
                        up_in: d.up_in && (node.up || !live_only),
                        hdd: self.kinds.get(&d.id) == Some(&DeviceKind::Hdd),
                    }
                })
                .collect()
        };
        let (devs_in, devs_live) = (place(false), place(true));
        let pools: Vec<PoolInfo> = self.pools.values().cloned().collect();
        for p in pools {
            let rule = Rule {
                pool: p.id,
                size: p.size as usize,
                domain: p.domain,
                classes: p.classes.clone(),
                no_hdd: p.id == META_POOL,
                added: p.added.iter().copied().collect(),
                removed: p.removed.iter().copied().collect(),
            };
            let devs = if p.kind == PoolKind::Cache {
                &devs_live
            } else {
                &devs_in
            };
            let topo = Topology::new(&rule, devs);
            // A cache pool waiting for down nodes places as if they were
            // up (D189), but for the PGs a write released and those with a
            // live copy, which go on serving and move as before.
            let held: Option<Topology> = (p.kind == PoolKind::Cache
                && self.cache_held.iter().any(|(pool, _)| *pool == p.id))
            .then(|| {
                let devs: Vec<Device> = devs_in
                    .iter()
                    .map(|d| Device {
                        up_in: d.up_in
                            && (self.nodes[&d.host].up
                                || self.cache_held.contains(&(p.id, d.host))),
                        ..d.clone()
                    })
                    .collect();
                Topology::new(&rule, &devs)
            });
            for pg in p.pgs().collect::<Vec<_>>() {
                let members = match &held {
                    Some(t) if !self.cache_released.contains(&(p.id, pg)) => {
                        let m = t.place(p.placed_as(pg));
                        if m.iter().any(|d| self.live(*d)) {
                            topo.place(p.placed_as(pg))
                        } else {
                            m
                        }
                    }
                    _ => topo.place(p.placed_as(pg)),
                };
                let old = self.pgs.get(&(p.id, pg)).cloned();
                let up: Vec<u32> = match p.kind {
                    PoolKind::Replicated | PoolKind::Cache => members,
                    PoolKind::Ec { .. } => {
                        let prev: Vec<Option<u32>> = match &old {
                            Some(i) => {
                                i.up.iter()
                                    .map(|d| (*d != NO_DEVICE).then_some(*d))
                                    .collect()
                            }
                            None => vec![None; p.size as usize],
                        };
                        assign_positions(&prev, &members)
                            .into_iter()
                            .map(|d| d.unwrap_or(NO_DEVICE))
                            .collect()
                    }
                };
                let acting = match &old {
                    None => up.clone(),
                    // Cache pools (D45): no recovery; the acting set is
                    // where placement wants it, and a new member starts
                    // empty. But a PG the placement count moves after a
                    // split, and one still being filled since, keeps its
                    // live members while the new ones are backfilled
                    // (D188).
                    Some(o) if p.kind == PoolKind::Cache => {
                        let fill = self.keep_acting.contains(&(p.id, pg)) || o.acting != o.up;
                        let kept: Vec<u32> =
                            o.acting.iter().copied().filter(|d| self.live(*d)).collect();
                        if !fill
                            || kept.is_empty()
                            || (kept.len() == up.len() && up.iter().all(|d| kept.contains(d)))
                        {
                            up.clone()
                        } else {
                            kept
                        }
                    }
                    // Never had a copy (the pool was made before any host
                    // joined): nothing to keep, so start where placement
                    // wants it, as a new PG does.
                    Some(o) if o.acting.iter().all(|d| *d == NO_DEVICE) => up.clone(),
                    Some(o) => {
                        let kept: Vec<u32> = match p.kind {
                            PoolKind::Replicated | PoolKind::Cache => {
                                o.acting.iter().copied().filter(|d| self.live(*d)).collect()
                            }
                            PoolKind::Ec { .. } => o
                                .acting
                                .iter()
                                .map(|d| if self.live(*d) { *d } else { NO_DEVICE })
                                .collect(),
                        };
                        if kept.iter().all(|d| *d == NO_DEVICE) {
                            // Every copy is down: the PG stays down, with
                            // its acting set as it was, until a member
                            // returns. Starting it again empty would let
                            // backfill wipe the members when they return.
                            o.acting.clone()
                        } else if p.kind == PoolKind::Replicated
                            && kept.len() == up.len()
                            && up.iter().all(|d| kept.contains(d))
                        {
                            // The same copies in another order: nothing to
                            // backfill, which is what would otherwise make
                            // `acting` be `up`; placement's primary leads.
                            up.clone()
                        } else {
                            kept
                        }
                    }
                };
                // A cache member that joins without the data moves the PG's
                // generation, so devices drop what they held of it (D188).
                if p.kind == PoolKind::Cache
                    && let Some(o) = &old
                    && acting
                        .iter()
                        .any(|d| *d != NO_DEVICE && !o.acting.contains(d))
                {
                    *self.cache_gens.entry((p.id, pg)).or_default() += 1;
                }
                // Led away from flapping nodes (D459), `up` as `acting`, so a
                // clean PG still has the two equal.
                let (up, acting) = if p.kind == PoolKind::Replicated {
                    (self.led(up), self.led(acting))
                } else {
                    (up, acting)
                };
                let e = self.pgs.entry((p.id, pg)).or_insert(PgInfo {
                    epoch: self.epoch,
                    acting: Vec::new(),
                    up: Vec::new(),
                });
                if e.acting != acting || e.up != up {
                    e.acting = acting;
                    e.up = up;
                    e.epoch = self.epoch;
                }
            }
        }
        self.keep_acting.clear();
    }

    /// A replicated PG's member list as [`ClusterMap::lead_away`] orders
    /// it (D459): if its first member is on a flapping node and another
    /// isn't, the flapping nodes' members go last, the others keeping
    /// their order; otherwise as it is. Applied alike to `up` and `acting`,
    /// equal lists stay equal.
    fn led(&self, list: Vec<u32>) -> Vec<u32> {
        let on = |d: u32| {
            self.devices
                .get(&d)
                .is_some_and(|x| self.lead_away.contains(&x.node))
        };
        let first_on = list.first().is_some_and(|d| *d != NO_DEVICE && on(*d));
        if !first_on || !list.iter().any(|d| *d != NO_DEVICE && !on(*d)) {
            return list;
        }
        let (mut out, last): (Vec<u32>, Vec<u32>) = list.into_iter().partition(|d| !on(*d));
        out.extend(last);
        out
    }

    /// Leads replicated PGs away from the flapping `nodes` (D459): sets
    /// [`ClusterMap::lead_away`] and orders each PG's `up` and `acting` by
    /// it, so clients go to a healthy primary. Every member of `acting`
    /// has every acknowledged write, so any can lead; the copies stay, and
    /// are still written. Erasure-coded PGs keep their order: a position
    /// is a shard. A node taken out of `nodes` gets its PGs back at the
    /// next recompute. Returns how many PGs changed; the epoch moves if
    /// any did.
    pub fn lead_away_from(&mut self, nodes: &BTreeSet<u32>) -> usize {
        self.lead_away = nodes.clone();
        if nodes.is_empty() {
            return 0;
        }
        let epoch = self.epoch + 1;
        let keys: Vec<(u32, u32)> = self
            .pgs
            .keys()
            .filter(|(pool, _)| {
                self.pools
                    .get(pool)
                    .is_some_and(|p| p.kind == PoolKind::Replicated)
            })
            .copied()
            .collect();
        let mut n = 0;
        for k in keys {
            let pg = &self.pgs[&k];
            let (up, acting) = (self.led(pg.up.clone()), self.led(pg.acting.clone()));
            let pg = self.pgs.get_mut(&k).expect("listed");
            if pg.up != up || pg.acting != acting {
                pg.up = up;
                pg.acting = acting;
                pg.epoch = epoch;
                n += 1;
            }
        }
        if n > 0 {
            self.epoch = epoch;
        }
        n
    }

    /// Takes `device` out of the acting set of each PG whose `up` it has
    /// left and that backfills nothing: placement found no other failure
    /// domain for its copy (a forced removal, 24-pools-and-devices.md
    /// §27.2.5), so no backfill would ever make `acting` be `up`. Returns
    /// how many PGs changed; the epoch moves if any did.
    pub fn release(&mut self, device: u32) -> usize {
        let epoch = self.epoch + 1;
        let mut n = 0;
        for pg in self.pgs.values_mut() {
            if pg.acting.contains(&device)
                && !pg.up.contains(&device)
                && pg.backfilling().next().is_none()
            {
                pg.acting = pg.up.clone();
                pg.epoch = epoch;
                n += 1;
            }
        }
        if n > 0 {
            self.epoch = epoch;
        }
        n
    }

    /// Drops from `acting` the members of `pool`'s PGs that `up` no longer
    /// has, where `up` is within `acting` and nothing backfills: a pool
    /// given fewer copies (24-pools-and-devices.md §27.3.5, D287), whose
    /// last-ranked members no backfill would ever drop. Their devices then
    /// delete those copies as stray (D177). Returns how many PGs changed;
    /// the epoch moves if any did.
    pub fn drop_extra_copies(&mut self, pool: u32) -> usize {
        let epoch = self.epoch + 1;
        let mut n = 0;
        for (_, pg) in self.pgs.range_mut((pool, 0)..=(pool, u32::MAX)) {
            if pg.acting.len() > pg.up.len()
                && pg.up.iter().all(|d| pg.acting.contains(d))
                && pg.backfilling().next().is_none()
            {
                pg.acting = pg.up.clone();
                pg.epoch = epoch;
                n += 1;
            }
        }
        if n > 0 {
            self.epoch = epoch;
        }
        n
    }

    /// Records that `device` has a full copy of a PG (09-replication.md §8.5). It
    /// joins `acting`; once every member of `up` has, `acting` becomes
    /// `up`, dropping members placement no longer wants. Refused (false)
    /// if the PG changed since the backfill started.
    pub fn backfill_done(&mut self, pool: u32, pg: u32, pg_epoch: u64, device: u32) -> bool {
        let live = self.live(device);
        let ec = matches!(
            self.pools.get(&pool).map(|p| p.kind),
            Some(PoolKind::Ec { .. })
        );
        let Some(info) = self.pgs.get(&(pool, pg)) else {
            return false;
        };
        if info.epoch != pg_epoch
            || !live
            || !info.up.contains(&device)
            || info.acting.contains(&device)
        {
            return false;
        }
        let mut info = info.clone();
        if ec {
            let pos = info.up.iter().position(|d| *d == device).unwrap();
            info.acting[pos] = device;
        } else {
            info.acting.push(device);
        }
        if info.backfilling().next().is_none() {
            info.acting = info.up.clone();
        }
        self.epoch += 1;
        info.epoch = self.epoch;
        self.pgs.insert((pool, pg), info);
        true
    }

    /// Blocklists `instance` until `expires` (Unix seconds) and bumps the
    /// epoch; returns the epoch that has it. An instance already listed
    /// keeps its epoch, with the later expiry.
    pub fn blocklist_add(&mut self, instance: u64, expires: u64) -> u64 {
        if let Some(b) = self.blocklist.get_mut(&instance) {
            if b.expires < expires {
                self.epoch += 1;
                b.expires = expires;
            }
            return b.epoch;
        }
        self.epoch += 1;
        self.blocklist.insert(
            instance,
            Blocked {
                epoch: self.epoch,
                expires,
            },
        );
        self.epoch
    }

    /// Sets the read-only volumes and buckets (D420): true, and a new
    /// epoch, if that changes the map.
    pub fn set_readonly(
        &mut self,
        readonly: BTreeSet<(u128, u32)>,
        buckets: BTreeSet<(u32, String)>,
    ) -> bool {
        if self.readonly == readonly && self.readonly_buckets == buckets {
            return false;
        }
        self.readonly = readonly;
        self.readonly_buckets = buckets;
        self.epoch += 1;
        true
    }

    /// Sets the filesystems over a quota (D558): true, and a new epoch, if
    /// that changes the map.
    pub fn set_over_quota(&mut self, over: BTreeSet<u128>) -> bool {
        if self.fs_over_quota == over {
            return false;
        }
        self.fs_over_quota = over;
        self.epoch += 1;
        true
    }

    /// Sets the revoked certificates and identities (D384), as the map
    /// service's list has them: true, and a new epoch, if that changes the
    /// map.
    pub fn set_revoked(&mut self, revoked: BTreeMap<String, RevokedCert>) -> bool {
        if self.revoked == revoked {
            return false;
        }
        self.revoked = revoked;
        self.epoch += 1;
        true
    }

    /// Whether the data path refuses a certificate (D384): `serial` is
    /// revoked, or the identity `uri` was, at or after the certificate was
    /// issued. As the cluster API decides it (`Certs::is_revoked_cert`).
    pub fn cert_revoked(&self, serial: &str, uri: &str, issued_unix: u64, now: u64) -> bool {
        if self.revoked.is_empty() {
            return false;
        }
        if self.revoked.get(serial).is_some_and(|r| r.until_unix > now) {
            return true;
        }
        self.revoked
            .get(&format!("{REVOKED_ID_PREFIX}{uri}"))
            .is_some_and(|r| r.until_unix > now && issued_unix <= r.revoked_unix)
    }

    /// Drops entries expired at `now` (Unix seconds), bumping the epoch if
    /// any were; whether any were.
    pub fn blocklist_prune(&mut self, now: u64) -> bool {
        let before = self.blocklist.len();
        self.blocklist.retain(|_, b| b.expires > now);
        let pruned = self.blocklist.len() != before;
        if pruned {
            self.epoch += 1;
        }
        pruned
    }

    /// Marks the in-placement devices of `node` out, as the down-out
    /// interval does; whether any were.
    pub fn auto_out_node(&mut self, node: u32) -> bool {
        let mut changed = false;
        for d in self.devices.values_mut().filter(|d| d.node == node) {
            if d.up_in && !self.failed.contains(&d.id) {
                d.up_in = false;
                self.auto_out.insert(d.id);
                changed = true;
            }
        }
        changed
    }

    /// Marks in again the devices of `node` that were marked out because
    /// it was down; whether any were.
    pub fn auto_in_node(&mut self, node: u32) -> bool {
        let mut changed = false;
        for d in self.devices.values_mut().filter(|d| d.node == node) {
            if self.auto_out.remove(&d.id) {
                d.up_in = true;
                changed = true;
            }
        }
        changed
    }

    /// Marks a device failed and out; whether that changed anything.
    pub fn fail_device(&mut self, device: u32) -> bool {
        let Some(d) = self.devices.get_mut(&device) else {
            return false;
        };
        let changed = d.up_in || !self.failed.contains(&device);
        d.up_in = false;
        self.auto_out.remove(&device);
        self.failed.insert(device);
        changed
    }

    /// An operator marks a device in or out: that overrides the down-out
    /// interval and a failure. Whether it changed anything.
    pub fn set_in(&mut self, device: u32, up_in: bool) -> Option<bool> {
        let d = self.devices.get_mut(&device)?;
        let changed =
            d.up_in != up_in || self.auto_out.contains(&device) || self.failed.contains(&device);
        d.up_in = up_in;
        self.auto_out.remove(&device);
        self.failed.remove(&device);
        Some(changed)
    }

    /// Takes `device` out of a PG's acting set (09-replication.md §15, D91: a
    /// replica too slow to answer), if the PG is still at `pg_epoch` and
    /// keeps `min_size` copies; it stays in `up`, so it is backfilled back.
    /// Bumps the epoch; whether it was taken out.
    pub fn drop_member(&mut self, pool: u32, pg: u32, pg_epoch: u64, device: u32) -> bool {
        let Some(p) = self.pools.get(&pool) else {
            return false;
        };
        let (min, ec) = (p.min_size as usize, matches!(p.kind, PoolKind::Ec { .. }));
        let Some(info) = self.pgs.get(&(pool, pg)) else {
            return false;
        };
        if info.epoch != pg_epoch
            || info.primary() == Some(device)
            || !info.acting.contains(&device)
            || info.acting_count() <= min
        {
            return false;
        }
        let mut info = info.clone();
        if ec {
            for d in info.acting.iter_mut().filter(|d| **d == device) {
                *d = NO_DEVICE;
            }
        } else {
            info.acting.retain(|d| *d != device);
        }
        self.epoch += 1;
        info.epoch = self.epoch;
        self.pgs.insert((pool, pg), info);
        true
    }

    /// Whether replicated PG `pool`.`pg` has lost every copy that holds
    /// its acknowledged writes: it has acting members, and none is live.
    /// It stays down until one returns (`recompute`), unless promoted.
    pub fn copies_lost(&self, pool: u32, pg: u32) -> bool {
        self.pools
            .get(&pool)
            .is_some_and(|p| p.kind == PoolKind::Replicated)
            && self.pgs.get(&(pool, pg)).is_some_and(|i| {
                i.acting.iter().any(|d| *d != NO_DEVICE) && !i.acting.iter().any(|d| self.live(*d))
            })
    }

    /// The live members of `up` that could take over a PG whose copies
    /// are lost ([`Self::copies_lost`]), in `up`'s order.
    pub fn promotable(&self, pool: u32, pg: u32) -> Vec<u32> {
        self.pgs.get(&(pool, pg)).map_or(Vec::new(), |i| {
            i.up.iter()
                .copied()
                .filter(|d| self.live(*d) && !i.acting.contains(d))
                .collect()
        })
    }

    /// Makes `device` the only acting member of a PG whose copies are lost
    /// (D359), if the PG is still at `pg_epoch` and `device` is one of
    /// [`Self::promotable`]; the rest of `up` is backfilled from it. What
    /// the lost copies acknowledged since `device` last had every write is
    /// given up. Bumps the epoch.
    pub fn promote(
        &mut self,
        pool: u32,
        pg: u32,
        pg_epoch: u64,
        device: u32,
    ) -> Result<(), String> {
        let Some(info) = self.pgs.get(&(pool, pg)) else {
            return Err(format!("no PG {pool}.{pg}"));
        };
        if info.epoch != pg_epoch {
            return Err(format!("PG {pool}.{pg} changed (epoch {pg_epoch} gone)"));
        }
        if !self.copies_lost(pool, pg) {
            return Err(format!(
                "PG {pool}.{pg} has a live acting member, or isn't replicated: nothing to promote"
            ));
        }
        if !self.promotable(pool, pg).contains(&device) {
            return Err(format!(
                "device {device} isn't a live member of PG {pool}.{pg}'s up set"
            ));
        }
        let mut info = info.clone();
        info.acting = vec![device];
        self.epoch += 1;
        info.epoch = self.epoch;
        self.pgs.insert((pool, pg), info);
        Ok(())
    }

    pub fn blocked(&self, instance: u64) -> bool {
        !self.blocklist.is_empty() && self.blocklist.contains_key(&instance)
    }

    /// A cache PG's generation (D188): 0 until a member first joins it
    /// without the data.
    pub fn cache_gen(&self, pool: u32, pg: u32) -> u64 {
        self.cache_gens.get(&(pool, pg)).copied().unwrap_or(0)
    }

    pub fn pg(&self, pool: u32, pg: u32) -> Option<&PgInfo> {
        self.pgs.get(&(pool, pg))
    }

    /// Address of the reactor serving `device`.
    pub fn device_addr(&self, device: u32) -> Option<SocketAddr> {
        self.devices.get(&device).map(|d| d.addr)
    }

    /// Every address a sender on `networks` may reach `device` at (D207,
    /// D208): its endpoints up on the first of them it has any up on, else
    /// its address alone (D210). Empty for a device the map doesn't have.
    pub fn device_addrs_on(&self, device: u32, networks: &[String]) -> Vec<SocketAddr> {
        if let Some(eps) = self.endpoints.get(&device) {
            for n in networks {
                let on: Vec<SocketAddr> = eps
                    .iter()
                    .filter(|(net, a)| net == n && !self.endpoints_down.contains(a))
                    .map(|(_, a)| *a)
                    .collect();
                if !on.is_empty() {
                    return on;
                }
            }
        }
        self.device_addr(device).into_iter().collect()
    }

    /// Address of the reactor serving `device` for a sender on `networks`
    /// (D207): its first endpoint up on one of them, in the sender's
    /// order, else its address. A sender on no named network uses the
    /// address.
    pub fn device_addr_on(&self, device: u32, networks: &[String]) -> Option<SocketAddr> {
        let eps = self.endpoints.get(&device);
        networks
            .iter()
            .find_map(|n| {
                eps?.iter()
                    .find(|(net, a)| net == n && !self.endpoints_down.contains(a))
                    .map(|(_, a)| *a)
            })
            .or_else(|| self.device_addr(device))
    }

    /// The paths a sender on `networks` has to `device` (D210): its
    /// endpoints on any of them, up or down, else its address alone.
    /// Peers ping each, so a down endpoint is seen coming back.
    pub fn device_paths_on(&self, device: u32, networks: &[String]) -> Vec<SocketAddr> {
        let on: Vec<SocketAddr> = self
            .endpoints
            .get(&device)
            .map(|eps| {
                eps.iter()
                    .filter(|(net, _)| networks.contains(net))
                    .map(|(_, a)| *a)
                    .collect()
            })
            .unwrap_or_default();
        if on.is_empty() {
            self.device_addr(device).into_iter().collect()
        } else {
            on
        }
    }

    /// The device an endpoint belongs to, if any.
    pub fn endpoint_device(&self, addr: SocketAddr) -> Option<u32> {
        self.endpoints
            .iter()
            .find(|(_, eps)| eps.iter().any(|(_, a)| *a == addr))
            .map(|(d, _)| *d)
    }

    /// The port `NODE/NETDEV` that carries endpoint `addr`, by its node's
    /// reported addresses.
    pub fn endpoint_port(&self, addr: SocketAddr) -> Option<&str> {
        let node = self.devices.get(&self.endpoint_device(addr)?)?.node;
        self.ports
            .iter()
            .find(|(id, p)| {
                id.split_once('/').and_then(|(n, _)| n.parse::<u32>().ok()) == Some(node)
                    && p.addrs.contains(&addr.ip())
            })
            .map(|(id, _)| id.as_str())
    }

    /// [`Self::device_addrs_on`] with each endpoint's weight (D208): its
    /// port's, or 1 while its port isn't known. Endpoints of weight 0 are
    /// left out, and when that leaves none, the device's address.
    pub fn weighted_addrs_on(&self, device: u32, networks: &[String]) -> Vec<(SocketAddr, f64)> {
        let w: Vec<(SocketAddr, f64)> = self
            .device_addrs_on(device, networks)
            .into_iter()
            .map(|a| (a, self.endpoint_weight(a).unwrap_or(1.0)))
            .filter(|(_, w)| *w > 0.0)
            .collect();
        if w.is_empty() {
            self.device_addr(device)
                .map(|a| (a, 1.0))
                .into_iter()
                .collect()
        } else {
            w
        }
    }

    /// Senders' weight for endpoint `addr` (D208): its port's, from the
    /// reconciler; `None` when its port isn't known yet.
    pub fn endpoint_weight(&self, addr: SocketAddr) -> Option<f64> {
        let p = &self.ports[self.endpoint_port(addr)?];
        Some(f64::from(p.weight_mbs) / 1000.0)
    }

    /// Port `id`'s role (D237): the operator's, else `storage` when one
    /// of its addresses is an endpoint, on a network that carries data,
    /// of one of its node's devices, else `host`.
    pub fn port_role(&self, id: &str) -> PortRole {
        let Some(p) = self.ports.get(id) else {
            return PortRole::Host;
        };
        if let Some(r) = p.role {
            return r;
        }
        let node: Option<u32> = id.split_once('/').and_then(|(n, _)| n.parse().ok());
        let carries = self.endpoints.iter().any(|(d, eps)| {
            self.devices.get(d).map(|d| d.node) == node
                && eps.iter().any(|(_, a)| p.addrs.contains(&a.ip()))
        });
        if carries {
            PortRole::Storage
        } else {
            PortRole::Host
        }
    }

    /// The lending in force on port `id` (D209): its own, else the
    /// cluster's, else `idle`.
    pub fn lending_of(&self, id: &str) -> Lending {
        self.port_lending
            .get(id)
            .copied()
            .or(self.lending)
            .unwrap_or_default()
    }

    /// Sets the lending of port `NODE/NETDEV`, or with `None` of the
    /// cluster; `lending` `None` returns it to the default. Whether it
    /// changed; the epoch moves when it did.
    pub fn set_lending(
        &mut self,
        port: Option<&str>,
        lending: Option<Lending>,
    ) -> Result<bool, String> {
        let changed = match port {
            None => std::mem::replace(&mut self.lending, lending) != lending,
            Some(id) => {
                self.port_node(id)?;
                match lending {
                    Some(l) => self.port_lending.insert(id.to_string(), l) != Some(l),
                    None => self.port_lending.remove(id).is_some(),
                }
            }
        };
        if changed {
            self.epoch += 1;
        }
        Ok(changed)
    }

    /// Claims port `NODE/NETDEV` for `holder` until `expires_ms` (D205):
    /// a new claim, or its holder's renewal or change. Refused while
    /// another holder's claim on it is live at `now_ms`.
    pub fn claim_port(
        &mut self,
        id: &str,
        holder: &str,
        exclusive: bool,
        expires_ms: u64,
        now_ms: u64,
    ) -> Result<(), String> {
        self.port_node(id)?;
        if holder.is_empty() || holder.len() > 128 {
            return Err("a claim's holder is 1 to 128 bytes".into());
        }
        if let Some(c) = self.claims.get(id)
            && c.holder != holder
            && c.expires_ms > now_ms
        {
            return Err(format!("port {id} is claimed by {}", c.holder));
        }
        let new = ClaimInfo {
            holder: holder.to_string(),
            exclusive,
            expires_ms,
        };
        if self.claims.insert(id.to_string(), new.clone()) != Some(new) {
            self.epoch += 1;
        }
        Ok(())
    }

    /// Ends `holder`'s claim on port `id`, or with `any` whoever holds it.
    pub fn release_claim(&mut self, id: &str, holder: &str, any: bool) -> Result<(), String> {
        match self.claims.get(id) {
            None => Err(format!("port {id} has no claim")),
            Some(c) if !any && c.holder != holder => {
                Err(format!("port {id} is claimed by {}", c.holder))
            }
            Some(_) => {
                self.claims.remove(id);
                self.epoch += 1;
                Ok(())
            }
        }
    }

    /// Drops the claims that lapsed by `now_ms`, returning them. The
    /// epoch moves when any did.
    pub fn lapse_claims(&mut self, now_ms: u64) -> Vec<(String, ClaimInfo)> {
        let gone: Vec<(String, ClaimInfo)> = self
            .claims
            .iter()
            .filter(|(_, c)| c.expires_ms <= now_ms)
            .map(|(id, c)| (id.clone(), c.clone()))
            .collect();
        for (id, _) in &gone {
            self.claims.remove(id);
        }
        if !gone.is_empty() {
            self.epoch += 1;
        }
        gone
    }

    /// The node of port `NODE/NETDEV`, which must be the map's.
    fn port_node(&self, id: &str) -> Result<u32, String> {
        let (node, dev) = id
            .split_once('/')
            .ok_or_else(|| format!("{id}: a port is NODE/NETDEV"))?;
        let node: u32 = node
            .parse()
            .map_err(|_| format!("{id}: a port is NODE/NETDEV"))?;
        if !self.nodes.contains_key(&node) {
            return Err(format!("no node {node}"));
        }
        if dev.is_empty() || dev.contains(char::is_whitespace) {
            return Err(format!("{id}: no such network device name"));
        }
        Ok(node)
    }

    fn lending_code(l: Lending) -> u8 {
        Lending::ALL.iter().position(|x| *x == l).unwrap_or(0) as u8
    }

    fn role_code(r: PortRole) -> u8 {
        PortRole::ALL.iter().position(|x| *x == r).unwrap_or(0) as u8
    }

    /// Sets port `NODE/NETDEV`'s role, or with `None` returns it to the
    /// default (D237). Whether it changed; the epoch moves when it did.
    pub fn set_port_role(&mut self, id: &str, role: Option<PortRole>) -> Result<bool, String> {
        self.port_node(id)?;
        let p = self.ports.entry(id.to_string()).or_default();
        if p.role == role {
            return Ok(false);
        }
        p.role = role;
        if role.is_none() && p.addrs.is_empty() && *p == PortInfo::default() {
            self.ports.remove(id);
        }
        self.epoch += 1;
        Ok(true)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        // Format 2 adds the blocklist, 3 the devices out by the down-out
        // interval and the failed ones, 4 the weights an operator set, 5
        // devices' kinds and the classes an operator set, 6 class sets, 7
        // a pool's devices added and removed, 8 deleted pools' ids, 9
        // removed devices' and nodes' ids, 10 pools' placement counts,
        // autoscale and splits, 11 cache PGs' generations, 12 fullness
        // ratios other than the defaults and devices past `backfillfull`;
        // a map without them keeps the older format, which nodes from
        // before them read. Why 12 after 11: the feature branch's 9-11 ran
        // on the pilot before main's fullness took 9 (I216). 13: cache
        // pools' grace other than the default, and what they wait for.
        // 14: networks and endpoints; 15: endpoints down (D210); 16:
        // pools' scrub settings other than the defaults (D224); 17: ports'
        // roles, leases and weights (D209, D237); 18: claims and lending
        // settings (D205, D209, D239); 19: hosts bound to realms and
        // tenants' realms (D259); 20: devices to convert to v0.0.8's shard
        // format (D274), asked only once every node reads it; 21: moved
        // projects' tenants (D303), only while a host is bound and a
        // project has moved; 22: pools that require capabilities (D371);
        // 23: the data path's TLS mode other than `off` (D373).
        // 24: revoked certificates (D384), only while there are any.
        // 25: sessions encrypted on untrusted networks (D405), only while
        // that is on.
        // 26: read-only volumes and buckets (D420), only while there are
        // any.
        // 28: networks' transports other than TCP and their traffic
        // classes (13-protocol.md §13.2, D31), only while a network lists
        // another.
        // 29: hsfs metadata servers (D475), only while one heartbeats.
        // 30: hsfs write floors (D508), only while there are any.
        // 31: pools' dedup settings (34-dedup.md §37.10.7), only while a
        // pool has dedup on.
        // 32: their rounds and rates (D546), only while one isn't the
        // default.
        // 33: hsfs filesystems over a quota (D558), only while there are
        // any.
        // 34: the sweep rates of pools with dedup off (D570), only while
        // one has a rate other than the default.
        let format = if self.pools.values().any(|p| p.dedup_off_rate.is_some()) {
            34
        } else if !self.fs_over_quota.is_empty() {
            33
        } else if self
            .pools
            .values()
            .any(|p| p.dedup.is_some_and(|d| !d.paced_by_default()))
        {
            32
        } else if self.pools.values().any(|p| p.dedup.is_some()) {
            31
        } else if !self.fs_floors.is_empty() {
            30
        } else if !self.fsmeta.is_empty() {
            29
        } else if self
            .networks
            .values()
            .any(|n| n.transports != Transports::TCP || n.service_level != 0)
        {
            28
        } else if !self.tree_upgrades.is_empty() {
            27
        } else if !self.readonly.is_empty() || !self.readonly_buckets.is_empty() {
            26
        } else if self.data_tls_encrypt {
            25
        } else if !self.revoked.is_empty() {
            24
        } else if self.data_tls != DataTls::Off {
            23
        } else if self.pools.values().any(|p| p.capabilities) {
            22
        } else if !self.project_tenants.is_empty() {
            21
        } else if !self.upgrades.is_empty() {
            20
        } else if !self.host_realms.is_empty() || !self.tenant_realms.is_empty() {
            19
        } else if !self.claims.is_empty() || self.lending.is_some() || !self.port_lending.is_empty()
        {
            18
        } else if !self.ports.is_empty() {
            17
        } else if self
            .pools
            .values()
            .any(|p| p.scrub != ScrubSettings::default())
        {
            16
        } else if !self.endpoints_down.is_empty() {
            15
        } else if !self.networks.is_empty() || !self.endpoints.is_empty() {
            14
        } else if !self.cache_held.is_empty()
            || !self.cache_released.is_empty()
            || self
                .pools
                .values()
                .any(|p| p.cache_grace != CACHE_GRACE_SECS)
        {
            13
        } else if self.full_ratios != FullRatios::default() || !self.backfillfull.is_empty() {
            12
        } else if !self.cache_gens.is_empty() {
            11
        } else if self
            .pools
            .values()
            .any(|p| p.split.is_some() || p.placement != p.pg_count || !p.autoscale)
        {
            10
        } else if !self.removed_devices.is_empty() || !self.removed_nodes.is_empty() {
            9
        } else if !self.deleted_pools.is_empty() {
            8
        } else if self
            .pools
            .values()
            .any(|p| !p.added.is_empty() || !p.removed.is_empty())
        {
            7
        } else if self.pools.values().any(|p| p.classes.len() > 1) {
            6
        } else if !self.kinds.is_empty() || !self.fixed_classes.is_empty() {
            5
        } else if !self.fixed_weights.is_empty() {
            4
        } else if !self.auto_out.is_empty() || !self.failed.is_empty() {
            3
        } else if !self.blocklist.is_empty() {
            2
        } else {
            1
        };
        e.u32(format).u64(self.epoch).u128(self.cluster_id);
        e.u32(self.nodes.len() as u32);
        for n in self.nodes.values() {
            e.u32(n.id).u32(n.reactors).u32(n.rack).bool(n.up);
        }
        e.u32(self.devices.len() as u32);
        for d in self.devices.values() {
            e.u32(d.id)
                .u32(d.node)
                .u32(d.shard)
                .str(&d.addr.to_string())
                .u64(d.weight.to_bits())
                .str(&d.class)
                .bool(d.up_in);
        }
        e.u32(self.pools.len() as u32);
        for p in self.pools.values() {
            e.u32(p.id).str(&p.name);
            match p.kind {
                PoolKind::Replicated => e.u8(0).u8(0).u8(0),
                PoolKind::Ec { k, m } => e.u8(1).u8(k).u8(m),
                PoolKind::Cache => e.u8(2).u8(0).u8(0),
            };
            e.u8(p.size).u8(p.min_size).u32(p.pg_count);
            e.u8(match p.domain {
                Domain::Device => 0,
                Domain::Host => 1,
                Domain::Rack => 2,
            });
            e.u32(p.chunk_size);
            // One class where formats before 6 keep it; more are in format
            // 6's own section, below.
            match p.classes.first() {
                Some(c) => e.bool(true).str(c),
                None => e.bool(false),
            };
        }
        e.u32(self.pgs.len() as u32);
        for ((pool, pg), i) in &self.pgs {
            e.u32(*pool).u32(*pg).u64(i.epoch).seq(&i.acting, |e, d| {
                e.u32(*d);
            });
            e.seq(&i.up, |e, d| {
                e.u32(*d);
            });
        }
        if format >= 2 {
            e.u32(self.blocklist.len() as u32);
            for (i, b) in &self.blocklist {
                e.u64(*i).u64(b.epoch).u64(b.expires);
            }
        }
        if format >= 3 {
            let sets: &[&BTreeSet<u32>] = if format >= 4 {
                &[&self.auto_out, &self.failed, &self.fixed_weights]
            } else {
                &[&self.auto_out, &self.failed]
            };
            for set in sets.iter().copied() {
                e.u32(set.len() as u32);
                for d in set {
                    e.u32(*d);
                }
            }
        }
        if format >= 5 {
            e.u32(self.kinds.len() as u32);
            for (d, k) in &self.kinds {
                e.u32(*d).u8(k.code());
            }
            e.u32(self.fixed_classes.len() as u32);
            for d in &self.fixed_classes {
                e.u32(*d);
            }
        }
        if format >= 6 {
            let sets: Vec<&PoolInfo> = self
                .pools
                .values()
                .filter(|p| p.classes.len() > 1)
                .collect();
            e.u32(sets.len() as u32);
            for p in sets {
                e.u32(p.id).seq(&p.classes, |e, c| {
                    e.str(c);
                });
            }
        }
        if format >= 7 {
            let edited: Vec<&PoolInfo> = self
                .pools
                .values()
                .filter(|p| !p.added.is_empty() || !p.removed.is_empty())
                .collect();
            e.u32(edited.len() as u32);
            for p in edited {
                e.u32(p.id);
                for set in [&p.added, &p.removed] {
                    e.u32(set.len() as u32);
                    for d in set {
                        e.u32(*d);
                    }
                }
            }
        }
        if format >= 8 {
            e.u32(self.deleted_pools.len() as u32);
            for p in &self.deleted_pools {
                e.u32(*p);
            }
        }
        if format >= 9 {
            for set in [&self.removed_devices, &self.removed_nodes] {
                e.u32(set.len() as u32);
                for id in set {
                    e.u32(*id);
                }
            }
        }
        if format >= 10 {
            // Every pool, in order: its placement count, autoscale and
            // split.
            for p in self.pools.values() {
                e.u32(p.placement).bool(p.autoscale).bool(p.split.is_some());
                if let Some(s) = &p.split {
                    for set in [&s.marked, &s.done] {
                        e.u32(set.len() as u32);
                        for pg in set {
                            e.u32(*pg);
                        }
                    }
                }
            }
        }
        if format >= 11 {
            e.u32(self.cache_gens.len() as u32);
            for (&(pool, pg), &g) in &self.cache_gens {
                e.u32(pool).u32(pg).u64(g);
            }
        }
        if format >= 12 {
            let r = &self.full_ratios;
            e.u16(r.nearfull).u16(r.backfillfull).u16(r.full);
            e.u32(self.backfillfull.len() as u32);
            for d in &self.backfillfull {
                e.u32(*d);
            }
        }
        if format >= 13 {
            for p in self.pools.values() {
                e.u32(p.cache_grace);
            }
            for set in [&self.cache_held, &self.cache_released] {
                e.u32(set.len() as u32);
                for &(a, b) in set {
                    e.u32(a).u32(b);
                }
            }
        }
        if format >= 14 {
            e.u32(self.networks.len() as u32);
            for (name, n) in &self.networks {
                e.str(name)
                    .u8(n.kind.code())
                    .bool(n.trusted)
                    .str(&n.matches);
            }
            e.u32(self.endpoints.len() as u32);
            for (d, eps) in &self.endpoints {
                e.u32(*d).seq(eps, |e, (net, a)| {
                    e.str(net).str(&a.to_string());
                });
            }
        }
        if format >= 15 {
            let down: Vec<SocketAddr> = self.endpoints_down.iter().copied().collect();
            e.seq(&down, |e, a| {
                e.str(&a.to_string());
            });
        }
        if format >= 16 {
            for p in self.pools.values() {
                let s = &p.scrub;
                e.u16(s.hours)
                    .u8(s.deep_every)
                    .bool(s.hole_repair)
                    .u16(s.deep_rate_mib);
            }
        }
        if format >= 17 {
            let ports: Vec<(&String, &PortInfo)> = self.ports.iter().collect();
            e.seq(&ports, |e, (id, p)| {
                let opt = |e: &mut Enc, v: Option<u64>| {
                    e.bool(v.is_some()).u64(v.unwrap_or(0));
                };
                e.str(id)
                    .u8(p.role.map_or(0, |r| 1 + Self::role_code(r)))
                    .seq(&p.addrs, |e, a| {
                        e.str(&a.to_string());
                    })
                    .bool(p.lent);
                opt(e, p.revoking);
                e.u32(p.weight_mbs);
                opt(e, p.last_change);
            });
        }
        if format >= 18 {
            let claims: Vec<(&String, &ClaimInfo)> = self.claims.iter().collect();
            e.seq(&claims, |e, (id, c)| {
                e.str(id).str(&c.holder).bool(c.exclusive).u64(c.expires_ms);
            });
            e.u8(self.lending.map_or(0, |l| 1 + Self::lending_code(l)));
            let lending: Vec<(&String, &Lending)> = self.port_lending.iter().collect();
            e.seq(&lending, |e, (id, l)| {
                e.str(id).u8(Self::lending_code(**l));
            });
        }
        if format >= 19 {
            let hosts: Vec<(&String, &Vec<u32>)> = self.host_realms.iter().collect();
            e.seq(&hosts, |e, (host, realms)| {
                e.str(host).seq(realms, |e, r| {
                    e.u32(*r);
                });
            });
            let tenants: Vec<(&u32, &u32)> = self.tenant_realms.iter().collect();
            e.seq(&tenants, |e, (t, r)| {
                e.u32(**t).u32(**r);
            });
        }
        if format >= 20 {
            let up: Vec<u32> = self.upgrades.iter().copied().collect();
            e.seq(&up, |e, d| {
                e.u32(*d);
            });
        }
        if format >= 21 {
            let p: Vec<(&u32, &u32)> = self.project_tenants.iter().collect();
            e.seq(&p, |e, (p, t)| {
                e.u32(**p).u32(**t);
            });
        }
        if format >= 22 {
            for p in self.pools.values() {
                e.bool(p.capabilities);
            }
        }
        if format >= 23 {
            e.u8(self.data_tls as u8);
        }
        if format >= 24 {
            e.u32(self.revoked.len() as u32);
            for (key, r) in &self.revoked {
                e.str(key).u64(r.until_unix).u64(r.revoked_unix);
            }
        }
        if format >= 25 {
            e.bool(self.data_tls_encrypt);
        }
        if format >= 26 {
            e.u32(self.readonly.len() as u32);
            for (lineage, branch) in &self.readonly {
                e.u128(*lineage).u32(*branch);
            }
            e.u32(self.readonly_buckets.len() as u32);
            for (tenant, name) in &self.readonly_buckets {
                e.u32(*tenant).str(name);
            }
        }
        if format >= 27 {
            let up: Vec<u32> = self.tree_upgrades.iter().copied().collect();
            e.seq(&up, |e, d| {
                e.u32(*d);
            });
        }
        if format >= 28 {
            // In the order of format 14's networks: its transports and
            // its service level, or on RoCE its priority and then its
            // DSCP value. No build wrote `roce` in two bytes.
            for n in self.networks.values() {
                e.u8(n.transports.0);
                if n.transports.roce() {
                    e.u8(n.priority).u8(n.dscp);
                } else {
                    e.u8(n.service_level);
                }
            }
        }
        if format >= 29 {
            e.u32(self.fsmeta.len() as u32);
            for (id, addr) in &self.fsmeta {
                e.str(id).str(&addr.to_string());
            }
        }
        if format >= 30 {
            e.u32(self.fs_floors.len() as u32);
            for ((lineage, branch), epoch) in &self.fs_floors {
                e.u128(*lineage).u32(*branch).u64(*epoch);
            }
        }
        if format >= 31 {
            for p in self.pools.values() {
                match p.dedup {
                    Some(d) => e.bool(true).u32(d.cold_after),
                    None => e.bool(false),
                };
            }
        }
        if format >= 32 {
            for d in self.pools.values().filter_map(|p| p.dedup) {
                e.u16(d.every_hours).u16(d.rate_mib);
            }
        }
        if format >= 33 {
            e.u32(self.fs_over_quota.len() as u32);
            for id in &self.fs_over_quota {
                e.u128(*id);
            }
        }
        if format >= 34 {
            let off: Vec<(u32, u16)> = self
                .pools
                .values()
                .filter_map(|p| p.dedup_off_rate.map(|r| (p.id, r)))
                .collect();
            e.u32(off.len() as u32);
            for (pool, rate) in off {
                e.u32(pool).u16(rate);
            }
        }
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<Self, DecodeError> {
        let mut d = Dec::new(b);
        let v = d.u32()?;
        if !(1..=34).contains(&v) {
            return Err(DecodeError::Invalid {
                field: "map version",
                value: v as u64,
            });
        }
        let mut m = ClusterMap {
            epoch: d.u64()?,
            cluster_id: d.u128()?,
            ..Default::default()
        };
        for _ in 0..d.u32()? {
            let id = d.u32()?;
            m.nodes.insert(
                id,
                NodeInfo {
                    id,
                    reactors: d.u32()?,
                    rack: d.u32()?,
                    up: d.bool()?,
                },
            );
        }
        for _ in 0..d.u32()? {
            let id = d.u32()?;
            m.devices.insert(
                id,
                DeviceInfo {
                    id,
                    node: d.u32()?,
                    shard: d.u32()?,
                    addr: d.str()?.parse().map_err(|_| DecodeError::Utf8)?,
                    weight: f64::from_bits(d.u64()?),
                    class: d.str()?.to_string(),
                    up_in: d.bool()?,
                },
            );
        }
        for _ in 0..d.u32()? {
            let id = d.u32()?;
            let name = d.str()?.to_string();
            let kind = match (d.u8()?, d.u8()?, d.u8()?) {
                (0, _, _) => PoolKind::Replicated,
                (2, _, _) => PoolKind::Cache,
                (_, k, m) => PoolKind::Ec { k, m },
            };
            let size = d.u8()?;
            let min_size = d.u8()?;
            let pg_count = d.u32()?;
            let domain = match d.u8()? {
                0 => Domain::Device,
                1 => Domain::Host,
                _ => Domain::Rack,
            };
            let chunk_size = d.u32()?;
            let classes = if d.bool()? {
                vec![d.str()?.to_string()]
            } else {
                Vec::new()
            };
            m.pools.insert(
                id,
                PoolInfo {
                    id,
                    name,
                    kind,
                    size,
                    min_size,
                    pg_count,
                    domain,
                    chunk_size,
                    classes,
                    added: BTreeSet::new(),
                    removed: BTreeSet::new(),
                    placement: pg_count,
                    split: None,
                    autoscale: true,
                    cache_grace: CACHE_GRACE_SECS,
                    scrub: ScrubSettings::default(),
                    capabilities: false,
                    dedup: None,
                    dedup_off_rate: None,
                },
            );
        }
        for _ in 0..d.u32()? {
            let pool = d.u32()?;
            let pg = d.u32()?;
            let epoch = d.u64()?;
            let acting = d.seq(4, |d| d.u32())?;
            let up = d.seq(4, |d| d.u32())?;
            m.pgs.insert((pool, pg), PgInfo { epoch, acting, up });
        }
        if v >= 2 {
            for _ in 0..d.u32()? {
                let i = d.u64()?;
                m.blocklist.insert(
                    i,
                    Blocked {
                        epoch: d.u64()?,
                        expires: d.u64()?,
                    },
                );
            }
        }
        if v >= 3 {
            m.auto_out = d.seq(4, |d| d.u32())?.into_iter().collect();
            m.failed = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 4 {
            m.fixed_weights = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 5 {
            m.kinds = d
                .seq(5, |d| {
                    let id = d.u32()?;
                    let c = d.u8()?;
                    let k = DeviceKind::from_code(c).ok_or(DecodeError::Invalid {
                        field: "device kind",
                        value: c as u64,
                    })?;
                    Ok((id, k))
                })?
                .into_iter()
                .collect();
            m.fixed_classes = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 6 {
            for _ in 0..d.u32()? {
                let id = d.u32()?;
                let classes = d.seq(1, |d| Ok(d.str()?.to_string()))?;
                if let Some(p) = m.pools.get_mut(&id) {
                    p.classes = classes;
                }
            }
        }
        if v >= 7 {
            for _ in 0..d.u32()? {
                let id = d.u32()?;
                let added = d.seq(4, |d| d.u32())?.into_iter().collect();
                let removed = d.seq(4, |d| d.u32())?.into_iter().collect();
                if let Some(p) = m.pools.get_mut(&id) {
                    p.added = added;
                    p.removed = removed;
                }
            }
        }
        if v >= 8 {
            m.deleted_pools = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 9 {
            m.removed_devices = d.seq(4, |d| d.u32())?.into_iter().collect();
            m.removed_nodes = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 10 {
            for p in m.pools.values_mut() {
                p.placement = d.u32()?;
                p.autoscale = d.bool()?;
                if d.bool()? {
                    p.split = Some(Split {
                        marked: d.seq(4, |d| d.u32())?.into_iter().collect(),
                        done: d.seq(4, |d| d.u32())?.into_iter().collect(),
                    });
                }
            }
        }
        if v >= 11 {
            for _ in 0..d.u32()? {
                let k = (d.u32()?, d.u32()?);
                m.cache_gens.insert(k, d.u64()?);
            }
        }
        if v >= 12 {
            m.full_ratios = FullRatios {
                nearfull: d.u16()?,
                backfillfull: d.u16()?,
                full: d.u16()?,
            };
            m.backfillfull = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 13 {
            for p in m.pools.values_mut() {
                p.cache_grace = d.u32()?;
            }
            m.cache_held = d
                .seq(8, |d| Ok((d.u32()?, d.u32()?)))?
                .into_iter()
                .collect();
            m.cache_released = d
                .seq(8, |d| Ok((d.u32()?, d.u32()?)))?
                .into_iter()
                .collect();
        }
        if v >= 14 {
            for _ in 0..d.u32()? {
                let name = d.str()?.to_string();
                let c = d.u8()?;
                let kind = NetKind::from_code(c).ok_or(DecodeError::Invalid {
                    field: "network kind",
                    value: c as u64,
                })?;
                let trusted = d.bool()?;
                let matches = d.str()?.to_string();
                m.networks.insert(
                    name,
                    NetworkDef {
                        kind,
                        trusted,
                        subnet: NetworkDef::subnet_of(&matches),
                        matches,
                        transports: Transports::TCP,
                        service_level: 0,
                        dscp: 0,
                        priority: 0,
                    },
                );
            }
            for _ in 0..d.u32()? {
                let dev = d.u32()?;
                let eps = d.seq(2, |d| {
                    let net = d.str()?.to_string();
                    let a = d.str()?.parse().map_err(|_| DecodeError::Utf8)?;
                    Ok((net, a))
                })?;
                m.endpoints.insert(dev, eps);
            }
        }
        if v >= 15 {
            m.endpoints_down = d
                .seq(2, |d| d.str()?.parse().map_err(|_| DecodeError::Utf8))?
                .into_iter()
                .collect();
        }
        if v >= 16 {
            for p in m.pools.values_mut() {
                p.scrub = ScrubSettings {
                    hours: d.u16()?,
                    deep_every: d.u8()?,
                    hole_repair: d.bool()?,
                    deep_rate_mib: d.u16()?,
                };
            }
        }
        if v >= 17 {
            let ports = d.seq(2, |d| {
                let id = d.str()?.to_string();
                let role = match d.u8()? {
                    0 => None,
                    c => Some(
                        *PortRole::ALL
                            .get(usize::from(c) - 1)
                            .ok_or(DecodeError::Utf8)?,
                    ),
                };
                let addrs = d.seq(2, |d| d.str()?.parse().map_err(|_| DecodeError::Utf8))?;
                let lent = d.bool()?;
                let opt = |d: &mut Dec| -> Result<Option<u64>, DecodeError> {
                    let some = d.bool()?;
                    let v = d.u64()?;
                    Ok(some.then_some(v))
                };
                let revoking = opt(d)?;
                let weight_mbs = d.u32()?;
                let last_change = opt(d)?;
                Ok((
                    id,
                    PortInfo {
                        role,
                        addrs,
                        lent,
                        revoking,
                        weight_mbs,
                        last_change,
                    },
                ))
            })?;
            m.ports = ports.into_iter().collect();
        }
        if v >= 18 {
            let lending = |c: u8| {
                Lending::ALL
                    .get(usize::from(c))
                    .copied()
                    .ok_or(DecodeError::Utf8)
            };
            m.claims = d
                .seq(2, |d| {
                    Ok((
                        d.str()?.to_string(),
                        ClaimInfo {
                            holder: d.str()?.to_string(),
                            exclusive: d.bool()?,
                            expires_ms: d.u64()?,
                        },
                    ))
                })?
                .into_iter()
                .collect();
            m.lending = match d.u8()? {
                0 => None,
                c => Some(lending(c - 1)?),
            };
            m.port_lending = d
                .seq(2, |d| Ok((d.str()?.to_string(), lending(d.u8()?)?)))?
                .into_iter()
                .collect();
        }
        if v >= 19 {
            m.host_realms = d
                .seq(8, |d| Ok((d.str()?.to_string(), d.seq(4, |d| d.u32())?)))?
                .into_iter()
                .collect();
            m.tenant_realms = d
                .seq(8, |d| Ok((d.u32()?, d.u32()?)))?
                .into_iter()
                .collect();
        }
        if v >= 20 {
            m.upgrades = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 21 {
            m.project_tenants = d
                .seq(8, |d| Ok((d.u32()?, d.u32()?)))?
                .into_iter()
                .collect();
        }
        if v >= 22 {
            for p in m.pools.values_mut() {
                p.capabilities = d.bool()?;
            }
        }
        if v >= 23 {
            m.data_tls = *DataTls::ALL
                .get(usize::from(d.u8()?))
                .ok_or(DecodeError::Utf8)?;
        }
        if v >= 24 {
            for _ in 0..d.u32()? {
                let key = d.str()?.to_string();
                m.revoked.insert(
                    key,
                    RevokedCert {
                        until_unix: d.u64()?,
                        revoked_unix: d.u64()?,
                    },
                );
            }
        }
        if v >= 25 {
            m.data_tls_encrypt = d.bool()?;
        }
        if v >= 26 {
            for _ in 0..d.u32()? {
                m.readonly.insert((d.u128()?, d.u32()?));
            }
            for _ in 0..d.u32()? {
                m.readonly_buckets.insert((d.u32()?, d.str()?.to_string()));
            }
        }
        if v >= 27 {
            m.tree_upgrades = d.seq(4, |d| d.u32())?.into_iter().collect();
        }
        if v >= 28 {
            for n in m.networks.values_mut() {
                let c = d.u8()?;
                n.transports = Transports::from_code(c).ok_or(DecodeError::Invalid {
                    field: "network transports",
                    value: c as u64,
                })?;
                let level = d.u8()?;
                if n.transports.roce() {
                    let dscp = d.u8()?;
                    if level > MAX_PRIORITY {
                        return Err(DecodeError::Invalid {
                            field: "network PFC priority",
                            value: level as u64,
                        });
                    }
                    if dscp > MAX_DSCP {
                        return Err(DecodeError::Invalid {
                            field: "network DSCP",
                            value: dscp as u64,
                        });
                    }
                    (n.priority, n.dscp) = (level, dscp);
                    continue;
                }
                if level > MAX_SERVICE_LEVEL || (level != 0 && !n.transports.ib()) {
                    return Err(DecodeError::Invalid {
                        field: "network service level",
                        value: level as u64,
                    });
                }
                n.service_level = level;
            }
        }
        if v >= 29 {
            for _ in 0..d.u32()? {
                let id = d.str()?.to_string();
                let addr = d.str()?;
                let addr = addr.parse().map_err(|_| DecodeError::Invalid {
                    field: "metadata server address",
                    value: addr.len() as u64,
                })?;
                m.fsmeta.insert(id, addr);
            }
        }
        if v >= 30 {
            for _ in 0..d.u32()? {
                let lineage = d.u128()?;
                let branch = d.u32()?;
                m.fs_floors.insert((lineage, branch), d.u64()?);
            }
        }
        if v >= 31 {
            for p in m.pools.values_mut() {
                p.dedup = if d.bool()? {
                    Some(DedupSettings::new(d.u32()?))
                } else {
                    None
                };
            }
        }
        if v >= 32 {
            for s in m.pools.values_mut().filter_map(|p| p.dedup.as_mut()) {
                s.every_hours = d.u16()?;
                s.rate_mib = d.u16()?;
            }
        }
        if v >= 33 {
            for _ in 0..d.u32()? {
                m.fs_over_quota.insert(d.u128()?);
            }
        }
        if v >= 34 {
            for _ in 0..d.u32()? {
                let pool = d.u32()?;
                let rate = d.u16()?;
                let p = m.pools.get_mut(&pool).ok_or(DecodeError::Invalid {
                    field: "dedup off rate's pool",
                    value: u64::from(pool),
                })?;
                p.dedup_off_rate = Some(rate);
            }
        }
        d.finish()?;
        Ok(m)
    }
}

/// A replicated pool with defaults for tests and small clusters.
/// The `.meta` pool's id (06-metadata.md §4.2): volume headers and
/// directories. Reserved; added by [`ClusterMap::ensure_meta_pool`].
pub const META_POOL: u32 = 0;

pub fn replicated_pool(id: u32, name: &str, size: u8, pg_count: u32) -> PoolInfo {
    PoolInfo {
        id,
        name: name.into(),
        kind: PoolKind::Replicated,
        size,
        min_size: size.div_ceil(2).max(1),
        pg_count,
        domain: Domain::Host,
        chunk_size: 4 << 20,
        classes: Vec::new(),
        added: BTreeSet::new(),
        removed: BTreeSet::new(),
        placement: pg_count,
        split: None,
        autoscale: true,
        cache_grace: CACHE_GRACE_SECS,
        scrub: ScrubSettings::default(),
        capabilities: false,
        dedup: None,
        dedup_off_rate: None,
    }
}

/// Parses a cluster file:
///
/// ```text
/// # comments and blank lines are ignored
/// cluster 42
/// node 0 rack 0 10.0.0.1:9100 10.0.0.1:9101   # one address per reactor
/// node 1 rack 0 10.0.0.2:9100 10.0.0.2:9101
/// pool 1 vol replicated size 3 min 2 pgs 128 chunk 4194304 domain host
/// ```
///
/// and returns the map with every PG placed.
/// `[ID@]ADDR`, as a node's devices are given (`hyperstord --shard`, the
/// cluster file; D169): the id named, if any, and the rest.
pub fn split_device_id(s: &str) -> Result<(Option<u32>, &str), String> {
    match s.split_once('@') {
        None => Ok((None, s)),
        Some((id, rest)) => id
            .parse::<u32>()
            .map(|id| (Some(id), rest))
            .map_err(|_| format!("{id:?} is not a device id")),
    }
}

/// The ids of a node's devices, in order (24-pools-and-devices.md
/// §27.2.3, D169): each named id as given, each other `node * 1000 +` its
/// position. A named id must be one of the node's (`node * 1000` to
/// `node * 1000 + 999`), and no two may be the same.
pub fn device_ids(node: u32, named: &[Option<u32>]) -> Result<Vec<u32>, String> {
    let ids: Vec<u32> = named
        .iter()
        .enumerate()
        .map(|(i, n)| n.unwrap_or(node * 1000 + i as u32))
        .collect();
    for (i, id) in ids.iter().enumerate() {
        if *id / 1000 != node || node > u32::MAX / 1000 {
            return Err(format!(
                "device {id} isn't one of node {node}'s ({}–{})",
                node * 1000,
                node * 1000 + 999
            ));
        }
        if ids[..i].contains(id) {
            return Err(format!("device {id} is given twice"));
        }
    }
    Ok(ids)
}

pub fn parse_cluster(text: &str) -> Result<ClusterMap, String> {
    let mut map = ClusterMap::new(0);
    for (lineno, line) in text.lines().enumerate() {
        let line = line.split('#').next().unwrap().trim();
        if line.is_empty() {
            continue;
        }
        let w: Vec<&str> = line.split_whitespace().collect();
        let bad = |what: &str| format!("line {}: {what}: {line}", lineno + 1);
        let num = |s: &str| s.parse::<u64>().map_err(|_| bad("expected a number"));
        match w[0] {
            "cluster" if w.len() == 2 => map.cluster_id = num(w[1])? as u128,
            // data-tls off|allow|require [encrypt]: the mode a new cluster
            // starts in (D373, D380), and whether its sessions stay
            // encrypted on networks not marked trusted (D405); a file
            // without the line starts `off`.
            "data-tls" if w.len() == 2 || (w.len() == 3 && w[2] == "encrypt") => {
                map.data_tls =
                    DataTls::parse(w[1]).ok_or_else(|| bad("data-tls is off, allow or require"))?;
                map.data_tls_encrypt = w.len() == 3;
            }
            "node" if w.len() >= 5 && w[2] == "rack" => {
                let node = num(w[1])? as u32;
                let mut named = Vec::new();
                let mut addrs: Vec<SocketAddr> = Vec::new();
                for a in &w[4..] {
                    let (id, a) = split_device_id(a).map_err(|e| bad(&e))?;
                    named.push(id);
                    addrs.push(a.parse().map_err(|_| bad("bad address"))?);
                }
                let ids = device_ids(node, &named).map_err(|e| bad(&e))?;
                let devices: Vec<(u32, SocketAddr)> = ids.into_iter().zip(addrs).collect();
                map.add_node_ids(node, &devices, num(w[3])? as u32);
            }
            // network NAME control|data|both [trusted]
            //   [transports tcp[,ib|,roce]] [service-level N] [dscp N]
            //   [pfc-priority N] subnet CIDR | ib PREFIX
            "network" if w.len() >= 5 => {
                let trusted = w[3] == "trusted";
                let mut at = 3 + usize::from(trusted);
                let (mut transports, mut level) = ("tcp", 0);
                let (mut dscp, mut priority) = (0, 0);
                while at + 1 < w.len() {
                    match w[at] {
                        "transports" => transports = w[at + 1],
                        "service-level" => {
                            level = u32::try_from(num(w[at + 1])?)
                                .map_err(|_| bad("bad service level"))?;
                        }
                        "dscp" => {
                            dscp = u32::try_from(num(w[at + 1])?).map_err(|_| bad("bad DSCP"))?;
                        }
                        "pfc-priority" => {
                            priority = u32::try_from(num(w[at + 1])?)
                                .map_err(|_| bad("bad PFC priority"))?;
                        }
                        _ => break,
                    }
                    at += 2;
                }
                let rest = w[at..].join(" ");
                let def = NetworkDef::parse(w[2], trusted, &rest)
                    .and_then(|d| d.carried_by(transports, level))
                    .and_then(|d| d.in_class(dscp, priority))
                    .map_err(|e| bad(&e))?;
                if map.networks.contains_key(w[1]) {
                    return Err(bad("network given twice"));
                }
                map.networks.insert(w[1].to_string(), def);
            }
            // endpoint DEV NETWORK IP:PORT
            "endpoint" if w.len() == 4 => {
                let dev = num(w[1])? as u32;
                if !map.devices.contains_key(&dev) {
                    return Err(bad("no such device (give its node first)"));
                }
                if !map.networks.contains_key(w[2]) {
                    return Err(bad("no such network (give it first)"));
                }
                let a: SocketAddr = w[3].parse().map_err(|_| bad("bad address"))?;
                let eps = map.endpoints.entry(dev).or_default();
                if eps.iter().any(|(n, x)| n == w[2] && *x == a) {
                    return Err(bad("endpoint given twice"));
                }
                eps.push((w[2].to_string(), a));
            }
            // port NODE NETDEV ROLE (D237)
            "port" if w.len() == 4 => {
                let role = PortRole::from_name(w[3]).ok_or_else(|| {
                    bad("a port's role is host, uplink, storage, compute, converged or vm")
                })?;
                map.set_port_role(&format!("{}/{}", num(w[1])?, w[2]), Some(role))
                    .map_err(|e| bad(&e))?;
            }
            "pool" if w.len() >= 4 => {
                if num(w[1])? as u32 == META_POOL {
                    return Err(bad("pool 0 is reserved for .meta"));
                }
                let mut p = replicated_pool(num(w[1])? as u32, w[2], 3, 128);
                let mut i = 3;
                if w[3] == "replicated" {
                    i = 4;
                } else if w[3] == "cache" {
                    // cache [copies N]: one copy unless told otherwise
                    p.kind = PoolKind::Cache;
                    p.size = 1;
                    p.min_size = 1;
                    i = 4;
                } else if let Some(km) = w[3].strip_prefix("ec") {
                    // ec4+2
                    let (k, m) = km.split_once('+').ok_or_else(|| bad("ec needs k+m"))?;
                    let (k, m) = (num(k)? as u8, num(m)? as u8);
                    p.kind = PoolKind::Ec { k, m };
                    p.size = k + m;
                    p.min_size = k + 1;
                    i = 4;
                }
                while i + 1 < w.len() {
                    match w[i] {
                        "size" | "copies" => p.size = num(w[i + 1])? as u8,
                        "min" => p.min_size = num(w[i + 1])? as u8,
                        "pgs" => p.pg_count = num(w[i + 1])? as u32,
                        "chunk" => p.chunk_size = num(w[i + 1])? as u32,
                        "class" => {
                            p.classes = w[i + 1]
                                .split(',')
                                .filter(|c| !c.is_empty())
                                .map(str::to_string)
                                .collect()
                        }
                        "domain" => {
                            p.domain = match w[i + 1] {
                                "device" => Domain::Device,
                                "host" => Domain::Host,
                                "rack" => Domain::Rack,
                                _ => return Err(bad("domain is device, host or rack")),
                            }
                        }
                        _ => return Err(bad("unknown pool option")),
                    }
                    i += 2;
                }
                if !p.pg_count.is_power_of_two() {
                    return Err(bad("pgs must be a power of two"));
                }
                p.placement = p.pg_count;
                map.add_pool(p);
            }
            _ => return Err(bad("unknown line")),
        }
    }
    map.ensure_meta_pool();
    map.recompute();
    Ok(map)
}

#[cfg(test)]
mod network_tests {
    use super::*;

    const FILE: &str = "cluster 1
network mgmt control subnet 203.0.113.0/24
network ib data trusted ib fe80:0000:0000:0000
node 0 rack 0 203.0.113.10:9100 203.0.113.10:9101
endpoint 0 ib 192.0.2.10:9100
endpoint 0 ib 192.0.2.11:9100
endpoint 1 ib 192.0.2.12:9101
node 1 rack 0 203.0.113.11:9100
pool 1 v replicated size 2 min 1 pgs 8
";

    /// Networks and endpoints come from the cluster file, travel in format
    /// 14, and a map without them keeps its older format.
    #[test]
    fn networks_and_endpoints_round_trip_in_format_14_only_when_set() {
        let m = parse_cluster(FILE).unwrap();
        assert_eq!(m.networks.len(), 2);
        let ib = &m.networks["ib"];
        assert_eq!((ib.kind, ib.trusted), (NetKind::Data, true));
        assert_eq!(ib.matches, "ib fe80:0000:0000:0000");
        assert_eq!(m.networks["mgmt"].matches, "subnet 203.0.113.0/24");
        assert_eq!(m.endpoints[&0].len(), 2);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 14);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        let mut plain = m.clone();
        plain.networks.clear();
        plain.endpoints.clear();
        let b = plain.encode();
        assert!(u32::from_le_bytes(b[..4].try_into().unwrap()) < 14);
        assert_eq!(ClusterMap::decode(&b).unwrap(), plain);
    }

    /// D284: a running cluster's networks change through the map. One
    /// that devices have endpoints on stays, keeps carrying data and keeps
    /// its match; its trust may change. An unchanged one moves no epoch.
    #[test]
    fn networks_are_set_and_removed_unless_endpoints_are_on_them() {
        let mut m = parse_cluster(FILE).unwrap();
        let fast = NetworkDef::parse("data", false, "subnet 198.51.100.0/24").unwrap();
        let e = m.epoch;
        assert_eq!(m.set_network("fast", Some(fast.clone())), Ok(true));
        assert_eq!(m.epoch, e + 1);
        assert_eq!(m.set_network("fast", Some(fast.clone())), Ok(false));
        assert_eq!(m.epoch, e + 1, "unchanged");
        let ep = "198.51.100.10:9100".parse().unwrap();
        m.set_endpoints(1, vec![("fast".into(), ep)]).unwrap();
        let err = m.set_network("fast", None).unwrap_err();
        assert!(
            err.contains("devices [1]") && err.contains("stays"),
            "{err}"
        );
        let control = NetworkDef::parse("control", false, "subnet 198.51.100.0/24").unwrap();
        assert!(m.set_network("fast", Some(control)).is_err());
        let moved = NetworkDef::parse("data", false, "subnet 198.51.0.0/16").unwrap();
        assert!(m.set_network("fast", Some(moved)).is_err());
        let trusted = NetworkDef::parse("data", true, "subnet 198.51.100.0/24").unwrap();
        assert_eq!(m.set_network("fast", Some(trusted)), Ok(true));
        m.set_endpoints(1, Vec::new()).unwrap();
        assert_eq!(m.set_network("fast", None), Ok(true));
        assert!(!m.networks.contains_key("fast"));
        assert!(
            m.set_network("fast", None)
                .unwrap_err()
                .contains("no network")
        );
        // The same parts the cluster file takes, and its refusals.
        assert!(NetworkDef::parse("fast", false, "subnet 10.0.0.0/8").is_err());
        assert!(NetworkDef::parse("data", false, "subnet 10.0.0.0/33").is_err());
        assert!(NetworkDef::parse("data", false, "10.0.0.0/8").is_err());
        assert_eq!(
            NetworkDef::parse("both", false, "ib fe80:0:0:0")
                .unwrap()
                .matches,
            "ib fe80:0:0:0"
        );
    }

    #[test]
    fn a_sender_takes_an_endpoint_on_its_networks_else_the_address() {
        let m = parse_cluster(FILE).unwrap();
        let ib = vec!["ib".to_string()];
        let a = |s: &str| s.parse::<SocketAddr>().unwrap();
        assert_eq!(m.device_addr_on(0, &ib), Some(a("192.0.2.10:9100")));
        assert_eq!(m.device_addr_on(1, &ib), Some(a("192.0.2.12:9101")));
        // No endpoint on the network, or no network: the device's address.
        assert_eq!(m.device_addr_on(1000, &ib), Some(a("203.0.113.11:9100")));
        assert_eq!(m.device_addr_on(0, &[]), Some(a("203.0.113.10:9100")));
        assert_eq!(
            m.device_addr_on(0, &["eth".into()]),
            Some(a("203.0.113.10:9100"))
        );
        assert_eq!(m.device_addr_on(7, &ib), None);
        // Every endpoint on the first network with any, for choosing.
        assert_eq!(
            m.device_addrs_on(0, &["eth".into(), "ib".into()]),
            vec![a("192.0.2.10:9100"), a("192.0.2.11:9100")]
        );
        assert_eq!(m.device_addrs_on(1000, &ib), vec![a("203.0.113.11:9100")]);
        assert!(m.device_addrs_on(7, &ib).is_empty());
    }

    /// Endpoints marked down (D210) travel in format 15; senders skip
    /// them for the device's others, or its address when none is up, and
    /// still have them as paths to ping. They go with their device.
    #[test]
    fn senders_skip_endpoints_down_and_keep_pinging_them() {
        let mut m = parse_cluster(FILE).unwrap();
        let ib = vec!["ib".to_string()];
        let a = |s: &str| s.parse::<SocketAddr>().unwrap();
        m.endpoints_down.insert(a("192.0.2.10:9100"));
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 15);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        assert_eq!(m.device_addrs_on(0, &ib), vec![a("192.0.2.11:9100")]);
        assert_eq!(m.device_addr_on(0, &ib), Some(a("192.0.2.11:9100")));
        assert_eq!(
            m.device_paths_on(0, &ib),
            vec![a("192.0.2.10:9100"), a("192.0.2.11:9100")]
        );
        assert_eq!(m.endpoint_device(a("192.0.2.11:9100")), Some(0));
        m.endpoints_down.insert(a("192.0.2.11:9100"));
        assert_eq!(m.device_addrs_on(0, &ib), vec![a("203.0.113.10:9100")]);
        assert_eq!(m.device_addr_on(0, &ib), Some(a("203.0.113.10:9100")));
        assert_eq!(m.device_paths_on(0, &[]), vec![a("203.0.113.10:9100")]);
        // Replaced endpoints and removed devices take their marks along.
        m.set_endpoints(0, vec![("ib".into(), a("192.0.2.11:9100"))])
            .unwrap();
        assert_eq!(m.endpoints_down.len(), 1);
        m.remove_device(0);
        assert!(m.endpoints_down.is_empty());
        assert!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()) < 15);
    }

    /// HS6: a network's transports and its service level come from the
    /// cluster file and `SetNetwork`, travel in format 28 only while a
    /// network lists more than TCP, and say which addresses' sessions may
    /// move to InfiniBand queue pairs: those in such a network's subnet,
    /// and its endpoints' where it is matched by an InfiniBand prefix.
    #[test]
    fn a_networks_transports_say_which_sessions_may_move_to_rdma() {
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        let plain = parse_cluster(FILE).unwrap();
        assert_eq!(plain.networks["ib"].transports, Transports::TCP);
        assert_eq!(plain.rdma(ip("192.0.2.10")), None);
        let file = FILE.replace(
            "network ib data trusted ib",
            "network ib data trusted transports ib,tcp service-level 3 ib",
        ) + "network fast both transports tcp,ib subnet 198.51.100.0/24\n";
        let m = parse_cluster(&file).unwrap();
        let ib = &m.networks["ib"];
        assert_eq!((ib.transports, ib.service_level), (Transports::TCP_IB, 3));
        assert_eq!(
            (ib.trusted, &ib.matches[..]),
            (true, "ib fe80:0000:0000:0000")
        );
        assert_eq!(ib.transports.names(), "tcp,ib");
        // An endpoint's address on the network matched by prefix, an
        // address in the other's subnet (IPv4 as IPv6 too), and none
        // elsewhere: the control network, an address on no network.
        let level = |service_level| Some(Rdma::Ib { service_level });
        assert_eq!(m.rdma(ip("192.0.2.10")), level(3));
        assert_eq!(m.rdma(ip("192.0.2.12")), level(3));
        assert_eq!(m.rdma(ip("198.51.100.7")), level(0));
        assert_eq!(m.rdma(ip("::ffff:198.51.100.7")), level(0));
        assert_eq!(m.rdma(ip("192.0.2.13")), None);
        assert_eq!(m.rdma(ip("203.0.113.10")), None);
        assert_eq!(m.rdma(ip("127.0.0.1")), None);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 28);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        // Set back through the map (D284), the format goes back with it;
        // the epoch moves only on a change.
        let mut back = m.clone();
        let e = back.epoch;
        let tcp = |n: &NetworkDef| NetworkDef {
            transports: Transports::TCP,
            service_level: 0,
            ..n.clone()
        };
        assert!(
            back.set_network("ib", Some(tcp(&m.networks["ib"])))
                .unwrap()
        );
        assert!(
            back.set_network("fast", Some(tcp(&m.networks["fast"])))
                .unwrap()
        );
        assert!(
            !back
                .set_network("fast", Some(tcp(&m.networks["fast"])))
                .unwrap()
        );
        assert_eq!(back.epoch, e + 2);
        assert_eq!(back.rdma(ip("192.0.2.10")), None);
        let b = back.encode();
        assert!(u32::from_le_bytes(b[..4].try_into().unwrap()) < 28);
        assert_eq!(ClusterMap::decode(&b).unwrap(), back);
        // A map that says what no build writes is refused: both
        // fabrics on a network, a transport without TCP, a level
        // InfiniBand doesn't have, a level on a network that lists
        // `tcp` alone, and `ib` become `roce`, whose record is a byte
        // longer. Two bytes a network, by name: `fast`, `ib`, `mgmt`.
        let mut b = m.encode();
        let n = b.len();
        for (at, value) in [(n - 4, 7), (n - 2, 2), (n - 3, 16), (n - 1, 1), (n - 4, 3)] {
            let was = std::mem::replace(&mut b[at], value);
            assert!(ClusterMap::decode(&b).is_err(), "byte {at} as {value}");
            b[at] = was;
        }
    }

    /// A network that lists `roce` (13-protocol.md §13.2): its sessions
    /// may move to RoCE queue pairs, the addresses in its subnet and
    /// its endpoints'; it travels in format 28 as one that lists `ib`
    /// does, and goes back with its transports.
    #[test]
    fn a_network_that_lists_roce_moves_its_sessions_there() {
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        let file = format!("{FILE}network eth both transports roce,tcp subnet 198.51.100.0/24\n");
        let m = parse_cluster(&file).unwrap();
        let eth = &m.networks["eth"];
        assert_eq!(eth.transports, Transports::TCP_ROCE);
        assert!(eth.transports.roce() && !eth.transports.ib());
        assert_eq!((eth.transports.names(), eth.service_level), ("tcp,roce", 0));
        let roce = Some(Rdma::Roce {
            dscp: 0,
            priority: 0,
            subnet: Some((ip("198.51.100.0"), 24)),
        });
        assert_eq!(m.rdma(ip("198.51.100.7")), roce);
        assert_eq!(m.rdma(ip("::ffff:198.51.100.7")), roce);
        assert_eq!(m.rdma(ip("192.0.2.10")), None);
        assert_eq!(m.rdma(ip("203.0.113.10")), None);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 28);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        let mut back = m.clone();
        let tcp = NetworkDef {
            transports: Transports::TCP,
            ..eth.clone()
        };
        assert!(back.set_network("eth", Some(tcp)).unwrap());
        assert_eq!(back.rdma(ip("198.51.100.7")), None);
        let b = back.encode();
        assert!(u32::from_le_bytes(b[..4].try_into().unwrap()) < 28);
        assert_eq!(ClusterMap::decode(&b).unwrap(), back);
    }

    /// A RoCE network's traffic class (D31): the DSCP value and the PFC
    /// priority its sessions' queue pairs send with come from the
    /// cluster file and `SetNetwork`, are what the map says of its
    /// addresses, travel in format 28 after its transports, and go when
    /// it stops listing `roce`. Values a packet can't carry, and either
    /// on a network that doesn't list `roce`, are refused.
    #[test]
    fn a_roce_networks_dscp_and_pfc_priority_are_its_sessions_class() {
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        let file = format!(
            "{FILE}network eth both transports tcp,roce dscp 26 pfc-priority 3 subnet 198.51.100.0/24\n"
        );
        let m = parse_cluster(&file).unwrap();
        let eth = &m.networks["eth"];
        assert_eq!((eth.dscp, eth.priority, eth.service_level), (26, 3, 0));
        let class = |dscp, priority| {
            Some(Rdma::Roce {
                dscp,
                priority,
                subnet: Some((ip("198.51.100.0"), 24)),
            })
        };
        assert_eq!(m.rdma(ip("198.51.100.7")), class(26, 3));
        assert_eq!(m.rdma(ip("192.0.2.10")), None);
        // Format 28: `eth` is the first network by name, before `ib`
        // and `mgmt` of two bytes each: its transports, its priority,
        // its DSCP value.
        let mut b = m.encode();
        let n = b.len();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 28);
        assert_eq!(b[n - 7..n - 4], [Transports::TCP_ROCE.0, 3, 26]);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        for (at, value) in [(n - 6, 8), (n - 5, 64)] {
            let was = std::mem::replace(&mut b[at], value);
            assert!(ClusterMap::decode(&b).is_err(), "byte {at} as {value}");
            b[at] = was;
        }
        // Another class is another say; `tcp` alone again has none.
        let mut other = m.clone();
        let cs1 = eth.clone().in_class(8, 1).unwrap();
        assert!(other.set_network("eth", Some(cs1)).unwrap());
        assert_eq!(other.rdma(ip("198.51.100.7")), class(8, 1));
        assert_eq!(ClusterMap::decode(&other.encode()).unwrap(), other);
        let tcp = eth.clone().carried_by("tcp", 0).unwrap();
        assert_eq!((tcp.dscp, tcp.priority), (0, 0));
        assert!(other.set_network("eth", Some(tcp)).unwrap());
        assert!(u32::from_le_bytes(other.encode()[..4].try_into().unwrap()) < 28);
        // What is refused.
        let net = |t: &str| {
            NetworkDef::parse("data", false, "subnet 192.0.2.0/24")
                .unwrap()
                .carried_by(t, 0)
                .unwrap()
        };
        assert!(net("tcp,roce").in_class(63, 7).is_ok());
        assert!(net("tcp,roce").in_class(0, 5).is_ok());
        assert_eq!(net("tcp").in_class(0, 0).unwrap(), net("tcp"));
        let bad = |t: &str, dscp, priority| net(t).in_class(dscp, priority).unwrap_err();
        assert!(bad("tcp,roce", 64, 0).contains("0 to 63"));
        assert!(bad("tcp,roce", 0, 8).contains("0 to 7"));
        assert!(bad("tcp,ib", 26, 0).contains("list roce"));
        assert!(bad("tcp", 0, 3).contains("list roce"));
        let file = |extra: &str| parse_cluster(&format!("{FILE}{extra}\n")).unwrap_err();
        assert!(file("network x data dscp 26 subnet 192.0.2.0/24").contains("list roce"));
        assert!(
            file("network x data transports tcp,ib pfc-priority 3 subnet 192.0.2.0/24")
                .contains("list roce")
        );
        assert!(
            file("network x data transports tcp,roce dscp 99999999999 subnet 192.0.2.0/24")
                .contains("bad DSCP")
        );
        assert!(
            file("network x data transports tcp,roce pfc-priority 99999999999 subnet 192.0.2.0/24")
                .contains("bad PFC priority")
        );
    }

    #[test]
    fn a_networks_transports_and_service_level_are_checked() {
        let net = |kind: &str| NetworkDef::parse(kind, false, "subnet 192.0.2.0/24").unwrap();
        assert_eq!(net("data").carried_by("tcp", 0).unwrap(), net("data"));
        assert!(net("both").carried_by("tcp,ib", 15).is_ok());
        let bad = |kind: &str, t: &str, level| net(kind).carried_by(t, level).unwrap_err();
        assert!(bad("data", "ib", 0).contains("list tcp"));
        assert!(net("data").carried_by("roce,tcp", 0).is_ok());
        assert!(bad("data", "tcp,ib,roce", 0).contains("not both"));
        assert!(bad("data", "roce", 0).contains("list tcp"));
        assert!(bad("data", "tcp,roce", 1).contains("list ib"));
        assert!(bad("data", "tcp,udp", 0).contains("not \"udp\""));
        assert!(bad("data", "", 0).contains("tcp, roce and ib"));
        assert!(bad("control", "tcp,ib", 0).contains("control network"));
        assert!(bad("control", "tcp,roce", 0).contains("control network"));
        let by_prefix = NetworkDef::parse("data", false, "ib fe80:0000:0000:0000").unwrap();
        assert!(by_prefix.clone().carried_by("tcp,ib", 0).is_ok());
        let e = by_prefix.carried_by("tcp,roce", 0).unwrap_err();
        assert!(e.contains("matched by a subnet"), "{e}");
        assert!(bad("data", "tcp,ib", 16).contains("0 to 15"));
        assert!(bad("data", "tcp", 1).contains("list ib"));
        let file = |extra: &str| parse_cluster(&format!("{FILE}{extra}\n")).unwrap_err();
        assert!(file("network x data transports ib subnet 192.0.2.0/24").contains("list tcp"));
        assert!(file("network x data service-level 2 subnet 192.0.2.0/24").contains("list ib"));
        assert!(
            file("network x data transports tcp,ib service-level 99999999999 subnet 192.0.2.0/24")
                .contains("bad service level")
        );
    }

    #[test]
    fn cluster_file_networks_are_checked() {
        let bad = |extra: &str| parse_cluster(&format!("{FILE}{extra}\n")).unwrap_err();
        assert!(bad("network x wan subnet 192.0.2.0/24").contains("control, data or both"));
        assert!(bad("network x data subnet 192.0.2.0/33").contains("length"));
        assert!(bad("network x data ib fe80::").contains("subnet CIDR or ib PREFIX"));
        assert!(bad("network ib data subnet 192.0.2.0/24").contains("twice"));
        assert!(bad("endpoint 5 ib 192.0.2.1:1").contains("no such device"));
        assert!(bad("endpoint 0 eth 192.0.2.1:1").contains("no such network"));
        assert!(bad("endpoint 0 ib 192.0.2.10:9100").contains("twice"));
    }

    /// A cluster file's new networks and endpoints reach a running map
    /// without moving data; a removed device's endpoints go with it.
    #[test]
    fn merged_and_removed_endpoints() {
        let seed = parse_cluster(FILE).unwrap();
        let mut m = seed.clone();
        m.networks.clear();
        m.endpoints.clear();
        let pgs = m.pgs.clone();
        assert!(m.merge_new(&seed));
        assert_eq!(m.endpoints, seed.endpoints);
        assert_eq!(m.pgs, pgs);
        assert!(!m.merge_new(&seed));
        // Set through the API (D215): replaced, checked, the epoch moving
        // only on a change.
        let a: SocketAddr = "192.0.2.20:9100".parse().unwrap();
        let e = m.epoch;
        assert!(m.set_endpoints(0, vec![("ib".into(), a)]).unwrap());
        assert_eq!(
            (m.endpoints[&0].clone(), m.epoch),
            (vec![("ib".into(), a)], e + 1)
        );
        assert!(!m.set_endpoints(0, vec![("ib".into(), a)]).unwrap());
        assert_eq!(m.epoch, e + 1);
        assert!(
            m.set_endpoints(9, vec![])
                .unwrap_err()
                .contains("no device")
        );
        assert!(
            m.set_endpoints(0, vec![("eth".into(), a)])
                .unwrap_err()
                .contains("no network")
        );
        assert!(
            m.set_endpoints(0, vec![("mgmt".into(), a)])
                .unwrap_err()
                .contains("no data")
        );
        let any: SocketAddr = "0.0.0.0:9100".parse().unwrap();
        assert!(m.set_endpoints(0, vec![("ib".into(), any)]).is_err());
        assert!(
            m.set_endpoints(0, vec![("ib".into(), a), ("ib".into(), a)])
                .unwrap_err()
                .contains("twice")
        );
        assert!(m.set_endpoints(0, vec![]).unwrap());
        assert!(!m.endpoints.contains_key(&0));
        m.remove_device(1).unwrap();
        assert!(!m.endpoints.contains_key(&1));
    }

    /// D186, #394: a cluster file written before a removal still lists the
    /// removed device, and the node that left with its last one; merging
    /// it when a member takes the lead brings neither back. A device new
    /// to the file still comes in.
    #[test]
    fn a_cluster_file_doesnt_bring_back_what_was_removed() {
        let seed = parse_cluster(FILE).unwrap();
        let mut m = seed.clone();
        assert_eq!(m.remove_device(1), Some(false), "node 0 keeps device 0");
        assert_eq!(m.remove_device(1000), Some(true), "node 1's last device");
        let (devices, nodes) = (m.devices.clone(), m.nodes.clone());
        assert!(!m.merge_new(&seed));
        assert_eq!((&m.devices, &m.nodes), (&devices, &nodes));
        assert!(!m.endpoints.contains_key(&1));
        let mut more = seed.clone();
        let id = more.add_device(0, "203.0.113.10:9102".parse().unwrap(), "nvme");
        assert_eq!(id, Some(2));
        assert!(m.merge_new(&more));
        assert!(m.devices.contains_key(&2) && !m.devices.contains_key(&1));
        assert!(!m.nodes.contains_key(&1));
    }
}

#[cfg(test)]
mod join_tests {
    /// A pool made before any host joined starts serving once hosts do:
    /// its PGs had no copy anywhere, so nothing is waited for.
    #[test]
    fn pools_made_before_any_host_place_their_pgs_when_hosts_join() {
        let mut m =
            super::parse_cluster("cluster 1\npool 1 v replicated size 2 min 1 pgs 8\n").unwrap();
        assert!(m.pgs.values().all(|pg| pg.acting.is_empty()));
        for n in 0..2u32 {
            let a: std::net::SocketAddr = format!("127.0.0.1:{}", 9000 + n).parse().unwrap();
            m.add_node(n, &[a], 0);
        }
        m.recompute();
        for (k, pg) in &m.pgs {
            assert!(!pg.acting.is_empty(), "{k:?}");
            assert_eq!(pg.acting, pg.up, "{k:?}: nothing to backfill");
        }
        // A PG whose copies are all down still waits for them.
        let before = m.pgs[&(1, 0)].acting.clone();
        for n in m.nodes.values_mut() {
            n.up = false;
        }
        m.recompute();
        assert_eq!(m.pgs[&(1, 0)].acting, before);
    }
}

#[cfg(test)]
mod parse_tests {
    #[test]
    fn cluster_file() {
        let m = super::parse_cluster(
            "cluster 7\n# x\nnode 0 rack 0 127.0.0.1:9100 127.0.0.1:9101\nnode 1 rack 1 127.0.0.1:9200\nnode 2 rack 1 127.0.0.1:9300\n\
             pool 1 vol replicated size 3 min 2 pgs 64 chunk 1048576 domain host\npool 2 cold ec2+1 pgs 32\n",
        )
        .unwrap();
        assert_eq!(m.cluster_id, 7);
        // Without a `data-tls` line a cluster starts `off` (D380).
        assert_eq!(m.data_tls, super::DataTls::Off);
        let allow = super::parse_cluster("cluster 7\ndata-tls allow\nnode 0 rack 0 1.2.3.4:1\n");
        assert_eq!(allow.unwrap().data_tls, super::DataTls::Allow);
        assert!(super::parse_cluster("data-tls on\n").is_err());
        assert_eq!(m.devices.len(), 4);
        assert_eq!(m.pools[&1].chunk_size, 1 << 20);
        assert_eq!(m.pools[&2].size, 3);
        assert!(super::parse_cluster("pool 1 v replicated pgs 3").is_err());
        assert!(super::parse_cluster("node x rack 0 1.2.3.4:1").is_err());
        // `.meta` is added, sized to the cluster; pool 0 is reserved.
        assert_eq!(m.pools[&super::META_POOL].size, 3);
        assert_eq!(m.pools[&super::META_POOL].name, ".meta");
        assert!(super::parse_cluster("pool 0 x replicated pgs 8").is_err());
        let one = super::parse_cluster("node 0 rack 0 1.2.3.4:1\n").unwrap();
        assert_eq!(
            (
                one.pools[&super::META_POOL].size,
                one.pools[&super::META_POOL].min_size
            ),
            (1, 1)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            added: BTreeSet::new(),
            removed: BTreeSet::new(),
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

    /// D178, D179: a reported kind becomes a device's class unless an
    /// operator set it; a class holds one kind, and a class named after a
    /// kind only that kind; kinds and set classes need format 5, written
    /// only once there is one.
    #[test]
    fn kinds_become_classes_unless_an_operator_set_one() {
        let mut m = map();
        assert_eq!(m.encode()[..4], 1u32.to_le_bytes(), "no kinds: format 1");
        assert!(m.set_kind(0, DeviceKind::Nvme));
        assert!(m.set_kind(1, DeviceKind::File));
        assert!(
            !m.set_kind(1, DeviceKind::File),
            "reported again: no change"
        );
        assert_eq!(
            (m.devices[&0].class.as_str(), m.devices[&1].class.as_str()),
            ("nvme", "file")
        );
        assert_eq!(m.encode()[..4], 5u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        // Not before the kind is known; not a class of another kind.
        assert!(
            m.set_class(1000, Some("fast"))
                .unwrap_err()
                .contains("hasn't reported")
        );
        assert!(
            m.set_class(1, Some("nvme"))
                .unwrap_err()
                .contains("class nvme is for nvme")
        );
        assert_eq!(m.set_class(0, Some("fast")), Ok(true));
        assert!(m.fixed_classes.contains(&0));
        assert!(
            m.set_class(1, Some("fast"))
                .unwrap_err()
                .contains("holds nvme devices")
        );
        // An operator's class stays when the kind is reported again.
        assert!(!m.set_kind(0, DeviceKind::Nvme));
        assert_eq!(m.devices[&0].class, "fast");
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        // Back to its kind.
        assert_eq!(m.set_class(0, None), Ok(true));
        assert_eq!(m.devices[&0].class, "nvme");
        assert!(m.fixed_classes.is_empty());
        assert_eq!(m.set_class(0, None), Ok(false));
        // A file may share a label with another file.
        assert_eq!(m.set_class(1, Some("scratch")), Ok(true));
        assert!(m.set_kind(1001, DeviceKind::File));
        assert_eq!(m.set_class(1001, Some("scratch")), Ok(true));
    }

    /// D164: a pool's class set: one class in the field formats before 6
    /// read, more in format 6, written only then; the cluster file takes
    /// `class a,b`.
    #[test]
    fn class_sets_round_trip_and_need_format_6_only_when_several() {
        let mut m = parse_cluster(
            "node 0 rack 0 127.0.0.1:1\npool 1 vol replicated size 1 min 1 pgs 8 class nvme,ssd\n\
             pool 2 one replicated size 1 min 1 pgs 8 class nvme\n",
        )
        .unwrap();
        assert_eq!(m.pools[&1].classes, ["nvme", "ssd"]);
        assert_eq!(m.encode()[..4], 6u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        m.pools.get_mut(&1).unwrap().classes.truncate(1);
        assert_eq!(m.encode()[..4], 1u32.to_le_bytes(), "one class: as before");
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
    }

    /// D181: a deleted pool leaves the map with its PGs; its id is kept,
    /// in format 8 only once there is one, and never given again.
    #[test]
    fn a_deleted_pools_id_is_kept_and_not_given_again() {
        let mut m = map();
        assert_ne!(m.encode()[..4], 8u32.to_le_bytes());
        let top = *m.pools.keys().next_back().unwrap();
        let epoch = m.epoch;
        assert!(m.delete_pool(top));
        assert!(!m.delete_pool(top), "only once");
        assert!(m.epoch > epoch);
        assert!(!m.pools.contains_key(&top) && !m.pgs.keys().any(|(p, _)| *p == top));
        assert_eq!(m.next_pool_id(), top + 1);
        assert_eq!(m.encode()[..4], 8u32.to_le_bytes());
        let back = ClusterMap::decode(&m.encode()).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.next_pool_id(), top + 1);
    }

    /// D187: a split marks PGs, then flips each: its sibling joins the
    /// map on the PG's devices, keys go to it by the doubled count, others
    /// stay with their parent; the last flip doubles the count, and the
    /// placement count stays, so nothing moves. Format 10 while it runs.
    #[test]
    fn a_split_flips_pg_by_pg_then_doubles_the_count() {
        let mut m = map();
        let n = m.pools[&1].pg_count;
        assert!(!m.mark_split(1, 0), "not splitting");
        m.start_split(1).unwrap();
        assert!(m.start_split(1).is_err());
        assert_eq!(m.encode()[..4], 10u32.to_le_bytes());
        let before = m.clone();
        let names: Vec<Vec<u8>> = (0..500u32).map(|i| i.to_be_bytes().to_vec()).collect();
        let routed = |m: &ClusterMap| -> Vec<u32> {
            names.iter().map(|k| m.pools[&1].pg_of_key(3, k)).collect()
        };
        assert_eq!(routed(&m), routed(&before));
        assert!(m.mark_split(1, 5) && !m.mark_split(1, 5));
        assert!(m.pgs[&(1, 5)].epoch > before.pgs[&(1, 5)].epoch);
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        assert_eq!(routed(&m), routed(&before), "marked, not flipped");
        assert!(!m.flip_split(1, 6), "not marked");
        assert!(m.flip_split(1, 5));
        let (pg, sib) = (&m.pgs[&(1, 5)], &m.pgs[&(1, 5 + n)]);
        assert_eq!((pg.up.clone(), pg.epoch), (sib.up.clone(), sib.epoch));
        assert!(m.pools[&1].pgs().any(|p| p == 5 + n));
        for (k, (now, was)) in names
            .iter()
            .zip(routed(&m).into_iter().zip(routed(&before)))
        {
            let full = hyperstor_placement::key_pg(3, k, n * 2);
            if was == 5 {
                assert_eq!(now, full, "PG 5 flipped: by the doubled count");
            } else {
                assert_eq!(now, was, "the others by their parent");
            }
        }
        m.recompute();
        assert_eq!(
            m.pgs[&(1, 5 + n)].up,
            m.pgs[&(1, 5)].up,
            "placed with its parent"
        );
        for pg in 0..n {
            if pg != 5 {
                assert!(m.mark_split(1, pg) && m.flip_split(1, pg));
            }
        }
        let p = &m.pools[&1];
        assert_eq!(
            (p.pg_count, p.placement, p.split.is_none()),
            (n * 2, n, true)
        );
        m.recompute();
        for pg in 0..n {
            assert_eq!(m.pgs[&(1, pg + n)].up, m.pgs[&(1, pg)].up);
        }
        assert_eq!(
            m.encode()[..4],
            10u32.to_le_bytes(),
            "placement count below"
        );
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        let full: Vec<u32> = names
            .iter()
            .map(|k| hyperstor_placement::key_pg(3, k, n * 2))
            .collect();
        assert_eq!(routed(&m), full);
    }

    /// D173: after a split, a PG at or past the placement count is placed
    /// as its parent; raising the count by k places k more on their own
    /// and moves no other PG.
    #[test]
    fn raising_the_placement_count_moves_only_the_pgs_it_passes() {
        let mut m = ClusterMap::new(7);
        for n in 0..8 {
            let a: SocketAddr = format!("127.0.0.1:{}", 7000 + n).parse().unwrap();
            m.add_node(n, &[a], 0);
        }
        m.add_pool(replicated_pool(1, "rbd", 3, 16));
        m.recompute();
        m.start_split(1).unwrap();
        for pg in 0..16 {
            assert!(m.mark_split(1, pg) && m.flip_split(1, pg));
        }
        m.recompute();
        assert!(m.start_split(1).unwrap_err().contains("still moving"));
        let up = |m: &ClusterMap| -> Vec<Vec<u32>> {
            (0..32).map(|pg| m.pgs[&(1, pg)].up.clone()).collect()
        };
        let before = up(&m);
        for pg in 16..32 {
            assert_eq!(before[pg], before[pg - 16], "on its parent's devices");
        }
        m.pools.get_mut(&1).unwrap().placement = 20;
        m.recompute();
        let after = up(&m);
        let moved: Vec<usize> = (0..32).filter(|&pg| after[pg] != before[pg]).collect();
        assert!(moved.iter().all(|pg| (16..20).contains(pg)), "{moved:?}");
        assert!(!moved.is_empty(), "eight hosts: some move");
        m.pools.get_mut(&1).unwrap().placement = 32;
        m.recompute();
        assert_ne!(
            m.encode()[..4],
            10u32.to_le_bytes(),
            "all placed: format 10 no more"
        );
    }

    /// D188: a cache PG's generation moves when a member joins it without
    /// the data (a device out), not when it is split or flipped, and a new
    /// PG takes its parent's; a cache PG the placement count moves keeps
    /// its old member while the new one is backfilled. Format 11.
    #[test]
    fn cache_generations_move_only_when_a_member_starts_empty() {
        let mut m = ClusterMap::new(7);
        for n in 0..8 {
            let a: SocketAddr = format!("127.0.0.1:{}", 7000 + n).parse().unwrap();
            m.add_node(n, &[a], 0);
        }
        let mut cache = replicated_pool(3, "kv", 1, 16);
        cache.kind = PoolKind::Cache;
        cache.min_size = 1;
        m.add_pool(cache);
        m.recompute();
        assert!(m.cache_gens.is_empty());
        // A device out: its cache PGs start empty elsewhere.
        let (k, d) = m
            .pgs
            .iter()
            .find(|(k, _)| k.0 == 3)
            .map(|(k, i)| (*k, i.acting[0]))
            .unwrap();
        m.set_in(d, false);
        m.recompute();
        assert_eq!(m.cache_gen(k.0, k.1), 1);
        assert_eq!(m.encode()[..4], 11u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        m.set_in(d, true);
        m.recompute();
        let gens = m.cache_gens.clone();
        // A split: marking and flipping move no generation; the new PGs
        // take their parents'.
        m.start_split(3).unwrap();
        for pg in 0..16 {
            assert!(m.mark_split(3, pg) && m.flip_split(3, pg));
        }
        for pg in 0..16 {
            assert_eq!(m.cache_gen(3, pg + 16), m.cache_gen(3, pg));
            assert_eq!(gens.get(&(3, pg)).copied().unwrap_or(0), m.cache_gen(3, pg));
        }
        // The placement count rising: the moved PGs keep their member and
        // backfill the new one; no generation moves.
        let before = m.clone();
        m.pools.get_mut(&3).unwrap().placement = 24;
        m.keep_acting.extend((16..24).map(|pg| (3, pg)));
        m.recompute();
        assert!(m.keep_acting.is_empty());
        let mut filling = 0;
        for pg in 16..24 {
            let (was, now) = (&before.pgs[&(3, pg)], &m.pgs[&(3, pg)]);
            if now.up != was.up {
                assert_eq!(now.acting, was.acting, "PG {pg} keeps its copy");
                filling += 1;
            }
            assert_eq!(m.cache_gen(3, pg), before.cache_gen(3, pg));
        }
        assert!(filling > 0);
        // Filled: the new member joins; still no generation moves.
        for pg in 16..24 {
            let i = m.pgs[&(3, pg)].clone();
            for d in i.backfilling().collect::<Vec<_>>() {
                assert!(m.backfill_done(3, pg, m.pgs[&(3, pg)].epoch, d));
            }
            assert_eq!(m.pgs[&(3, pg)].acting, m.pgs[&(3, pg)].up);
            assert_eq!(m.cache_gen(3, pg), before.cache_gen(3, pg));
        }
        // A recompute after leaves them be.
        let settled = m.clone();
        m.recompute();
        assert_eq!(m.cache_gens, settled.cache_gens);
    }

    /// A PG whose acting set holds `up`'s devices in another order takes
    /// `up`'s: nothing is left to backfill, which is what would otherwise
    /// make them equal, and a removal or drain waiting for `acting` = `up`
    /// would wait for ever.
    #[test]
    fn acting_takes_ups_order_when_it_holds_the_same_copies() {
        let mut m = map();
        let k = *m.pgs.keys().find(|k| k.0 == 1).unwrap();
        let pg = m.pgs.get_mut(&k).unwrap();
        pg.acting.rotate_left(1);
        assert_ne!(pg.acting, pg.up);
        m.recompute();
        let pg = &m.pgs[&k];
        assert_eq!(pg.acting, pg.up);
    }

    /// D189: a cache pool waiting for a down node keeps its PGs there,
    /// with their data and generations; a write's release moves one PG
    /// at once, empty; the node back, nothing else moves; a grace that
    /// passes with the node down moves them all. Format 13 while waiting.
    #[test]
    fn a_cache_pool_waits_for_a_down_node_within_its_grace() {
        let mut m = ClusterMap::new(7);
        for n in 0..8 {
            let a: SocketAddr = format!("127.0.0.1:{}", 7000 + n).parse().unwrap();
            m.add_node(n, &[a], 0);
        }
        let mut cache = replicated_pool(3, "kv", 1, 32);
        cache.kind = PoolKind::Cache;
        cache.min_size = 1;
        m.add_pool(cache);
        m.recompute();
        assert_ne!(m.encode()[..4], 13u32.to_le_bytes(), "the default grace");
        let node = m.devices[&m.pgs[&(3, 0)].acting[0]].node;
        let on_node: Vec<u32> = (0..32)
            .filter(|pg| m.devices[&m.pgs[&(3, *pg)].acting[0]].node == node)
            .collect();
        assert!(on_node.len() > 1, "{on_node:?}");
        let before = m.clone();
        m.nodes.get_mut(&node).unwrap().up = false;
        assert!(m.set_cache_held([(3, node)].into()));
        assert!(!m.set_cache_held([(3, node)].into()), "unchanged");
        m.recompute();
        for pg in 0..32 {
            assert_eq!(
                m.pgs[&(3, pg)].acting,
                before.pgs[&(3, pg)].acting,
                "PG {pg}"
            );
            assert_eq!(m.cache_waiting(3, pg), on_node.contains(&pg), "PG {pg}");
        }
        assert!(m.cache_gens.is_empty(), "nothing joined empty");
        assert_eq!(m.encode()[..4], 13u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        // A write to one PG ends its wait: it moves now, empty.
        let w = on_node[0];
        assert!(!m.release_cache_pg(3, on_node.iter().max().unwrap() + 100));
        assert!(m.release_cache_pg(3, w));
        assert!(!m.release_cache_pg(3, w), "once");
        assert!(m.live(m.pgs[&(3, w)].acting[0]) && !m.cache_waiting(3, w));
        assert_eq!(m.cache_gen(3, w), 1);
        for &pg in &on_node[1..] {
            assert!(m.cache_waiting(3, pg) && m.cache_gen(3, pg) == 0);
        }
        // The node back: the waiting PGs never moved; the released one
        // returns, empty again.
        let mut back = m.clone();
        back.nodes.get_mut(&node).unwrap().up = true;
        assert!(back.set_cache_held(BTreeSet::new()));
        assert!(back.cache_released.is_empty());
        back.recompute();
        for pg in 0..32 {
            assert_eq!(back.pgs[&(3, pg)].acting, before.pgs[&(3, pg)].acting);
            assert_eq!(
                back.cache_gen(3, pg),
                if pg == w { 2 } else { 0 },
                "PG {pg}"
            );
        }
        assert_ne!(back.encode()[..4], 13u32.to_le_bytes());
        // The grace passed, the node still down: the rest move, empty.
        assert!(m.set_cache_held(BTreeSet::new()));
        m.recompute();
        for &pg in &on_node {
            assert!(m.live(m.pgs[&(3, pg)].acting[0]), "PG {pg}");
            assert!(m.cache_gen(3, pg) >= 1, "PG {pg}");
        }
        // Two copies: a PG with a live one doesn't wait, and moves as
        // before; one with both on held nodes waits.
        let mut two = ClusterMap::new(7);
        for n in 0..8 {
            let a: SocketAddr = format!("127.0.0.1:{}", 7000 + n).parse().unwrap();
            two.add_node(n, &[a], 0);
        }
        let mut cache = replicated_pool(4, "kv2", 2, 32);
        cache.kind = PoolKind::Cache;
        cache.min_size = 1;
        two.add_pool(cache);
        two.recompute();
        let nodes_of = |m: &ClusterMap, pg: u32| -> Vec<u32> {
            m.pgs[&(4, pg)]
                .acting
                .iter()
                .map(|d| m.devices[d].node)
                .collect()
        };
        let (a, b) = (nodes_of(&two, 0)[0], nodes_of(&two, 0)[1]);
        two.nodes.get_mut(&a).unwrap().up = false;
        assert!(two.set_cache_held([(4, a)].into()));
        two.recompute();
        for pg in 0..32 {
            let i = &two.pgs[&(4, pg)];
            assert!(
                i.acting.iter().all(|d| two.live(*d)),
                "PG {pg}: a live copy serves"
            );
            assert!(!two.cache_waiting(4, pg));
        }
        two.nodes.get_mut(&b).unwrap().up = false;
        assert!(two.set_cache_held([(4, a), (4, b)].into()));
        two.recompute();
        assert!(two.cache_waiting(4, 0), "both copies down: it waits");
        // A grace of 0 moves at once, as before D189; format 13 keeps it.
        m.pools.get_mut(&3).unwrap().cache_grace = 0;
        assert_eq!(m.encode()[..4], 13u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
    }

    /// D224: scrub settings ride in the map in format 16, only once a
    /// pool's differ from the defaults, so nodes from before read it.
    #[test]
    fn scrub_settings_ride_in_the_map() {
        let mut m = map();
        assert!(m.encode()[..4] < 16u32.to_le_bytes()[..]);
        let p = *m.pools.keys().next().unwrap();
        m.pools.get_mut(&p).unwrap().scrub = ScrubSettings {
            hours: 6,
            deep_every: 3,
            hole_repair: false,
            deep_rate_mib: 128,
        };
        assert_eq!(m.encode()[..4], 16u32.to_le_bytes());
        let back = ClusterMap::decode(&m.encode()).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.pools[&p].scrub.hours, 6);
    }

    /// D226: what checks less than the defaults, and what a change weakens.
    #[test]
    fn weakening_scrub_is_named() {
        let d = ScrubSettings::default();
        assert!(d.check().is_ok());
        assert!(d.weakened().is_empty());
        let off = ScrubSettings { hours: 0, ..d };
        assert_eq!(off.weakened(), ["scrub is off"]);
        assert_eq!(d.weakens(&off), ["scrub is off"]);
        // Stronger, or weak but within the bounds: nothing to say.
        assert!(
            d.weakens(&ScrubSettings {
                hours: 6,
                deep_every: 1,
                ..d
            })
            .is_empty()
        );
        assert!(
            d.weakens(&ScrubSettings {
                hours: 168,
                deep_rate_mib: 32,
                ..d
            })
            .is_empty()
        );
        let report = ScrubSettings {
            hole_repair: false,
            ..d
        };
        assert_eq!(d.weakens(&report), ["holes only reported"]);
        // Already weak: the same weakness again isn't new, a weaker one is.
        let week2 = ScrubSettings { hours: 336, ..d };
        assert!(week2.weakens(&week2).is_empty());
        assert!(!week2.weakens(&ScrubSettings { hours: 720, ..d }).is_empty());
        assert!(week2.weakens(&d).is_empty());
        // Out of range.
        assert!(ScrubSettings { hours: 721, ..d }.check().is_err());
        assert!(ScrubSettings { deep_every: 0, ..d }.check().is_err());
        assert!(
            ScrubSettings {
                deep_rate_mib: 4,
                ..d
            }
            .check()
            .is_err()
        );
    }

    /// D186: a removed device leaves the map, its node with its last
    /// device; both ids are kept, in format 9 only once there is one, and
    /// never given again.
    #[test]
    fn removed_devices_and_nodes_keep_their_ids() {
        let mut m = map();
        assert_ne!(m.encode()[..4], 9u32.to_le_bytes());
        let node = *m.nodes.keys().next_back().unwrap();
        let mut ids: Vec<u32> = m
            .devices
            .values()
            .filter(|d| d.node == node)
            .map(|d| d.id)
            .collect();
        ids.sort();
        let top = *ids.last().unwrap();
        m.pools.get_mut(&1).unwrap().added.insert(top);
        let epoch = m.epoch;
        assert_eq!(m.remove_device(top), Some(ids.len() == 1));
        assert_eq!(m.remove_device(top), None, "only once");
        assert!(m.epoch > epoch && !m.pools[&1].added.contains(&top));
        assert!(m.pgs.values().all(|p| !p.up.contains(&top)));
        assert_eq!(m.encode()[..4], 9u32.to_le_bytes());
        let a: SocketAddr = "127.0.0.1:1".parse().unwrap();
        assert_eq!(m.add_device(node, a, "nvme"), Some(top + 1), "not again");
        assert_eq!(m.remove_device(top + 1), Some(false));
        for &d in &ids[..ids.len() - 1] {
            assert!(m.remove_device(d).is_some());
        }
        assert!(!m.nodes.contains_key(&node) && m.removed_nodes.contains(&node));
        assert_eq!(m.next_node_id(), node + 1);
        let back = ClusterMap::decode(&m.encode()).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.next_node_id(), node + 1);
    }

    /// D27, D182: fullness ratios other than the defaults are kept in
    /// format 12, and only then.
    #[test]
    fn full_ratios_round_trip_in_format_12_only_when_set() {
        let mut m = map();
        assert_ne!(
            m.encode()[..4],
            12u32.to_le_bytes(),
            "defaults: older format"
        );
        assert_eq!(m.full_ratios.check(), Ok(()));
        m.full_ratios = FullRatios {
            nearfull: 600,
            backfillfull: 700,
            full: 805,
        };
        assert_eq!(m.encode()[..4], 12u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        m.full_ratios = FullRatios::default();
        m.backfillfull.insert(2);
        assert_eq!(
            m.encode()[..4],
            12u32.to_le_bytes(),
            "a device past backfillfull"
        );
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        m.full_ratios.full = 805;
        assert_eq!(
            m.full_ratios.to_string(),
            "nearfull 85.0% backfillfull 90.0% full 80.5%"
        );
        assert_eq!(FullRatios::limit(1000, 805), 805);
        for (n, b, f) in [
            (499, 700, 800),
            (700, 700, 800),
            (600, 900, 800),
            (600, 700, 991),
        ] {
            let r = FullRatios {
                nearfull: n,
                backfillfull: b,
                full: f,
            };
            assert!(r.check().is_err(), "{r}");
        }
    }

    /// D180: a pool's devices added and removed are kept in format 7,
    /// written only while one pool has some; placement follows them.
    #[test]
    fn devices_added_and_removed_change_placement_and_need_format_7() {
        let mut m = map();
        m.pools.get_mut(&1).unwrap().classes = vec!["fast".into()];
        for d in [0, 1000, 2000] {
            m.devices.get_mut(&d).unwrap().class = "fast".into();
        }
        m.recompute();
        assert_ne!(m.encode()[..4], 7u32.to_le_bytes());
        let uses =
            |m: &ClusterMap, d: u32| m.pgs.iter().any(|(k, p)| k.0 == 1 && p.up.contains(&d));
        assert!(!uses(&m, 3000) && uses(&m, 0));
        let p = m.pools.get_mut(&1).unwrap();
        p.added.insert(3000);
        p.removed.insert(0);
        m.recompute();
        assert!(uses(&m, 3000) && !uses(&m, 0));
        assert_eq!(m.encode()[..4], 7u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
    }

    #[test]
    fn device_ids_are_named_or_positional() {
        assert_eq!(
            split_device_id("1002@127.0.0.1:1"),
            Ok((Some(1002), "127.0.0.1:1"))
        );
        assert_eq!(split_device_id("127.0.0.1:1"), Ok((None, "127.0.0.1:1")));
        assert!(split_device_id("x@127.0.0.1:1").is_err());
        assert_eq!(device_ids(1, &[None, None]), Ok(vec![1000, 1001]));
        assert_eq!(device_ids(1, &[None, Some(1005)]), Ok(vec![1000, 1005]));
        assert!(
            device_ids(1, &[Some(2000)])
                .unwrap_err()
                .contains("isn't one of node 1's")
        );
        assert!(
            device_ids(1, &[None, Some(1000)])
                .unwrap_err()
                .contains("given twice")
        );
        // A cluster file with a gap: node 1's second device is 1002.
        let m = parse_cluster("node 1 rack 0 127.0.0.1:1 1002@127.0.0.1:2\n").unwrap();
        let d = &m.devices[&1002];
        assert_eq!((d.node, d.shard, d.addr.port()), (1, 1, 2));
        assert!(!m.devices.contains_key(&1001));
        assert!(parse_cluster("node 1 rack 0 3000@127.0.0.1:1\n").is_err());
        // The next device added takes the id after the node's highest.
        let mut m = m;
        assert_eq!(
            m.add_device(1, "127.0.0.1:3".parse().unwrap(), "nvme"),
            Some(1003)
        );
        assert_eq!(m.devices[&1003].shard, 2);
    }

    #[test]
    fn a_device_is_appended_to_its_node_at_weight_0() {
        let mut m = map();
        let addr: SocketAddr = "127.0.0.1:7002".parse().unwrap();
        assert_eq!(m.add_device(0, addr, "nvme"), Some(2));
        let d = &m.devices[&2];
        assert_eq!((d.node, d.shard, d.addr, d.weight), (0, 2, addr, 0.0));
        assert_eq!(m.nodes[&0].reactors, 3);
        m.recompute();
        assert!(
            m.pgs.values().all(|p| !p.up.contains(&2)),
            "nothing placed on it"
        );
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        assert_eq!(m.add_device(9, addr, "nvme"), None, "no node 9");
        // From a cluster file: a new device of a node already here.
        let mut seed = map();
        seed.add_device(1, "127.0.0.1:7012".parse().unwrap(), "nvme");
        seed.devices.get_mut(&1002).unwrap().weight = 1.0;
        assert!(m.merge_new(&seed));
        assert_eq!((m.devices[&1002].weight, m.nodes[&1].reactors), (0.0, 3));
        assert!(!m.merge_new(&seed), "nothing new the second time");
    }

    #[test]
    fn encode_round_trip_and_addresses() {
        let mut m = map();
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        // Format 1 without a blocklist, 2 with one.
        assert_eq!(m.encode()[..4], 1u32.to_le_bytes());
        let e = m.blocklist_add(77, 1000);
        assert_eq!((e, m.epoch), (m.epoch, e));
        assert_eq!(m.encode()[..4], 2u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        assert!(m.blocked(77) && !m.blocked(78));
        // Listed again: same epoch; a later expiry is a change.
        assert_eq!(m.blocklist_add(77, 1000), e);
        assert_eq!(m.epoch, e);
        assert_eq!(m.blocklist_add(77, 2000), e);
        assert_eq!(m.epoch, e + 1);
        assert!(!m.blocklist_prune(2000 - 1));
        assert!(m.blocklist_prune(2000));
        assert!(!m.blocked(77));
        assert_eq!(m.epoch, e + 2);
        // Format 3 with devices out by the interval, or failed.
        assert!(m.auto_out_node(1));
        assert!(!m.auto_out_node(1));
        assert!(m.fail_device(2000));
        assert_eq!(m.encode()[..4], 3u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        assert!(m.devices.values().filter(|d| d.node == 1).all(|d| !d.up_in));
        // A returning node comes back in; a failed device doesn't.
        assert!(m.auto_in_node(1));
        assert!(m.devices.values().filter(|d| d.node == 1).all(|d| d.up_in));
        assert!(!m.auto_in_node(2) && !m.devices[&2000].up_in);
        assert_eq!(m.set_in(2000, true), Some(true));
        assert!(m.failed.is_empty() && m.auto_out.is_empty());
        assert_eq!(m.encode()[..4], 1u32.to_le_bytes());
        // Format 4 with a weight an operator set (D158), alone or with
        // format 3's sets; back to 1 without.
        m.fixed_weights.insert(2001);
        assert_eq!(m.encode()[..4], 4u32.to_le_bytes());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        assert!(m.fail_device(2000));
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        assert_eq!(m.set_in(2000, true), Some(true));
        m.fixed_weights.clear();
        assert_eq!(m.encode()[..4], 1u32.to_le_bytes());
        assert_eq!(m.device_addr(2001).unwrap().port(), 7021);
        let pg = m.pg(1, 5).unwrap();
        assert_eq!(pg.acting.len(), 3);
        let hosts: std::collections::HashSet<u32> =
            pg.acting.iter().map(|d| m.devices[d].node).collect();
        assert_eq!(hosts.len(), 3, "copies on distinct nodes");
    }

    #[test]
    fn a_slow_member_leaves_one_pg_and_is_backfilled_back() {
        let mut m = map();
        let before = m.pg(1, 5).unwrap().clone();
        let (primary, slow) = (before.acting[0], before.acting[2]);
        assert!(
            !m.drop_member(1, 5, before.epoch, primary),
            "not the primary"
        );
        assert!(!m.drop_member(1, 5, before.epoch + 1, slow), "stale epoch");
        assert!(m.drop_member(1, 5, before.epoch, slow));
        let pg = m.pg(1, 5).unwrap().clone();
        assert_eq!(pg.epoch, m.epoch);
        assert!(!pg.acting.contains(&slow) && pg.up.contains(&slow));
        assert_eq!(pg.backfilling().collect::<Vec<_>>(), vec![slow]);
        // Never below min_size (2 of 3).
        assert!(!m.drop_member(1, 5, pg.epoch, pg.acting[1]));
        // Recomputing keeps it out of acting until its backfill is done.
        m.recompute();
        assert!(!m.pg(1, 5).unwrap().acting.contains(&slow));
        let e = m.pg(1, 5).unwrap().epoch;
        assert!(m.backfill_done(1, 5, e, slow));
        assert_eq!(m.pg(1, 5).unwrap().acting, before.acting);
    }

    #[test]
    fn a_pg_whose_copies_are_lost_is_promoted_to_a_live_member() {
        let mut m = map();
        let before = m.pg(1, 5).unwrap().clone();
        let node = |m: &ClusterMap, d: u32| m.devices[&d].node;
        let (a, b, c) = (before.acting[0], before.acting[1], before.acting[2]);
        // b and c drop out, so a alone takes writes; b comes back and is
        // being backfilled when a goes down too.
        for d in [b, c] {
            let n = node(&m, d);
            m.nodes.get_mut(&n).unwrap().up = false;
        }
        m.recompute();
        assert_eq!(m.pg(1, 5).unwrap().acting, vec![a]);
        let nb = node(&m, b);
        m.nodes.get_mut(&nb).unwrap().up = true;
        m.recompute();
        assert!(!m.copies_lost(1, 5), "a still serves");
        let e = m.pg(1, 5).unwrap().epoch;
        assert!(m.promote(1, 5, e, b).is_err(), "a is live");
        let na = node(&m, a);
        m.nodes.get_mut(&na).unwrap().up = false;
        m.recompute();
        // Every copy that has every write is down: the PG stays as it was.
        let pg = m.pg(1, 5).unwrap().clone();
        assert_eq!(pg.acting, vec![a]);
        assert!(m.copies_lost(1, 5));
        assert_eq!(m.promotable(1, 5), vec![b]);
        assert!(m.promote(1, 5, pg.epoch + 1, b).is_err(), "stale epoch");
        assert!(m.promote(1, 5, pg.epoch, c).is_err(), "c is down");
        assert!(m.promote(1, 5, pg.epoch, a).is_err(), "a is down");
        let others = m.epoch;
        m.promote(1, 5, pg.epoch, b).unwrap();
        let pg = m.pg(1, 5).unwrap().clone();
        assert_eq!(
            (pg.acting.clone(), pg.epoch, m.epoch),
            (vec![b], others + 1, others + 1)
        );
        assert!(!m.copies_lost(1, 5));
        // Recomputing keeps b, and a, back, is backfilled from it.
        m.nodes.get_mut(&na).unwrap().up = true;
        m.recompute();
        assert_eq!(m.pg(1, 5).unwrap().acting, vec![b]);
        assert!(m.pg(1, 5).unwrap().backfilling().any(|d| d == a));
    }

    /// D459: PGs a flapping node's copies would lead are led by another
    /// copy, theirs last; PGs it doesn't lead and erasure-coded PGs keep
    /// their order; a second pass changes nothing; a recompute once it is
    /// no longer flapping gives placement's primary back.
    #[test]
    fn pgs_are_led_away_from_flapping_nodes() {
        let mut m = map();
        let before = m.clone();
        let on = |m: &ClusterMap, d: u32| m.devices[&d].node == 1;
        let flapping: BTreeSet<u32> = [1].into_iter().collect();
        let n = m.lead_away_from(&flapping);
        assert!(n > 0);
        assert_eq!(m.epoch, before.epoch + 1);
        let mut led = 0;
        for (k, pg) in &m.pgs {
            let old = &before.pgs[k];
            if k.0 == 2 || !old.primary().is_some_and(|p| on(&m, p)) {
                assert_eq!(pg, old, "{k:?} unchanged");
                continue;
            }
            led += 1;
            assert!(!on(&m, pg.primary().unwrap()), "{k:?}: {:?}", pg.acting);
            assert_eq!(pg.acting, pg.up, "{k:?} still clean");
            // The same copies, the flapping node's last, others in order.
            let mut a = pg.acting.clone();
            a.sort();
            let mut b = old.acting.clone();
            b.sort();
            assert_eq!(a, b);
            assert!(on(&m, *pg.acting.last().unwrap()));
            assert_eq!(pg.epoch, m.epoch);
        }
        assert_eq!(led, n);
        assert_eq!(m.lead_away_from(&flapping), 0, "nothing more to move");
        // A recompute while it flaps keeps them led away, unchanged.
        let led_map = m.clone();
        m.recompute();
        for (k, pg) in &m.pgs {
            assert_eq!(pg, &led_map.pgs[k], "{k:?} unchanged by a recompute");
        }
        // No longer flapping: placement's primary again.
        assert_eq!(m.lead_away_from(&BTreeSet::new()), 0);
        m.recompute();
        for (k, pg) in &m.pgs {
            assert_eq!(
                (&pg.acting, &pg.up),
                (&before.pgs[k].acting, &before.pgs[k].up),
                "{k:?}"
            );
        }
    }

    /// D459: a PG whose only live copy is on the flapping node keeps it as
    /// primary: there is no other to lead.
    #[test]
    fn a_flapping_nodes_only_copy_still_leads() {
        let mut m = map();
        let k = *m
            .pgs
            .iter()
            .find(|(k, pg)| k.0 == 1 && m.devices[&pg.acting[0]].node == 1)
            .unwrap()
            .0;
        let only = m.pgs[&k].acting[0];
        m.pgs.get_mut(&k).unwrap().acting = vec![only];
        m.lead_away_from(&[1].into_iter().collect());
        assert_eq!(m.pgs[&k].acting, vec![only]);
    }

    #[test]
    fn node_down_changes_only_its_pgs_and_bumps_epochs() {
        let mut m = map();
        let before = m.clone();
        m.nodes.get_mut(&2).unwrap().up = false;
        m.recompute();
        assert_eq!(m.epoch, before.epoch + 1);
        for (k, pg) in &m.pgs {
            let old = &before.pgs[k];
            let used = old
                .acting
                .iter()
                .any(|d| *d != NO_DEVICE && m.devices[d].node == 2);
            if used {
                assert_eq!(pg.epoch, m.epoch, "{k:?}");
                assert!(
                    pg.acting
                        .iter()
                        .all(|d| *d == NO_DEVICE || m.devices[d].node != 2)
                );
            } else if k.0 == 1 {
                assert_eq!(pg, old, "{k:?} changed without involving node 2");
            }
        }
        // EC: surviving shards keep their positions.
        for pg in 0..32 {
            let a = &before.pgs[&(2, pg)].acting;
            let b = &m.pgs[&(2, pg)].acting;
            for (x, y) in a.iter().zip(b) {
                if m.devices[x].node != 2 {
                    assert_eq!(x, y);
                }
            }
        }
    }

    #[test]
    fn degraded_acting_then_backfill() {
        let mut m = map();
        let before = m.clone();
        m.nodes.get_mut(&1).unwrap().up = false;
        m.recompute();
        let mut degraded = 0;
        let keys: Vec<(u32, u32)> = m.pgs.keys().filter(|k| k.0 == 1).copied().collect();
        for k in &keys {
            let pg = m.pgs[k].clone();
            let old = &before.pgs[k];
            assert_eq!(old.acting, old.up, "healthy PGs have acting = up");
            let survivors: Vec<u32> = old
                .acting
                .iter()
                .copied()
                .filter(|d| m.devices[d].node != 1)
                .collect();
            assert_eq!(
                pg.acting, survivors,
                "{k:?}: acting keeps its live members in order"
            );
            if survivors.len() < 3 {
                degraded += 1;
                assert_eq!(pg.primary(), Some(survivors[0]));
                // Down, not out: placement still wants it; nothing moves.
                assert_eq!(pg.up, old.up, "{k:?}: a down node keeps its place");
                assert!(m.filling(&pg).is_empty());
            }
        }
        assert!(degraded > 10);
        // Out after the interval: its PGs get new members to fill.
        assert!(m.auto_out_node(1));
        m.recompute();
        for k in &keys {
            let pg = m.pgs[k].clone();
            if pg.acting.len() < 3 {
                let new = m.filling(&pg);
                assert_eq!(new.len(), 1, "{k:?}: one new member to fill");
                assert!(m.devices[&new[0]].node != 1);
                // A stale epoch is refused; the right one admits it.
                assert!(!m.backfill_done(k.0, k.1, pg.epoch - 1, new[0]));
                let e = m.pgs[k].epoch;
                assert!(m.backfill_done(k.0, k.1, e, new[0]));
                let after = &m.pgs[k];
                assert_eq!(after.acting, after.up);
                assert!(after.epoch > e);
            }
        }
    }

    #[test]
    fn a_pg_whose_copies_are_all_down_stays_down() {
        let mut m = map();
        let before = m.clone();
        for n in 0..4 {
            m.nodes.get_mut(&n).unwrap().up = false;
        }
        m.recompute();
        for (k, pg) in &m.pgs {
            // Keeps its acting set; nothing would be backfilled from an
            // empty primary when the members return.
            assert_eq!(pg.acting, before.pgs[k].acting, "{k:?}");
        }
        for n in 0..4 {
            m.nodes.get_mut(&n).unwrap().up = true;
        }
        m.recompute();
        for (k, pg) in m.pgs.iter().filter(|(k, _)| k.0 == 1) {
            assert_eq!(pg.acting, before.pgs[k].acting, "{k:?}");
        }
    }

    #[test]
    fn cache_pools_follow_placement_without_backfill() {
        let mut m = map();
        m.add_pool(PoolInfo {
            id: 3,
            name: "kv".into(),
            kind: PoolKind::Cache,
            size: 1,
            min_size: 1,
            pg_count: 32,
            domain: Domain::Host,
            chunk_size: 4 << 20,
            classes: Vec::new(),
            added: BTreeSet::new(),
            removed: BTreeSet::new(),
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
        let before = m.clone();
        m.nodes.get_mut(&1).unwrap().up = false;
        m.recompute();
        for pg in 0..32 {
            let o = &before.pgs[&(3, pg)];
            let n = &m.pgs[&(3, pg)];
            assert_eq!(n.acting, n.up, "cache PGs never backfill");
            assert_eq!(n.acting.len(), 1);
            assert!(n.backfilling().next().is_none());
            if before.devices[&o.acting[0]].node == 1 {
                assert_ne!(n.acting, o.acting, "the lost copy is replaced, empty");
                assert!(n.epoch > o.epoch);
            } else {
                assert_eq!(n, o);
            }
        }
        let parsed =
            super::parse_cluster("node 0 rack 0 127.0.0.1:9100\npool 3 kv cache copies 2 pgs 16\n")
                .unwrap();
        assert_eq!(parsed.pools[&3].kind, PoolKind::Cache);
        assert_eq!(parsed.pools[&3].size, 2);
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
    }
}

#[cfg(test)]
mod port_tests {
    use super::*;

    const FILE: &str = "cluster 1
network ib data trusted subnet 192.0.2.0/24
node 0 rack 0 203.0.113.10:9100
endpoint 0 ib 192.0.2.10:9100
node 1 rack 0 203.0.113.11:9100
port 1 ibp12s0 compute
pool 1 v replicated size 2 min 1 pgs 8
";

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    /// Ports travel in format 17 only once the map has any; a port with
    /// no role set is `storage` when it carries an endpoint and `host`
    /// otherwise (D237); senders weight an endpoint by its port's weight.
    #[test]
    fn ports_have_roles_by_default_or_set_and_weights_for_senders() {
        let mut m = parse_cluster(FILE).unwrap();
        assert_eq!(m.ports["1/ibp12s0"].role, Some(PortRole::Compute));
        assert_eq!(m.port_role("1/ibp12s0"), PortRole::Compute);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 17);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);

        // Node 0's ports, as its report gives them.
        let ep: SocketAddr = "192.0.2.10:9100".parse().unwrap();
        assert_eq!(m.endpoint_weight(ep), None, "port not known yet");
        for (id, a) in [("0/ibp12s0", "192.0.2.10"), ("0/eno1", "203.0.113.10")] {
            m.ports.entry(id.into()).or_default().addrs = vec![ip(a)];
        }
        assert_eq!(m.port_role("0/ibp12s0"), PortRole::Storage);
        assert_eq!(m.port_role("0/eno1"), PortRole::Host);
        assert_eq!(m.port_role("0/nothing"), PortRole::Host);
        assert_eq!(m.endpoint_port(ep), Some("0/ibp12s0"));
        m.ports.get_mut("0/ibp12s0").unwrap().weight_mbs = 22_500;
        assert_eq!(m.endpoint_weight(ep), Some(22.5));
        {
            let p = m.ports.get_mut("0/ibp12s0").unwrap();
            p.lent = true;
            p.revoking = Some(1_700_000_030_000);
            p.last_change = Some(1_700_000_000_000);
        }
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);

        // Set and back to the default; the epoch moves only on a change.
        let e = m.epoch;
        assert_eq!(
            m.set_port_role("0/eno1", Some(PortRole::Converged)),
            Ok(true)
        );
        assert_eq!(m.port_role("0/eno1"), PortRole::Converged);
        assert_eq!(
            m.set_port_role("0/eno1", Some(PortRole::Converged)),
            Ok(false)
        );
        assert_eq!(m.set_port_role("0/eno1", None), Ok(true));
        assert_eq!(m.epoch, e + 2);
        assert!(m.set_port_role("7/eno1", None).is_err(), "no node 7");
        assert!(m.set_port_role("eno1", None).is_err());
        assert!(parse_cluster(&FILE.replace("compute", "gpu")).is_err());

        // A removed node's ports go with it.
        m.remove_device(1000);
        assert!(m.ports.keys().all(|id| !id.starts_with("1/")));
        let mut plain = m.clone();
        plain.ports.clear();
        let b = plain.encode();
        assert!(u32::from_le_bytes(b[..4].try_into().unwrap()) < 17);
    }

    /// Claims and lending settings travel in format 18 only when there
    /// are any; one holder per port while its claim is live; a removed
    /// node's go with it (D205, D209).
    #[test]
    fn claims_and_lending_round_trip_in_format_18() {
        let mut m = parse_cluster(FILE).unwrap();
        assert!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()) < 18);
        m.claim_port("1/ibp12s0", "glidex job 7", true, 2_000, 1_000)
            .unwrap();
        assert_eq!(
            m.claim_port("1/ibp12s0", "other", false, 3_000, 1_500),
            Err("port 1/ibp12s0 is claimed by glidex job 7".into())
        );
        m.claim_port("1/ibp12s0", "other", false, 3_000, 2_000)
            .unwrap();
        assert_eq!(m.claims["1/ibp12s0"].holder, "other", "lapsed: taken");
        assert!(m.claim_port("9/x", "a", true, 1, 0).is_err());
        assert!(m.claim_port("1/x", "", true, 1, 0).is_err());
        m.set_lending(None, Some(Lending::Off)).unwrap();
        m.set_lending(Some("1/ibp12s0"), Some(Lending::Always))
            .unwrap();
        assert_eq!(m.lending_of("1/ibp12s0"), Lending::Always);
        assert_eq!(m.lending_of("1/other"), Lending::Off);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 18);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);

        assert!(m.release_claim("1/ibp12s0", "glidex job 7", false).is_err());
        m.release_claim("1/ibp12s0", "x", true).unwrap();
        m.claim_port("1/ibp12s0", "y", true, 10, 0).unwrap();
        assert_eq!(m.lapse_claims(10).len(), 1);
        assert!(m.claims.is_empty());
        m.claim_port("1/ibp12s0", "y", true, 10, 0).unwrap();
        m.remove_device(1000);
        assert!(m.claims.is_empty() && m.port_lending.is_empty());
    }

    /// Hosts bound to realms (D259) travel in format 19, used only while
    /// a host is bound; an unbound host attaches any volume, a bound one
    /// only its realms' (tenants in `default` unless the map says).
    #[test]
    fn hosts_bound_to_realms_attach_only_theirs() {
        let mut m = ClusterMap::new(7);
        let plain = m.encode();
        assert_eq!(u32::from_le_bytes(plain[..4].try_into().unwrap()), 1);
        assert!(m.host_may_attach("h1", 5));
        m.host_realms.insert("h1".into(), vec![1]);
        m.host_realms.insert("h2".into(), vec![0, 2]);
        m.tenant_realms.insert(5, 1);
        m.tenant_realms.insert(6, 2);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 19);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        assert!(m.host_may_attach("h1", 5) && !m.host_may_attach("h1", 6));
        assert!(!m.host_may_attach("h1", 7) && !m.host_may_attach("h1", 0));
        assert!(m.host_may_attach("h2", 6) && m.host_may_attach("h2", 0));
        assert!(!m.host_may_attach("h2", 5));
        // Unbound hosts, and hosts that give no name, attach any.
        assert!(m.host_may_attach("h3", 5) && m.host_may_attach("", 6));
        // A moved project's volumes take its tenant now (D303), in
        // format 21; others keep their header's.
        assert_eq!((m.volume_tenant(5, 9), m.volume_tenant(5, 0)), (5, 5));
        m.project_tenants.insert(9, 6);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 21);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        assert_eq!(m.volume_tenant(5, 9), 6);
        assert!(!m.host_may_attach("h1", m.volume_tenant(5, 9)));
    }

    /// Dedup's pool setting (34-dedup.md §37.10.7) travels in format 31,
    /// and only while a pool has dedup on; a round or rate other than the
    /// default in format 32 (D546), only while one is.
    #[test]
    fn pools_with_dedup_travel_only_while_one_has_it() {
        let mut m = parse_cluster(FILE).unwrap();
        let before = m.encode();
        let format = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        assert!(format(&before) < 31);
        let pool = *m.pools.keys().next().unwrap();
        m.pools.get_mut(&pool).unwrap().dedup = Some(DedupSettings::new(86_400));
        let b = m.encode();
        assert_eq!(format(&b), 31);
        let back = ClusterMap::decode(&b).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.pools[&pool].dedup, Some(DedupSettings::new(86_400)));
        let paced = DedupSettings {
            cold_after: 60,
            every_hours: 6,
            rate_mib: 16,
        };
        m.pools.get_mut(&pool).unwrap().dedup = Some(paced);
        let b = m.encode();
        assert_eq!(format(&b), 32);
        assert_eq!(
            ClusterMap::decode(&b).unwrap().pools[&pool].dedup,
            Some(paced)
        );
        assert!(paced.check().is_ok());
        assert!(
            DedupSettings {
                every_hours: 0,
                ..paced
            }
            .check()
            .is_err()
        );
        assert!(
            DedupSettings {
                rate_mib: 0,
                ..paced
            }
            .check()
            .is_err()
        );
        assert!(
            DedupSettings {
                rate_mib: 1,
                ..paced
            }
            .check()
            .is_ok()
        );
        m.pools.get_mut(&pool).unwrap().dedup = None;
        assert_eq!(m.encode(), before);
    }

    /// D371: a pool that requires capabilities travels in format 22, and
    /// only while one does, so nodes from before it read every other map.
    #[test]
    fn pools_that_require_capabilities_travel_only_while_one_does() {
        let mut m = parse_cluster(FILE).unwrap();
        let before = m.encode();
        let format = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        assert!(format(&before) < 22);
        let pool = *m.pools.keys().next().unwrap();
        m.pools.get_mut(&pool).unwrap().capabilities = true;
        let b = m.encode();
        assert_eq!(format(&b), 22);
        let back = ClusterMap::decode(&b).unwrap();
        assert_eq!(back, m);
        assert!(back.pools.values().filter(|p| p.capabilities).count() == 1);
        // Off again: the format it had.
        m.pools.get_mut(&pool).unwrap().capabilities = false;
        assert_eq!(m.encode(), before);
        // A build from before it refuses the map rather than misread it.
        let mut newer = b.clone();
        newer[..4].copy_from_slice(&25u32.to_le_bytes());
        assert!(ClusterMap::decode(&newer).is_err());
        // D373: the TLS mode travels in format 23, only when not `off`.
        for mode in [DataTls::Allow, DataTls::Require] {
            m.data_tls = mode;
            let b = m.encode();
            assert_eq!(format(&b), 23);
            assert_eq!(ClusterMap::decode(&b).unwrap().data_tls, mode);
            assert_eq!(DataTls::parse(mode.as_str()), Some(mode));
        }
        m.data_tls = DataTls::Off;
        assert_eq!(m.encode(), before);
        assert_eq!(DataTls::parse("on"), None);
    }

    /// D405: the encryption switch travels in format 25, only while it
    /// is on, and the cluster file turns it on; what it encrypts is every
    /// address on no network marked trusted, never loopback, and nothing
    /// in mode `off`.
    #[test]
    fn sessions_are_encrypted_off_trusted_networks_once_switched_on() {
        let format = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        m.data_tls = DataTls::Allow;
        let before = m.encode();
        assert_eq!(format(&before), 23);
        assert!(!m.encrypts(ip("192.0.2.5")), "off until switched on");
        m.data_tls_encrypt = true;
        let b = m.encode();
        assert_eq!(format(&b), 25);
        assert!(ClusterMap::decode(&b).unwrap().data_tls_encrypt);
        m.networks.insert(
            "fabric".into(),
            NetworkDef::parse("data", true, "subnet 10.1.0.0/16").unwrap(),
        );
        m.networks.insert(
            "office".into(),
            NetworkDef::parse("both", false, "subnet 192.0.2.0/24").unwrap(),
        );
        m.networks.insert(
            "ib".into(),
            NetworkDef::parse("data", true, "ib fe80:0000:0000:0000").unwrap(),
        );
        assert!(!m.encrypts(ip("10.1.2.3")), "a trusted network");
        assert!(!m.encrypts(ip("::ffff:10.1.2.3")), "the same, as IPv6");
        assert!(m.encrypts(ip("192.0.2.5")), "an untrusted network");
        assert!(m.encrypts(ip("198.51.100.1")), "on no network");
        assert!(m.encrypts(ip("2001:db8::1")), "on no network");
        assert!(
            !m.encrypts(ip("127.0.0.1")) && !m.encrypts(ip("::1")),
            "loopback"
        );
        m.networks.insert(
            "lo".into(),
            NetworkDef::parse("data", false, "subnet 127.0.0.0/8").unwrap(),
        );
        assert!(m.encrypts(ip("127.0.0.1")), "loopback named untrusted");
        m.networks.remove("lo");
        m.data_tls = DataTls::Off;
        assert!(!m.encrypts(ip("192.0.2.5")), "mode off");
        m.data_tls_encrypt = false;
        m.networks.clear();
        m.data_tls = DataTls::Allow;
        assert_eq!(m.encode(), before);

        let file = |line: &str| {
            super::parse_cluster(&format!("cluster 7\n{line}\nnode 0 rack 0 1.2.3.4:1\n"))
        };
        let on = file("data-tls allow encrypt").unwrap();
        assert!(on.data_tls_encrypt && on.data_tls == DataTls::Allow);
        assert!(!file("data-tls allow").unwrap().data_tls_encrypt);
        assert!(file("data-tls allow encrypted").is_err());
    }

    /// D420: read-only volumes travel in format 26, only while there are
    /// any; a map without them keeps the format before.
    #[test]
    fn read_only_volumes_travel_only_while_there_are_any() {
        let mut m = ClusterMap::new(7);
        let before = m.encode();
        let set: BTreeSet<(u128, u32)> = [(0xabcd, 0), (0xabcd, 3), (9, 1)].into();
        let buckets: BTreeSet<(u32, String)> = [(4, "logs".to_string())].into();
        assert!(m.set_readonly(set.clone(), BTreeSet::new()));
        assert!(
            !m.set_readonly(set.clone(), BTreeSet::new()),
            "the same sets change nothing"
        );
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 26);
        let back = ClusterMap::decode(&b).unwrap();
        assert_eq!(back.readonly, set);
        assert_eq!(back, m);
        // Buckets alone take the format too.
        assert!(m.set_readonly(BTreeSet::new(), buckets.clone()));
        let back = ClusterMap::decode(&m.encode()).unwrap();
        assert_eq!(back.readonly_buckets, buckets);
        assert_eq!(back, m);
        assert!(m.set_readonly(BTreeSet::new(), BTreeSet::new()));
        let mut plain = m.clone();
        plain.epoch = 1;
        assert_eq!(plain.encode(), before);
    }

    /// D384: revoked certificates travel in format 24, only while there
    /// are any; a serial is refused until its end, an identity's
    /// certificates issued until it was revoked.
    #[test]
    fn revoked_certificates_travel_only_while_there_are_any() {
        let format = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        m.data_tls = DataTls::Allow;
        let before = m.encode();
        assert_eq!(format(&before), 23);
        let uri = "hyperstor://7/host/hv1";
        let list: BTreeMap<String, RevokedCert> = [
            (
                "ab01".to_string(),
                RevokedCert {
                    until_unix: 1000,
                    revoked_unix: 500,
                },
            ),
            (
                format!("{REVOKED_ID_PREFIX}{uri}"),
                RevokedCert {
                    until_unix: 2000,
                    revoked_unix: 600,
                },
            ),
        ]
        .into();
        let epoch = m.epoch;
        assert!(m.set_revoked(list.clone()));
        assert!(!m.set_revoked(list), "the same list changes nothing");
        assert_eq!(m.epoch, epoch + 1);
        let b = m.encode();
        assert_eq!(format(&b), 24);
        let back = ClusterMap::decode(&b).unwrap();
        assert_eq!(back, m);
        // By serial, whoever holds it and whenever it was issued.
        assert!(back.cert_revoked("ab01", "hyperstor://7/node/1", 900, 999));
        assert!(!back.cert_revoked("ab01", "hyperstor://7/node/1", 900, 1000));
        assert!(!back.cert_revoked("ab02", "hyperstor://7/node/1", 900, 999));
        // By identity: certificates issued until the revocation, to the
        // second; one issued after is that identity's new one.
        assert!(back.cert_revoked("cc", uri, 600, 700));
        assert!(!back.cert_revoked("cc", uri, 601, 700));
        assert!(!back.cert_revoked("cc", "hyperstor://7/host/hv2", 100, 700));
        assert!(!back.cert_revoked("cc", uri, 600, 2000), "past its end");
        // An identity is never mistaken for a serial.
        assert!(!back.cert_revoked(uri, "", 0, 700));
        // None left: the format it had.
        assert!(m.set_revoked(BTreeMap::new()));
        m.epoch = epoch;
        assert_eq!(m.encode(), before);
        assert!(!m.cert_revoked("ab01", uri, 0, 0));
    }

    /// D274: devices to convert travel in format 20, only while one is
    /// asked; a removed device's request goes with it.
    #[test]
    fn devices_to_convert_travel_only_while_asked() {
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 1);
        m.upgrades.insert(1000);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 20);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        m.remove_device(1000);
        assert!(m.upgrades.is_empty());
    }

    /// HS22 X4c: devices to convert to the on-device index travel in format
    /// 27, only while one is asked; a removed device's request goes too.
    #[test]
    fn devices_to_convert_to_the_tree_travel_only_while_asked() {
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        m.tree_upgrades.insert(1000);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 27);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        m.remove_device(1000);
        assert!(m.tree_upgrades.is_empty());
        assert_ne!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()), 27);
    }

    /// D570: an off pool's sweep rate travels in format 34, only while a
    /// pool has one.
    #[test]
    fn dedup_off_rates_travel_only_while_a_pool_has_one() {
        let mut m = parse_cluster(FILE).unwrap();
        let before = m.encode();
        let format = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
        assert!(format(&before) < 34);
        let pools: Vec<u32> = m.pools.keys().copied().collect();
        assert!(pools.len() >= 2, "the test file has two pools");
        m.pools.get_mut(&pools[1]).unwrap().dedup_off_rate = Some(1);
        let b = m.encode();
        assert_eq!(format(&b), 34);
        let back = ClusterMap::decode(&b).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.pools[&pools[0]].dedup_off_rate, None);
        assert_eq!(back.pools[&pools[1]].dedup_off_rate, Some(1));
        m.pools.get_mut(&pools[1]).unwrap().dedup_off_rate = None;
        assert_eq!(m.encode(), before);
    }

    /// D558: filesystems over a quota travel in format 33, only while
    /// there are any; setting the same set again is no new epoch.
    #[test]
    fn filesystems_over_a_quota_travel_only_while_any() {
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        assert_ne!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()), 33);
        let over: BTreeSet<u128> = [7, u128::MAX].into();
        let epoch = m.epoch;
        assert!(m.set_over_quota(over.clone()));
        assert_eq!(m.epoch, epoch + 1);
        assert!(!m.set_over_quota(over.clone()));
        assert_eq!(m.epoch, epoch + 1);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 33);
        let back = ClusterMap::decode(&b).unwrap();
        assert_eq!(back.fs_over_quota, over);
        assert_eq!(back, m);
        assert!(m.set_over_quota(BTreeSet::new()));
        assert_ne!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()), 33);
    }

    /// D475: metadata servers travel in format 29, only while one is
    /// listed.
    #[test]
    fn metadata_servers_travel_only_while_listed() {
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        assert_ne!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()), 29);
        m.fsmeta
            .insert("fs-a".into(), "127.0.0.1:7450".parse().unwrap());
        m.fsmeta
            .insert("fs-b".into(), "[::1]:7451".parse().unwrap());
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 29);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        m.fsmeta.clear();
        assert_ne!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()), 29);
    }

    /// D508: hsfs write floors travel in format 30, only while there are
    /// any, with the metadata servers beside them.
    #[test]
    fn write_floors_travel_only_while_set() {
        let mut m = ClusterMap::new(7);
        m.add_node(1, &["127.0.0.1:7001".parse().unwrap()], 0);
        m.fs_floors.insert((u128::MAX - 3, 0), 4);
        m.fs_floors.insert((1, 7), 1);
        let b = m.encode();
        assert_eq!(u32::from_le_bytes(b[..4].try_into().unwrap()), 30);
        assert_eq!(ClusterMap::decode(&b).unwrap(), m);
        m.fsmeta
            .insert("fs-a".into(), "127.0.0.1:7450".parse().unwrap());
        assert_eq!(ClusterMap::decode(&m.encode()).unwrap(), m);
        m.fs_floors.clear();
        assert_eq!(u32::from_le_bytes(m.encode()[..4].try_into().unwrap()), 29);
    }
}
