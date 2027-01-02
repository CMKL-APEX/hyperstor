//! `hyperstord`: a storage node (spec/08-engine.md §6, §8).
//!
//! A node runs one reactor thread per engine shard (01-implementation-notes.md
//! I1). Each reactor listens on its own address, follows the cluster map,
//! and serves:
//!
//! - `Write` as a PG's primary: checks the PG epoch, sends `Repl` to every
//!   replica and queues the local commit, all before reading the next
//!   request, then answers once every copy has committed (§8.1);
//! - `Repl` as a replica: queues the commit in arrival order;
//! - `Read` as the primary.
//!
//! Commits go through a batcher: everything queued since the last commit
//! is committed in one engine call (group commit, I2). Requests are queued
//! in the order they are read from each connection, and a primary queues a
//! write's replication and local commit without waiting in between, so
//! every copy applies writes in the same order.
//!
//! Not yet (HS2): shrinking the in-sync set when a replica fails, peering,
//! recovery, read leases. A write whose replica is unreachable fails with
//! `Unavailable`, and the client retries.

// An `Err` here is the reply to send (a protocol message), made once per
// request: its size costs nothing worth boxing it for.
#![allow(clippy::result_large_err)]

pub mod check;
mod dedup;
pub mod diag;
pub mod drive;
pub mod faults;
mod governor;
pub mod heat;
mod kv;
pub mod metrics;
mod ports;
mod read_marks;
pub mod sealing;
mod shard_cell;
pub mod space;
use shard_cell::ReadKind;

use hyperstor_client::rpc::stage::{Spans, Stage};
use hyperstor_client::rpc::{CALL_TIMEOUT, Conn, Frame, Link, Transport};
use hyperstor_client::volume::{
    DELEGATES_ATTR, Holder, LEASE_ATTR, decode_delegates, decode_holder, encode_delegates,
    encode_holder, header_deleting, header_project, header_tenant, header_version,
};
use hyperstor_client::{Client, ClientError, branch_name};
use hyperstor_engine::{
    AlignedBuf, BlockDev, Committed, DeviceConfig, DigestPart, EngineError, FileDev, IoBuf, MemDev,
    Namespace, ObjKey, Op, OpError, OpList, ReadPlan, UringDev,
};
use hyperstor_meta::{ClusterMap, NO_DEVICE, PgInfo, ScrubSettings};
use hyperstor_pki::seal::{Access, Capability};
use hyperstor_placement::FileChunk;
use hyperstor_proto::{
    Code, DAMAGED, FENCE_TO_END, HeldBlocks, LEASE_EXPIRES, LEASE_LOST, LEASE_RENEWED, LEASE_RETRY,
    LEASE_RW, Looked, Msg, ScrubDetail, Target, VERSION, WATCH_CHANGED, WATCH_QUIESCE, WireKey,
    WireObject, WireOp, WireRef, block_crcs, decode_digests, decode_holds, decode_object,
    decode_ops, encode_digests, encode_holds, encode_looked, encode_object, encode_ops,
    verify_crcs,
};
use hyperstor_reactor::chan::{OneSender, Sender, channel, oneshot};
use hyperstor_reactor::net::{TcpListener, TcpStream, UdpSocket};
use hyperstor_reactor::{block_on, spawn, time::sleep};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Duration;

/// The device behind one shard.
#[derive(Clone)]
pub enum DeviceSpec {
    Mem {
        bytes: u64,
    },
    File {
        path: PathBuf,
        bytes: u64,
        direct: bool,
        uring: bool,
    },
    /// A device already open, for example one a stopped node returned.
    Existing(Arc<dyn BlockDev>),
}

impl std::fmt::Debug for DeviceSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeviceSpec::Mem { bytes } => write!(f, "Mem({bytes})"),
            DeviceSpec::File { path, .. } => write!(f, "File({})", path.display()),
            DeviceSpec::Existing(d) => write!(f, "Existing({} bytes)", d.len()),
        }
    }
}

impl DeviceSpec {
    /// Whether `hyperstord` may format this device when it is blank
    /// (D168): files and memory, never a block device, which the
    /// installer formats after checking it holds nothing else.
    /// What this device is (24-pools-and-devices.md §27.2.4), reported
    /// to the map service (D178): an NVMe namespace, another block device
    /// by its rotational flag, else a file (memory too, for tests).
    fn kind(&self) -> hyperstor_meta::DeviceKind {
        use hyperstor_meta::DeviceKind;
        use std::os::unix::fs::FileTypeExt;
        let DeviceSpec::File { path, .. } = self else {
            return DeviceKind::File;
        };
        let block = std::fs::metadata(path).is_ok_and(|m| m.file_type().is_block_device());
        if !block {
            return DeviceKind::File;
        }
        let name = std::fs::canonicalize(path)
            .ok()
            .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
            .unwrap_or_default();
        if name.starts_with("nvme") {
            return DeviceKind::Nvme;
        }
        let rotational =
            std::fs::read_to_string(format!("/sys/class/block/{name}/queue/rotational"))
                .is_ok_and(|r| r.trim() == "1");
        if rotational {
            DeviceKind::Hdd
        } else {
            DeviceKind::Ssd
        }
    }

    fn formats_itself(&self) -> bool {
        use std::os::unix::fs::FileTypeExt;
        match self {
            DeviceSpec::File { path, .. } => {
                std::fs::metadata(path).map_or(true, |m| !m.file_type().is_block_device())
            }
            DeviceSpec::Mem { .. } | DeviceSpec::Existing(_) => true,
        }
    }

    fn open(&self) -> std::io::Result<Arc<dyn BlockDev>> {
        Ok(match self {
            DeviceSpec::Mem { bytes } => Arc::new(MemDev::new(*bytes)),
            DeviceSpec::Existing(d) => d.clone(),
            DeviceSpec::File {
                path,
                bytes,
                direct,
                uring: true,
            } => Arc::new(UringDev::open(path, *direct, Some(*bytes), 256)?),
            DeviceSpec::File {
                path,
                bytes,
                direct,
                uring: false,
            } => Arc::new(FileDev::open(path, *direct, Some(*bytes))?),
        })
    }
}

/// Where udev links a device by its filesystem label, which the patched
/// libblkid reads from a Hyperstor superblock as `device-<id>` (D333).
pub const BY_LABEL: &str = "/dev/disk/by-label";

/// Where the drive of device `device` is now, when its configured block
/// device path `path` is gone (D353): a drive that came back under
/// another `/dev/disk/by-id/` name, its connection changed (a SATA drive
/// behind a SAS controller or in a USB enclosure). Found by its label in
/// `by_label`, `device-<id>`; the caller's open still checks the
/// superblock names this device of this cluster (I203). None while the
/// path exists, for a path outside `/dev` (a file), or with no such
/// label.
pub fn find_moved(
    path: &std::path::Path,
    device: u32,
    by_label: &std::path::Path,
) -> Option<PathBuf> {
    if !path.starts_with("/dev/") || path.exists() {
        return None;
    }
    std::fs::canonicalize(by_label.join(format!("device-{device}"))).ok()
}

pub struct ShardSpec {
    pub device_id: u32,
    pub device: DeviceSpec,
    /// Bound before the node starts, so its address can be in the map.
    pub listener: std::net::TcpListener,
}

pub struct NodeConfig {
    pub node_id: u32,
    /// Devices that never discard freed blocks (D275): drives that handle
    /// a deallocate slowly. Every other device does.
    pub no_discard: Vec<u32>,
    /// More listeners for devices' reactors, one per endpoint in the map
    /// (26-networks.md §29.5, D207), as (device, listener).
    pub endpoints: Vec<(u32, std::net::TcpListener)>,
    /// The data networks this node sends on, in order (D206, D207): a
    /// peer is reached at its endpoint on the first it has, else at its
    /// device's address.
    pub networks: Vec<String>,
    /// The map service's members (04-decisions.md D72): any one will do.
    pub meta: Vec<SocketAddr>,
    pub shards: Vec<ShardSpec>,
    /// Pin reactor `i` to CPU `cpus[i]`, if given.
    pub cpus: Vec<usize>,
    /// Adaptive polling window for this node's reactors (04-decisions.md D41);
    /// zero turns it off.
    pub spin: Duration,
    /// Report a peer to the map service after this long without an answer
    /// to pings (04-decisions.md D40); zero turns peer reports off.
    pub peer_timeout: Duration,
    /// Test hook: how often each primary scrubs its PGs, comparing every
    /// member's digests (09-replication.md §8.5), in place of each pool's
    /// `scrub.hours` (D224); a pool with scrub off stays off. Zero: the
    /// pools' own settings, as in production.
    pub scrub_interval: Duration,
    /// Test hook: answer `Digests` as a node from before digests does
    /// ("unsupported request"), as in a rolling upgrade.
    pub no_digests: bool,
    /// Test hook: while set, this node neither reaches the map service nor
    /// hears from it (no heartbeats, map fetches, pushes or fences), as if
    /// cut off from it while clients and peers can still reach it.
    pub meta_blocked: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Engine deferral threshold: `None` for flash, which redirects every
    /// write (04-decisions.md D38); `Some(hyperstor_engine::DEFER_MAX)` for
    /// hard disks.
    pub defer_max: Option<usize>,
    /// Test hook: node pairs that can't reach each other (04-decisions.md
    /// D92); this node's reactors send nothing to a node it is cut from.
    pub partitions: Option<Arc<faults::Partitions>>,
    /// The most bytes of an object's key–value table one push carries
    /// before the rest follows in parts ([`Msg::PushKv`]); zero: a quarter
    /// of the frame limit ([`PUSH_PART_BYTES`]). Tests set it small.
    pub push_part_bytes: usize,
    /// How long a PG this device no longer serves must stay clean before
    /// the device deletes its copy (D177); zero: [`STRAY_GRACE`].
    pub stray_grace: Duration,
    /// How long a commit round's writes and flush may take before the
    /// device is failed (I199); zero: [`IO_TIMEOUT`].
    pub io_timeout: Duration,
    /// How long a read may wait for the device before the primary serves
    /// it from a member (D190); zero: [`READ_TIMEOUT`].
    pub read_timeout: Duration,
    /// Bytes each device's on-device index may cache (HS22, D442); zero:
    /// sized from the data each device holds (D454,
    /// [`hyperstor_engine::shard::index_cache_for`]), up to an eighth of the
    /// host's memory shared among the node's devices. Only devices with the
    /// on-device index use it.
    pub index_cache: u64,
    /// How often each device reports its load to the map service (D218);
    /// zero: `HS_PERF_MS` if set, else [`PERF_EVERY`]. Tests set it short.
    pub perf_every: Duration,
    /// How often each primary walks its PGs and reports their bytes and
    /// what each branch holds (D155, D335); zero: `HS_PG_USAGE_MS` if set,
    /// else 30 s. Tests set it short.
    pub usage_every: Duration,
    /// Test hook: devices whose commits take longer without holding their
    /// reactor (04-decisions.md D92, I199).
    pub commit_delays: Option<Arc<faults::CommitDelays>>,
    /// Test hook: pings that fail (D185).
    pub pings: Option<Arc<faults::Pings>>,
    /// Test hook: message kinds nodes don't know, as an older build.
    pub older: Option<Arc<faults::Older>>,
    /// The sealing keys the node holds (D370), which its reactors open
    /// clients' capabilities with (D363). None: it opens none, and a pool
    /// that requires capabilities (D371) serves no client here.
    pub sealing: Option<Arc<sealing::Sealing>>,
    /// The node's identity on the data path (D25, D373): what its
    /// reactors answer `StartTls` with and call peers with. None: it
    /// refuses `StartTls` and never asks.
    pub tls: Option<hyperstor_client::rpc::TlsIdentity>,
    /// Jobs on the key–value ranges this node is primary of.
    pub kv: KvJobs,
}

/// Jobs on the key–value ranges a node is primary of (25-kv-ranges.md
/// §28.5–§28.7): splits, merges, taking up stopped jobs, deletion queues
/// and leftover ranges.
#[derive(Debug, Clone, Copy, Default)]
pub struct KvJobs {
    /// None at all: for tests that make their ranges by hand.
    pub off: bool,
    /// When ranges split and merge (D202); tests set them small.
    pub limits: hyperstor_kv::jobs::Limits,
    /// How often a primary looks over its ranges for jobs that stopped and
    /// sizes to act on; zero: [`kv::SWEEP`].
    pub sweep: Duration,
    /// How long a range nothing names stays before it is deleted; zero:
    /// [`kv::LEFTOVER`].
    pub leftover: Duration,
    /// How often a primary sweeps its transactional tables' ranges for old
    /// versions and locks (32-kv-transactions.md §35.6); zero:
    /// [`kv::COLLECT`].
    pub collect: Duration,
}

/// Objects digested or compared between two yields (I183): digests of
/// large objects take long, and a reactor that doesn't yield misses its
/// peers' pings.
const DIGEST_BATCH: usize = 64;

/// A failed backfill's failures in a row, and when it may try again.
type Retry = (u32, std::time::Instant);

/// A turn to answer a peer's question about a PG from the index, given
/// back when dropped (I531).
struct AnswerTurn<'a>(&'a Cell<usize>);

impl Drop for AnswerTurn<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

/// The warning a device on an earlier layout of the on-device index logs
/// when it opens (D461): formats 3 to 5 are deprecated for format 6, and
/// a later release will refuse them, so they are converted before then.
fn legacy_index_note(format: u8) -> Option<String> {
    (3..=5).contains(&format).then(|| {
        format!(
            "format {format} is deprecated (D461): convert it to format 6 with \
             `hsctl device upgrade --device D --index tree` and a restart; a later \
             release will refuse it"
        )
    })
}

/// What a reactor was doing when it read index pages in its own calls
/// (#571's counters, R0): the label of `hyperstor_index_sync_reads_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexPath {
    /// Serving a request: planning a client's read (`ReadKind::Client`),
    /// an object's versions, a fence's or a cache PG's listing.
    Client,
    /// Planning recovery's, backfill's or scrub's reads.
    Background,
    /// Planning and ending commit rounds, checkpoints among them.
    Commit,
    /// Digests and holds of a PG's objects: peers' `Digests` and `Holds`,
    /// scrub's and backfill's comparisons.
    Walk,
    /// Leaf sizing (D408).
    Leaves,
    /// Usage walks.
    Usage,
    /// Opening the device: the index read in to start (I577).
    Open,
    /// The sweep of copies no longer served (D177): the PGs held, and a
    /// stray copy's objects to delete.
    Strays,
    /// Dedup's passes, sweeps and frees, and its answers to lookups (#763).
    Dedup,
}

impl IndexPath {
    pub(crate) const ALL: [IndexPath; 9] = [
        IndexPath::Client,
        IndexPath::Background,
        IndexPath::Commit,
        IndexPath::Walk,
        IndexPath::Leaves,
        IndexPath::Usage,
        IndexPath::Open,
        IndexPath::Strays,
        IndexPath::Dedup,
    ];

    pub(crate) fn name(self) -> &'static str {
        match self {
            IndexPath::Client => "client",
            IndexPath::Background => "background",
            IndexPath::Commit => "commit",
            IndexPath::Walk => "walk",
            IndexPath::Leaves => "leaves",
            IndexPath::Usage => "usage",
            IndexPath::Open => "open",
            IndexPath::Strays => "strays",
            IndexPath::Dedup => "dedup",
        }
    }
}

/// The shard, looked at in place, its index reads counted against a path
/// until dropped ([`ShardState::look`]).
pub(crate) struct Look<'a> {
    st: &'a ShardState,
    sh: std::cell::Ref<'a, hyperstor_engine::Shard>,
    path: IndexPath,
    before: (u64, u64),
}

impl std::ops::Deref for Look<'_> {
    type Target = hyperstor_engine::Shard;
    fn deref(&self) -> &Self::Target {
        &self.sh
    }
}

impl Drop for Look<'_> {
    fn drop(&mut self) {
        self.st
            .index_note(self.path, self.before, self.sh.index_reads());
    }
}

/// When leaf sizing pauses (I530): after [`LEAF_SLICE`] objects, for a
/// second, as before; or once a slice has held the reactor for
/// [`space::SLICE_TIME`], for [`LEAF_PAUSE`].
struct LeafSlice {
    since: std::time::Instant,
    objects: usize,
}

impl LeafSlice {
    fn new() -> LeafSlice {
        LeafSlice {
            since: std::time::Instant::now(),
            objects: 0,
        }
    }

    /// `n` more objects sized: the pause due now, if any.
    fn after(&mut self, n: usize) -> Option<Duration> {
        self.objects += n;
        let pause = if self.objects >= LEAF_SLICE {
            Duration::from_secs(1)
        } else if self.since.elapsed() >= space::SLICE_TIME {
            LEAF_PAUSE
        } else {
            return None;
        };
        self.objects = 0;
        self.since = std::time::Instant::now() + pause;
        Some(pause)
    }
}

/// Yields once the reactor has run [`space::SLICE_TIME`] since the last
/// yield (I519): per-object loops over the index (digests, holds,
/// backfill's comparison) pace themselves by time, not by a count of
/// objects. On a tree device an object's runs and checksums come from
/// tree pages, read synchronously on a cache miss, so [`DIGEST_BATCH`]
/// objects could hold the reactor for seconds, past a device's lease.
/// At most every [`DIGEST_BATCH`] objects regardless.
struct Pacer {
    since: std::time::Instant,
    objects: usize,
}

impl Pacer {
    fn new() -> Pacer {
        Pacer {
            since: std::time::Instant::now(),
            objects: 0,
        }
    }

    /// After each object: yields when its time or count is up.
    async fn pace(&mut self) {
        self.objects += 1;
        if self.objects >= DIGEST_BATCH || self.since.elapsed() >= space::SLICE_TIME {
            hyperstor_reactor::yield_now().await;
            self.since = std::time::Instant::now();
            self.objects = 0;
        }
    }
}

/// Times a push's read on the ring is planned again because a write to
/// its object was queued while it waited for the device (I257); then it
/// reads holding the reactor, as before.
const PUSH_READ_TRIES: u32 = 3;

/// Bytes of a large key–value table hashed between yields (I188): at
/// most 1.5 ms of the reactor on the pilot's hosts.
const DIGEST_PART: usize = 1 << 20;

/// Bytes of pushes a reactor's backfills, together, have on the wire to
/// one target before they wait for answers (I187); one object may go
/// past it. Every PG backfill shares the connection to its target with
/// replication: unbounded, a refilled node had hundreds of MiB queued
/// ahead of each write.
const BACKFILL_BUDGET: usize = 16 << 20;

/// Pushes one PG backfill has on the wire before it waits for answers.
const BACKFILL_WINDOW: usize = 16;

/// How long a reactor's thread may be held before it is logged (I188):
/// a third of the production peer timeout (300 ms), so a stall that gets
/// a node reported silent is always in the log.
pub const STALL: Duration = Duration::from_millis(100);

/// Objects a reactor sizes for the index's leaf gauges each second
/// (D408); 1,000 fragmented 4 MiB maps take up to 8 ms
/// (02-benchmarks.md, 2026-11-28), under [`STALL`].
const LEAF_SLICE: usize = 1000;
/// Objects sized between looks at the clock. On a device with the
/// on-device index each object's map is read from the tree's pages, and
/// cold pages are read in the reactor's own calls: 1,000 such objects held
/// it 240 to 290 ms on the pilot, past the peers' 300 ms ping deadline
/// (I530).
const LEAF_STEP: usize = 32;
/// Rounds of index pages read through the ring for one call before it
/// reads the rest itself (D462): a call whose pages are evicted again
/// before it runs doesn't go round for ever.
const INDEX_ROUNDS: usize = 4;
/// Objects a walk of a PG warms at a time: their leaves are read through
/// the ring together, as many reads in flight as objects (D464, G76).
const WALK_BATCH: usize = 32;
/// Objects a usage walk (D155) takes per attempt without index reads
/// (D462): about as many block-map leaves as a batch read misses at most.
const USAGE_STEP: usize = 256;
/// The pause after a slice cut short by time: sizing then takes about a
/// twentieth of the reactor.
const LEAF_PAUSE: Duration = Duration::from_millis(100);
/// Peers' light `Digests` and `Holds` a device answers at once; more wait
/// their turn (I531). Each walks a PG's objects in the index, and on a
/// device whose index pages are cold, hundreds at once (every backfill to
/// it retrying) held its reactor for seconds, so that none finished.
const INDEX_ANSWERS: usize = 4;
/// Backfills a primary runs at once to one target device (I531).
const BACKFILLS_PER_TARGET: usize = 8;
/// The longest a failed backfill waits before it tries again (I531).
const BACKFILL_RETRY_MAX: Duration = Duration::from_secs(30);

/// How long a backfill that has failed `failures` times in a row waits
/// before its next attempt: 200 ms, doubling, up to
/// [`BACKFILL_RETRY_MAX`] (I531). Before, it tried again at once, and a
/// target too slow to answer within the call's deadline was asked again
/// while it still worked on the last question.
fn backfill_retry_after(failures: u32) -> Duration {
    Duration::from_millis(200)
        .saturating_mul(1 << failures.min(8))
        .min(BACKFILL_RETRY_MAX)
}
/// Failed attempts of a backfill after which copies whose blocks of zeros
/// can't be evened out no longer hold it back (D602): about 6 s.
const SETTLE_TRIES: u32 = 5;
/// How often a reactor sizes its index's leaves again.
const LEAF_EVERY: Duration = Duration::from_secs(3600);

/// How long a ping waits for its answer, over TCP or UDP.
const PING_WAIT: Duration = Duration::from_millis(200);
/// A UDP ping and its answer (D185): four bytes saying which, then the
/// ping's nonce (8 bytes, little-endian), which the answer echoes.
const UDP_PING: [u8; 4] = *b"HSP?";
const UDP_PONG: [u8; 4] = *b"HSP!";
/// A keyed UDP ping and its answer (D379; 30-data-path-tls.md §33.7):
/// which of the two, the nonce, the node pinged (whose answer it is),
/// the sealing key's id, and the MAC of the rest under that key
/// (`SealingKeys::ping_mac`). The nonce does a counter's work: an answer
/// is taken once, for a ping sent within [`PING_WAIT`].
const UDP_KEYED_PING: [u8; 4] = *b"HSK?";
const UDP_KEYED_PONG: [u8; 4] = *b"HSK!";
const UDP_PLAIN_LEN: usize = 12;
/// How many addresses served without a certificate a device remembers.
const UNAUTHENTICATED_KEPT: usize = 256;
/// How often a device logs handshakes that failed (#519): a peer that
/// gives up while a reactor is held fails one handshake per connection,
/// several a minute, and one line a minute says as much.
const TLS_FAILED_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

/// One line now and then for something that can happen many times a
/// second (#519): the first is logged, and then at most one each
/// `every`, saying how many were left out since.
struct Quieted {
    every: std::time::Duration,
    /// When the last line was logged; None: never.
    last: Option<std::time::Instant>,
    /// Left out since then.
    skipped: u64,
}

impl Quieted {
    fn new(every: std::time::Duration) -> Self {
        Self {
            every,
            last: None,
            skipped: 0,
        }
    }

    /// Whether to log this one, and if so how many were left out before
    /// it.
    fn note(&mut self, now: std::time::Instant) -> Option<u64> {
        match self.last {
            Some(l) if now.saturating_duration_since(l) < self.every => {
                self.skipped += 1;
                None
            }
            _ => {
                self.last = Some(now);
                Some(std::mem::take(&mut self.skipped))
            }
        }
    }
}
const UDP_KEYED_LEN: usize = 17 + hyperstor_pki::seal::PING_MAC_LEN;

/// A keyed ping or answer.
fn keyed_ping(
    keys: &hyperstor_pki::seal::SealingKeys,
    id: u8,
    kind: [u8; 4],
    nonce: u64,
    node: u32,
) -> Option<[u8; UDP_KEYED_LEN]> {
    let mac = keys.ping_mac(id, &kind, nonce, node)?;
    let mut d = [0u8; UDP_KEYED_LEN];
    d[..4].copy_from_slice(&kind);
    d[4..12].copy_from_slice(&nonce.to_le_bytes());
    d[12..16].copy_from_slice(&node.to_le_bytes());
    d[16] = id;
    d[17..].copy_from_slice(&mac);
    Some(d)
}

/// The nonce and node of a keyed ping or answer of `kind` whose MAC
/// holds under a key of `keys`, with that key's id.
fn open_keyed_ping(
    keys: &hyperstor_pki::seal::SealingKeys,
    kind: [u8; 4],
    d: &[u8],
) -> Option<(u64, u32, u8)> {
    if d.len() != UDP_KEYED_LEN || d[..4] != kind {
        return None;
    }
    let nonce = u64::from_le_bytes(d[4..12].try_into().unwrap());
    let node = u32::from_le_bytes(d[12..16].try_into().unwrap());
    keys.ping_verify(d[16], &kind, nonce, node, &d[17..])
        .then_some((nonce, node, d[16]))
}
/// A peer that answers over TCP and not over UDP for this long is logged
/// once (an older build, or a firewall that drops UDP).
const TCP_ONLY_AFTER: Duration = Duration::from_secs(5);

/// How long a commit round's writes and flush may take before the device
/// is failed (I199). Before, a hung device held its reactor, so the node
/// went down; now the reactor goes on, and this ends the wait. Linux gives
/// an NVMe command 30 s before it aborts and retries it.
pub const IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Deferred blocks a shard holds before its next commit round applies
/// them in place, on the ring with the round's writes (I281).
const PENDING_BLOCKS: usize = 4096;

/// How long a read may wait for the device (D190): past it, the read is
/// abandoned and the primary serves it from a member, as it drops a
/// replica that doesn't answer in [`REPL_TIMEOUT`].
pub const READ_TIMEOUT: Duration = Duration::from_secs(2);

/// Reads in a row past [`READ_TIMEOUT`] that fail the device (D190): one
/// can be a burst of load, several in a row a device that stopped.
const READ_TIMEOUTS_TO_FAIL: u32 = 3;

/// How often a slow device reports it while it lasts (D543): the map
/// service forgets a report 3 s old.
const SLOW_REPORT_EVERY: Duration = Duration::from_secs(1);

/// How long a PG this device has left must stay clean, at one epoch,
/// before the device deletes its copy (D177): a map change back within it
/// finds the copy still there.
pub const STRAY_GRACE: Duration = Duration::from_secs(60);

/// How often a device reports its space to the map service (D156).
const SPACE_EVERY: Duration = Duration::from_secs(5);

/// A fence held this long is reported to the map service (I276): a
/// publish, fence to map, takes milliseconds.
const FENCE_STUCK: Duration = Duration::from_secs(1);

/// A PG whose primary has failed to peer this long is reported (I276).
const PEER_STUCK: Duration = Duration::from_secs(5);

/// How often a device reports its load to the leader (D218).
pub const PERF_EVERY: Duration = Duration::from_secs(5);
/// How often a node reports its network ports (26-networks.md §29.8).
pub const PORTS_EVERY: Duration = Duration::from_secs(10);

/// By (pool, PG, device): the connection pushes go over, and its users.
type OrderedConns = HashMap<(u32, u32, u32), (Conn, usize)>;

/// One user's share of the connection a PG's pushes to a device go over
/// ([`ShardState::order`]). A push carries an object as it was when read,
/// so a write sent after it must arrive after it: on another connection
/// (a second endpoint, or the device's address when its endpoint is down)
/// it could arrive first, and the push would undo it.
struct Ordered<'a> {
    st: &'a ShardState,
    k: (u32, u32, u32),
    conn: Conn,
}

impl Drop for Ordered<'_> {
    fn drop(&mut self) {
        let mut o = self.st.ordered.borrow_mut();
        if let Some((_, users)) = o.get_mut(&self.k) {
            *users -= 1;
            if *users == 0 {
                o.remove(&self.k);
            }
        }
    }
}

/// One backfill's bytes in its target's [`BACKFILL_BUDGET`], given back
/// once answered, or when the backfill gives up.
struct Held<'a> {
    st: &'a ShardState,
    target: u32,
    bytes: Cell<usize>,
}

impl Held<'_> {
    fn add(&self, n: usize) {
        self.bytes.set(self.bytes.get() + n);
        *self
            .st
            .backfill_bytes
            .borrow_mut()
            .entry(self.target)
            .or_default() += n;
    }

    fn release(&self) {
        let n = self.bytes.replace(0);
        let mut b = self.st.backfill_bytes.borrow_mut();
        if let Some(v) = b.get_mut(&self.target) {
            *v -= n;
            if *v == 0 {
                b.remove(&self.target);
            }
        }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

/// An object's key–value table goes in parts of about this many bytes, so
/// that no push exceeds the frame limit ([`hyperstor_proto::MAX_PAYLOAD`]).
pub const PUSH_PART_BYTES: usize = hyperstor_proto::MAX_PAYLOAD / 4;

/// A running node. Dropping it without [`NodeHandle::stop`] leaves the
/// threads running.
pub struct NodeHandle {
    /// Each shard's device id and metrics, for the admin port.
    pub metrics: Vec<(u32, Arc<metrics::ShardMetrics>)>,
    stops: Vec<Sender<()>>,
    threads: Vec<std::thread::JoinHandle<Result<Arc<dyn BlockDev>, String>>>,
}

impl NodeHandle {
    /// Whether a reactor thread has ended (failed or panicked).
    pub fn any_failed(&self) -> bool {
        self.threads.iter().any(|t| t.is_finished())
    }

    /// Waits for the reactor threads, which run until one fails; then
    /// stops the others and returns every result.
    pub fn stop_when_any_fails(self) -> Vec<Result<Arc<dyn BlockDev>, String>> {
        loop {
            if self.threads.iter().any(|t| t.is_finished()) {
                return self.stop();
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Stops every reactor and returns the shards' devices, for inspection.
    pub fn stop(self) -> Vec<Result<Arc<dyn BlockDev>, String>> {
        for s in &self.stops {
            let _ = s.send(());
        }
        self.threads
            .into_iter()
            .map(|t| t.join().unwrap_or_else(|_| Err("reactor panicked".into())))
            .collect()
    }
}

/// Starts a node: one reactor thread per shard.
pub fn start(cfg: NodeConfig) -> NodeHandle {
    let mut stops = Vec::new();
    let mut threads = Vec::new();
    let mut all_metrics = Vec::new();
    // Devices still opening: the node heartbeats once none is (I188).
    let opening = Arc::new(std::sync::atomic::AtomicUsize::new(cfg.shards.len()));
    let device_count = cfg.shards.len().max(1) as u64;
    let mut endpoints: std::collections::BTreeMap<u32, Vec<std::net::TcpListener>> =
        std::collections::BTreeMap::new();
    for (d, l) in cfg.endpoints {
        endpoints.entry(d).or_default().push(l);
    }
    for (i, sh) in cfg.shards.into_iter().enumerate() {
        let more = endpoints.remove(&sh.device_id).unwrap_or_default();
        let networks = cfg.networks.clone();
        let m = Arc::new(metrics::ShardMetrics::default());
        all_metrics.push((sh.device_id, m.clone()));
        let (tx, mut rx) = channel::<()>();
        stops.push(tx);
        let cpu = cfg.cpus.get(i).copied();
        let (node, meta, defer) = (cfg.node_id, cfg.meta.clone(), cfg.defer_max);
        let blocked = cfg.meta_blocked.clone();
        let spin = cfg.spin;
        let peer_timeout = cfg.peer_timeout;
        let scrub_interval = cfg.scrub_interval;
        let discard = !cfg.no_discard.contains(&sh.device_id);
        let no_digests = cfg.no_digests;
        let push_part_bytes = match cfg.push_part_bytes {
            0 => PUSH_PART_BYTES,
            n => n,
        };
        let partitions = cfg.partitions.clone();
        let stray_grace = match cfg.stray_grace {
            Duration::ZERO => STRAY_GRACE,
            g => g,
        };
        let commit_delays = cfg.commit_delays.clone();
        let mut kv_jobs = cfg.kv;
        if kv_jobs.sweep.is_zero() {
            kv_jobs.sweep = kv::SWEEP;
        }
        if kv_jobs.leftover.is_zero() {
            kv_jobs.leftover = kv::LEFTOVER;
        }
        if kv_jobs.collect.is_zero() {
            kv_jobs.collect = kv::COLLECT;
        }
        let ping_faults = cfg.pings.clone();
        let older = cfg.older.clone();
        let sealing = cfg.sealing.clone();
        let tls = cfg.tls.clone();
        let io_timeout = match cfg.io_timeout {
            Duration::ZERO => IO_TIMEOUT,
            t => t,
        };
        let read_timeout = match cfg.read_timeout {
            Duration::ZERO => READ_TIMEOUT,
            t => t,
        };
        // A set budget, or none: sized from the data, within this cap (D454).
        let (index_cache, index_cache_cap) = match cfg.index_cache {
            0 => (
                hyperstor_engine::shard::INDEX_CACHE,
                Some(index_cache_cap(device_count)),
            ),
            b => (b, None),
        };
        let perf_every = match cfg.perf_every {
            Duration::ZERO => std::env::var("HS_PERF_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .map_or(PERF_EVERY, Duration::from_millis),
            t => t,
        };
        let usage_every = match cfg.usage_every {
            Duration::ZERO => std::env::var("HS_PG_USAGE_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .map_or(Duration::from_secs(30), Duration::from_millis),
            t => t,
        };
        let opened = Opening(Some(opening.clone()));
        threads.push(
            std::thread::Builder::new()
                .name(format!("hs-reactor-{node}-{i}"))
                .spawn(move || {
                    if let Some(c) = cpu {
                        let _ = hyperstor_reactor::pin_to_cpu(c);
                    }
                    hyperstor_reactor::set_spin(spin);
                    // For measurements only (HS5b): the window as a ceiling
                    // the reactor adapts under.
                    hyperstor_reactor::set_spin_adaptive(
                        std::env::var_os("HS_SPIN_ADAPTIVE").is_some_and(|v| v == "1"),
                    );
                    let may_format = sh.device.formats_itself();
                    let kind = sh.device.kind();
                    // A block device's drive is read for the leader (D220).
                    let drive_path = match &sh.device {
                        DeviceSpec::File { path, .. }
                            if std::fs::metadata(path).is_ok_and(|m| {
                                std::os::unix::fs::FileTypeExt::is_block_device(&m.file_type())
                            }) =>
                        {
                            Some(path.clone())
                        }
                        _ => None,
                    };
                    let dev = sh.device.open().map_err(|e| e.to_string())?;
                    let d2 = dev.clone();
                    block_on(async move {
                        let began = std::time::Instant::now();
                        let st = ShardState::open(
                            node,
                            sh.device_id,
                            sh.listener.local_addr().ok(),
                            may_format,
                            d2,
                            meta,
                            defer,
                            blocked.clone(),
                            m,
                            tls.clone(),
                        )
                        .await?;
                        st.note_opened().await;
                        st.no_digests.set(no_digests);
                        st.push_part_bytes.set(push_part_bytes);
                        *st.partitions.borrow_mut() = partitions.map(|p| (node, p));
                        *st.older.borrow_mut() = older.map(|o| (node, o));
                        *st.sealing.borrow_mut() = sealing;
                        st.tls_follows.set(
                            tls.as_ref()
                                .map_or(0, hyperstor_client::process_generation_of),
                        );
                        *st.tls.borrow_mut() = tls;
                        *st.commit_delays.borrow_mut() = commit_delays;
                        let no_udp = ping_faults.as_ref().is_some_and(|f| f.no_udp(node));
                        *st.ping_faults.borrow_mut() = ping_faults;
                        st.io_timeout.set(io_timeout);
                        st.read_timeout.set(read_timeout);
                        st.kind.set(kind);
                        *st.networks.borrow_mut() = networks;
                        // Before any commit: the free space is queued too,
                        // unless it was discarded before the stop (D545).
                        st.shard.get_mut().await.set_discard(discard);
                        if discard && st.shard.get().await.opened_clean() {
                            eprintln!(
                                "hyperstord: device {}: its free space was discarded before it \
                                 stopped; only what the log freed since is discarded (D545)",
                                st.me
                            );
                        }
                        st.shard.get_mut().await.set_index_cache(index_cache);
                        st.index_cache_cap.set(index_cache_cap);
                        st.size_index_cache().await;
                        let l = TcpListener::from_std(sh.listener);
                        let udp = if no_udp {
                            Err(std::io::Error::other("test hook"))
                        } else {
                            l.local_addr().and_then(UdpSocket::bind)
                        };
                        match udp {
                            Ok(u) => {
                                let u = Rc::new(u);
                                *st.udp.borrow_mut() = Some(u.clone());
                                spawn(st.clone().udp_pings(u, node));
                            }
                            Err(e) => eprintln!(
                                "hyperstord: device {}: no UDP for pings ({e}); peers ping it over TCP",
                                sh.device_id
                            ),
                        }
                        eprintln!(
                            "hyperstord: device {} open in {} ms",
                            sh.device_id,
                            began.elapsed().as_millis()
                        );
                        if let Some(note) = legacy_index_note(st.format.get()) {
                            eprintln!("hyperstord: device {}: {note}", sh.device_id);
                        }
                        let all_open = opened.0.clone().unwrap();
                        drop(opened);
                        spawn(st.clone().stall_watch());
                        spawn(st.clone().committer());
                        spawn(st.deadlines.clone().ticker());
                        spawn(st.clone().follow_map());
                        spawn(st.clone().splitter());
                        spawn(st.clone().heartbeat(node, all_open));
                        spawn(st.clone().space());
                        spawn(st.clone().stuck());
                        if !peer_timeout.is_zero() {
                            spawn(st.clone().peer_watch(node, peer_timeout));
                        }
                        spawn(st.clone().backfiller());
                        spawn(st.clone().strays(stray_grace));
                        spawn(st.clone().scrubbers(scrub_interval));
                        spawn(st.clone().dedup_passes());
                        spawn(st.clone().govern());
                        spawn(st.clone().asked_scrubs());
                        spawn(st.clone().checkpoint_scrub(scrub_interval));
                        if discard {
                            spawn(st.clone().discarder());
                        }
                        if !kv_jobs.off {
                            spawn(st.clone().kv_ranges(kv_jobs));
                            spawn(st.clone().kv_sweeps(kv_jobs.collect));
                        }
                        // A payload region is registered now, before
                        // the reactor serves: not by its first session.
                        if let Ok(a) = l.local_addr()
                            && let Some(class) = hyperstor_client::rdma_class(&st.map(), a.ip())
                        {
                            hyperstor_client::rpc::verbs::warm(a.ip(), class, true);
                        }
                        spawn(st.clone().accept(l));
                        // The same reactor answers on each endpoint (D207),
                        // and its pings there (D210).
                        for l in more {
                            if !no_udp
                                && let Ok(u) = l.local_addr().and_then(UdpSocket::bind)
                            {
                                spawn(st.clone().udp_pings(Rc::new(u), node));
                            }
                            if let Ok(a) = l.local_addr()
                                && let Some(class) =
                                    hyperstor_client::rdma_class(&st.map(), a.ip())
                            {
                                hyperstor_client::rpc::verbs::warm(a.ip(), class, true);
                            }
                            spawn(st.clone().accept(TcpListener::from_std(l)));
                        }
                        spawn(st.clone().gauges());
                        spawn(st.clone().size_leaves());
                        spawn(st.clone().usage(usage_every));
                        *st.drive.borrow_mut() =
                            Some(drive::watch(sh.device_id, drive_path, cpu));
                        spawn(st.clone().perf(perf_every));
                        // One device's thread reports the node's ports, every
                        // 10 s (HS_PORTS_MS for tests).
                        if i == 0 {
                            let every = std::env::var("HS_PORTS_MS")
                                .ok()
                                .and_then(|v| v.parse().ok())
                                .map_or(PORTS_EVERY, Duration::from_millis);
                            spawn(st.clone().port_report(node, every));
                            spawn(st.clone().host_report(node));
                        }
                        spawn(st.clone().unauthenticated_report());
                        rx.recv().await;
                        Ok::<(), String>(())
                    })?;
                    Ok(dev)
                })
                .expect("spawn reactor thread"),
        );
    }
    NodeHandle {
        metrics: all_metrics,
        stops,
        threads,
    }
}

/// Counts a device out of those still opening when dropped: once open,
/// or when it couldn't be (its reactor's thread then ends).
struct Opening(Option<Arc<std::sync::atomic::AtomicUsize>>);

impl Drop for Opening {
    fn drop(&mut self) {
        if let Some(n) = self.0.take() {
            n.fetch_sub(1, std::sync::atomic::Ordering::Release);
        }
    }
}

type CommitResult = Result<Committed, String>;

/// One reactor's state.
struct ShardState {
    me: u32,
    shard: shard_cell::ShardCell,
    /// The shard's device, which commits write through (I199).
    dev: Arc<dyn BlockDev>,
    /// `NodeConfig::io_timeout`, resolved.
    io_timeout: Cell<Duration>,
    /// The data networks this node sends on (D207).
    networks: RefCell<Vec<String>>,
    /// For choosing among a peer's endpoints (D208).
    path_rng: RefCell<rand::rngs::SmallRng>,
    /// `NodeConfig::read_timeout`, resolved.
    read_timeout: Cell<Duration>,
    /// The most the index cache may be sized to from the data (D454);
    /// `None` when `--index-cache-mib` set it.
    index_cache_cap: Cell<Option<u64>>,
    /// Reads in a row that took over `read_timeout` (D190).
    read_timeouts: Cell<u32>,
    /// Reads keep taking over the read timeout: reported to the map
    /// service, which decides whether to fail the device (D543); cleared by
    /// a read in time. When it was last reported.
    slow: Cell<Option<Option<std::time::Instant>>>,
    /// What the device is, reported with its space (D178).
    kind: Cell<hyperstor_meta::DeviceKind>,
    /// The device's shard format, 1 to 7 (D274, D452; 7 once a pool with
    /// dedup lets it hold references), reported with its space.
    format: Cell<u8>,
    /// Dedup's pass and the lookups this node answers (34-dedup.md
    /// §37.10.3).
    dedup: dedup::State,
    /// The test hook of `NodeConfig::commit_delays`.
    commit_delays: RefCell<Option<Arc<faults::CommitDelays>>>,
    /// The test hook of `NodeConfig::pings`.
    ping_faults: RefCell<Option<Arc<faults::Pings>>>,
    client: Rc<Client>,
    queue: RefCell<Vec<(OpList, OneSender<CommitResult>)>>,
    committer: RefCell<Option<Waker>>,
    /// Per-PG replication sequence numbers (primary side).
    seqs: RefCell<HashMap<(u32, u32), u64>>,
    /// Connections to replicas, by address.
    /// Connections to peers, one live each (I184).
    peers: hyperstor_client::rpc::Pool,
    /// Connections that carry only pings, one live each per peer (I187):
    /// on the peer's data connection a ping waits behind every push and
    /// replication queued before it, and liveness should not depend on how
    /// much data is on its way.
    pings: hyperstor_client::rpc::Pool,
    /// This device's socket for pings over UDP (D185), at its TCP port's
    /// number; none if it couldn't be bound, and peers then ping it over
    /// TCP only.
    udp: RefCell<Option<Rc<UdpSocket>>>,
    /// This device's UDP pings in flight: nonce -> (path pinged, sent,
    /// the node there).
    udp_pings: RefCell<HashMap<u64, (SocketAddr, std::time::Instant, u32)>>,
    /// When each path last answered one of them in time.
    udp_pongs: RefCell<HashMap<SocketAddr, std::time::Instant>>,
    /// The addresses whose connections this device served without a
    /// certificate (D373): how many, and when last. Reported to the map
    /// service ([`ShardState::unauthenticated_report`]).
    unauthenticated: RefCell<HashMap<std::net::IpAddr, (u32, std::time::Instant)>>,
    /// Handshakes that failed, logged once a minute (#519).
    tls_failed: RefCell<Quieted>,
    batches: Cell<u64>,
    /// Backfills this primary is running: (pool, pg, target) -> whether a
    /// write or push to the target failed meanwhile (the copy may then be
    /// incomplete, so the backfill starts over).
    backfills: RefCell<HashMap<(u32, u32, u32), bool>>,
    /// Backfills that failed in a row, and when each may try again
    /// ([`backfill_retry_after`], I531).
    backfill_retry: RefCell<HashMap<(u32, u32, u32), Retry>>,
    /// Peers' light `Digests` and `Holds` being answered now
    /// ([`INDEX_ANSWERS`], I531).
    answering: Cell<usize>,
    /// The engine's index reads (count, nanoseconds) when the stall
    /// watch last looked: a "reactor held" line says how many it made
    /// meanwhile (R0).
    index_seen: Cell<Option<(u64, u64)>>,
    /// Bytes of backfill pushes on the wire, by target device
    /// ([`BACKFILL_BUDGET`]).
    backfill_bytes: RefCell<HashMap<u32, usize>>,
    /// The connection that carries a PG's pushes to a device while any go
    /// on, and how many users it has ([`Ordered`]): its writes to that
    /// device take it too, so none overtakes a push.
    ordered: RefCell<OrderedConns>,
    /// Objects of PGs this device is being filled with that were written
    /// lately, by which served connections and when ([`Self::overtaken`]).
    written_over: RefCell<HashMap<ObjKey, Vec<(u64, std::time::Instant)>>>,
    /// The PG epochs a push was refused in for it, logged once each.
    overtaken_told: RefCell<HashSet<(u32, u32, u64)>>,
    /// Numbers the connections served.
    served: Cell<u64>,
    /// Best-effort writes still in flight to each backfill target.
    fill_inflight: RefCell<HashMap<(u32, u32, u32), u32>>,
    /// Backfill targets whose copy is complete (or being reported): every
    /// write must reach them from now on, because the map service may make
    /// them acting members at any moment.
    required: RefCell<std::collections::HashSet<(u32, u32, u32)>>,
    /// Until when this reactor may serve PG I/O (its map lease, 04-decisions.md
    /// D42); none before the first heartbeat answer.
    lease_until: Cell<Option<std::time::Instant>>,
    /// PGs fenced by the map service, with the map epoch that lifts each.
    fenced: RefCell<HashMap<(u32, u32), u64>>,
    /// When each fence was last raised (I276).
    fenced_at: RefCell<HashMap<(u32, u32), std::time::Instant>>,
    /// PGs this device is primary of that failed to peer: the first and
    /// the latest failure; gone once one peers (I276).
    unpeered: RefCell<HashMap<(u32, u32), (std::time::Instant, std::time::Instant)>>,
    /// PGs paused while this device splits them, until the map flips them
    /// (24-pools-and-devices.md §27.5, D187), with the PG epoch the split
    /// was last reported at (0: not yet).
    splitting: RefCell<HashMap<(u32, u32), u64>>,
    /// Writes accepted as primary and not yet answered, per PG.
    pg_inflight: RefCell<HashMap<(u32, u32), u32>>,
    /// Files' fences as this primary knows them (D483), by the fence's
    /// key: the PG epoch they were read at, the version, and whether the
    /// cut is done. Read from the engine at a write's first look, set by
    /// fences as they take a version, and read again at another epoch:
    /// what a write checks with no wait before it is queued.
    fences: RefCell<HashMap<ObjKey, (u64, u64, bool)>>,
    /// The test hook of `NodeConfig::meta_blocked`.
    blocked: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// The test hook of `NodeConfig::no_digests`.
    no_digests: Cell<bool>,
    /// Pools with a scrubber running on this device.
    scrubbing: RefCell<HashSet<u32>>,
    /// PGs the map service asked to scrub ahead of their turn (D229,
    /// D230), whether deep; and the PGs being scrubbed now, so the pass
    /// and these never scrub one twice at once.
    scrub_asked: RefCell<BTreeMap<(u32, u32), bool>>,
    scrubbing_pgs: RefCell<HashSet<(u32, u32)>>,
    /// `NodeConfig::push_part_bytes`, resolved.
    push_part_bytes: Cell<usize>,
    /// Objects a deep scrub found damaged (a block failed its CRC), until a
    /// push replaces them; reported with the digest [`DAMAGED`].
    damaged: RefCell<HashSet<ObjKey>>,
    /// Objects being read for a push on the ring (I257): how many such
    /// reads, and how many writes to each were queued; a read that saw a
    /// write queued meanwhile is planned again.
    watched: RefCell<HashMap<ObjKey, (u32, u64)>>,
    /// Objects an operation list is being decided for (`exec`).
    exec_locks: RefCell<HashSet<ObjKey>>,
    /// Reads served in transactions, per range object (D446).
    read_marks: RefCell<read_marks::ReadMarks>,
    /// Key–value ranges written since their size was last looked at
    /// (25-kv-ranges.md §28.7).
    kv_written: RefCell<HashSet<ObjKey>>,
    /// Key–value ranges with a job running here.
    kv_jobs: RefCell<HashSet<u128>>,
    /// Key–value ranges written since they were last swept (§35.6).
    kv_dirty: RefCell<HashSet<u128>>,
    /// Volume leases of the headers this device is primary of (06-metadata.md
    /// §9, D75): the holder, until when it holds the lease, and the PG
    /// epoch that was decided at. The holder is in the header too; the
    /// expiry is kept only here, so a renewal writes nothing.
    leases: RefCell<HashMap<ObjKey, (u64, std::time::Instant, u64)>>,
    /// Deadlines on the I/O path (`REPL_TIMEOUT`).
    deadlines: Rc<Deadlines>,
    /// Replicas reported too slow: (pool, pg, PG epoch, device).
    slow_reported: RefCell<HashSet<(u32, u32, u64, u32)>>,
    /// The engine can no longer write this device (an I/O error poisoned
    /// it): nothing is served, and the map service is told (`heartbeat`).
    failed: Cell<bool>,
    /// The map epoch the map service noted the failure at. A map past it
    /// with the device in again (an operator's `in`, which clears the
    /// failure) is told again: the shard stays failed until the node
    /// restarts, and in placement no backfill to it can finish (I608).
    failure_reported: Cell<Option<u64>>,
    /// Lease holders waiting for news of a header (`Watch`, D103).
    watches: RefCell<HashMap<ObjKey, Vec<Watcher>>>,
    /// Snapshots waiting for a header's holder to quiesce: the token, the
    /// snapshot's wait for the drain, and the holder's wait to resume.
    quiesce: RefCell<HashMap<ObjKey, Quiesce>>,
    /// The test hook of `NodeConfig::partitions`, with this node's id.
    partitions: RefCell<Option<(u32, Arc<faults::Partitions>)>>,
    /// The test hook of `NodeConfig::older`, with this node's id.
    older: RefCell<Option<(u32, Arc<faults::Older>)>>,
    /// The node's sealing keys (`NodeConfig::sealing`).
    sealing: RefCell<Option<Arc<sealing::Sealing>>>,
    /// The node's data-path identity (`NodeConfig::tls`).
    tls: RefCell<Option<hyperstor_client::rpc::TlsIdentity>>,
    /// The generation of the process's identity `tls` is, while it
    /// follows it (`hyperstor_client::reload_process_identity`): a
    /// renewed certificate is answered and called with from the next
    /// tick, without a restart. 0: it doesn't follow it.
    tls_follows: Cell<u64>,
    /// Objects the last scrub of each PG left unresolved, as reported.
    inconsistent: RefCell<HashMap<(u32, u32), u32>>,
    /// PGs this device has peered as primary (I61): the PG epoch, and
    /// whether peering is done (`false`: a request is peering it now).
    peered: RefCell<HashMap<(u32, u32), (u64, bool)>>,
    /// Cache-pool PGs (D45, D188), with the generation this device last
    /// served each at, as kept on the device ([`cache_gens_key`]). Serving
    /// one at another generation first drops what this device holds of
    /// it: a member joined without the data, so this copy may be older
    /// than writes made elsewhere meanwhile, and a cache may lose data but
    /// must never serve stale data. A split, its moves (backfilled) and a
    /// restart leave the generation, and so the data.
    cache_gens: RefCell<HashMap<(u32, u32), u64>>,
    /// Counters for the admin port (`metrics`).
    metrics: Arc<metrics::ShardMetrics>,
    /// This window's load, for the leader (`perf`, D218).
    heat: heat::Heat,
    /// The background I/O governor (D573–D575, #746).
    governor: governor::Governor,
    /// The drive's latest reading (`drive::watch`), if it has one.
    drive: RefCell<Option<drive::Cell>>,
}

/// Coarse deadlines for the I/O path: one ticker per reactor wakes them
/// every `TICK`. A reactor timer is an io_uring timeout, one submission
/// per request that stays in the kernel until it fires; at thousands of
/// writes a second that cost about 3% of write throughput.
#[derive(Default)]
struct Deadlines {
    next: Cell<u64>,
    waiting: RefCell<std::collections::BTreeMap<(std::time::Instant, u64), Waker>>,
}

impl Deadlines {
    const TICK: Duration = Duration::from_millis(50);

    /// Resolves at `at`, or up to a tick later.
    fn at(&self, at: std::time::Instant) -> Expiry<'_> {
        let id = self.next.get();
        self.next.set(id + 1);
        Expiry {
            d: self,
            key: (at, id),
            registered: false,
        }
    }

    async fn ticker(self: Rc<Self>) {
        loop {
            sleep(Self::TICK).await;
            let now = std::time::Instant::now();
            let due: Vec<Waker> = {
                let mut w = self.waiting.borrow_mut();
                let later = w.split_off(&(now, u64::MAX));
                std::mem::replace(&mut *w, later).into_values().collect()
            };
            for w in due {
                w.wake();
            }
        }
    }
}

struct Expiry<'a> {
    d: &'a Deadlines,
    key: (std::time::Instant, u64),
    registered: bool,
}

impl Future for Expiry<'_> {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<()> {
        if std::time::Instant::now() >= self.key.0 {
            return Poll::Ready(());
        }
        self.d
            .waiting
            .borrow_mut()
            .insert(self.key, cx.waker().clone());
        self.registered = true;
        Poll::Pending
    }
}

impl Drop for Expiry<'_> {
    fn drop(&mut self) {
        if self.registered {
            self.d.waiting.borrow_mut().remove(&self.key);
        }
    }
}

/// How long a holder stays held for a consistency group's snapshot
/// before it resumes by itself.
pub const HOLD_AT_MOST: Duration = Duration::from_secs(5);

/// A chunk's name without a branch: lineage (16 bytes) and index (8).
const CHUNK_NAME_LEN: usize = 24;

/// How long a snapshot waits for an attached volume's holder to quiesce
/// before it is abandoned (10-volumes.md §10.3).
pub const QUIESCE_WITHIN: Duration = Duration::from_secs(2);

/// A holder's pending watch: answered with an event and a token.
type Watcher = OneSender<(u8, u64)>;

/// A snapshot waiting on a holder (`ShardState::quiesce`).
struct Quiesce {
    token: u64,
    /// The identities yet to drain: the holder's and its delegates'
    /// (D151).
    pending: Vec<u64>,
    drained: Option<OneSender<()>>,
    resume: Vec<OneSender<()>>,
}

/// How long a primary waits for a replica to answer a replicated change
/// before reporting it too slow for the PG (04-decisions.md D91).
pub const REPL_TIMEOUT: Duration = Duration::from_secs(2);
/// How long after a write over one connection a push of its object over
/// another is refused ([`ShardState::overtaken`]): longer than a push may
/// take ([`CALL_TIMEOUT`]).
const OVERTAKEN_FOR: Duration = Duration::from_secs(15);

/// The most objects a scrub's second look holds against writes (I506):
/// a PG whose copies differ in more is compared without holding the rest.
const SCRUB_HOLD_MAX: usize = 64;

/// The code a failed commit is answered with: a shard out of space is
/// `NoSpace` (clients report it as such, `hyperstor-ublk` as `ENOSPC`);
/// anything else is `Io`. Commit errors travel as text (`CommitResult`).
fn commit_code(e: &str) -> Code {
    if e == OpError::NoSpace.to_string() {
        Code::NoSpace
    } else {
        Code::Io
    }
}

fn blocklisted(map: &ClusterMap) -> Msg {
    err(
        Code::Blocklisted,
        map,
        "this client instance is blocklisted",
    )
}

/// The refusal for a request from `instance` under lease identity `lease`
/// (D150), if either is blocklisted: the whole client, or that lease.
/// Peers (instance 0) are never refused: a primary decides for its
/// replicas, which get its forwarded requests with the client's identity.
fn fenced(map: &ClusterMap, instance: u64, lease: u64) -> Option<Msg> {
    if instance == 0 || map.blocklist.is_empty() {
        None
    } else if map.blocked(instance) {
        Some(blocklisted(map))
    } else if map.blocked(lease) {
        Some(err(Code::Fenced, map, "this lease identity is blocklisted"))
    } else {
        None
    }
}

/// The most capabilities one connection keeps: a client's mounts on one
/// reactor. Why a bound: each is memory a client makes the node hold.
const CAPABILITIES_MAX: usize = 4096;

/// Seconds since 1970, for capabilities' expiry.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The lineage and branch of a dataset's chunk: a volume's
/// (`heat::volume_of`) or a file's, in the `fs` namespace (D482).
fn dataset_chunk(key: &WireKey) -> Option<(u128, u32)> {
    if key.ns == hyperstor_placement::NS_FS
        && let Some((c, branch)) = hyperstor_placement::FileChunk::parse(&key.name)
    {
        return Some((c.lineage, branch));
    }
    heat::volume_of(&key.name)
}

/// Whether a connection holding `caps`, with a certificate of `role` if
/// it showed one, may read, or with `write` change, the object `key` in a
/// pool that requires capabilities (D371): a chunk of a lineage's branch
/// (`heat::volume_of`) that one of them grants, for writing if it
/// writes, and not expired; or, for the cluster's own services (storage
/// nodes' key-value jobs, map service members, metadata servers), any
/// object that is no dataset's chunk, such as their tables (D479). A
/// dedup content object is read by whoever may use the pool: its 256-bit
/// keyed id, which only a reference gives, is what grants it (D505); it
/// is written only by those services. Else why not.
fn allowed(
    caps: &[Capability],
    role: Option<hyperstor_pki::Role>,
    key: &WireKey,
    write: bool,
    now_unix: u64,
) -> Result<(), String> {
    use hyperstor_pki::Role;
    if key.ns == hyperstor_proto::NS_CAS {
        if !write || matches!(role, Some(Role::Node | Role::Meta | Role::Fsmeta)) {
            return Ok(());
        }
        return Err("content objects are written by the cluster's services alone".into());
    }
    let Some((lineage, branch)) = dataset_chunk(key) else {
        if matches!(role, Some(Role::Node | Role::Meta | Role::Fsmeta)) {
            return Ok(());
        }
        return Err("this pool requires capabilities, and the object is no dataset's chunk".into());
    };
    let Some(c) = caps
        .iter()
        .find(|c| (c.lineage, c.branch) == (lineage, branch))
    else {
        return Err(format!(
            "no capability shown for lineage {lineage:032x} branch {branch}"
        ));
    };
    if c.expires_unix <= now_unix {
        return Err(format!("the capability expired at {}", c.expires_unix));
    }
    if write && !c.access.allows(Access::ReadWrite) {
        return Err("the capability is read-only".into());
    }
    Ok(())
}

/// Why a write to `key` is refused, if it is a chunk of a volume whose
/// `readonly` property is on (D420).
fn read_only(map: &ClusterMap, key: &WireKey) -> Option<String> {
    if map.readonly.is_empty() {
        return None;
    }
    let (lineage, branch) = heat::volume_of(&key.name)?;
    map.readonly.contains(&(lineage, branch)).then(|| {
        format!("the volume of lineage {lineage:032x} branch {branch} is read-only (readonly=on)")
    })
}

fn err(code: Code, map: &ClusterMap, detail: impl Into<String>) -> Msg {
    Msg::Error {
        code,
        map_epoch: map.epoch,
        detail: detail.into(),
    }
}

/// What light scrub does about one object, given each acting member's
/// digest of it (this device's first; `None`: the member lacks it).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Verdict {
    Agree,
    /// Push this copy to these members (indexes into the digests).
    Repair(Vec<usize>),
    /// This copy is outvoted (or damaged): fetch member `from`'s, which a
    /// majority holds, then push it to the members in `fix`.
    Pull {
        from: usize,
        fix: Vec<usize>,
    },
    /// No majority agrees on a copy: report, don't guess.
    Unresolved,
}

fn verdict(digests: &[Option<u64>]) -> Verdict {
    let mine = digests[0];
    if digests.iter().all(|d| *d == mine) {
        return Verdict::Agree;
    }
    let with_me = digests.iter().filter(|d| **d == mine).count();
    if with_me * 2 > digests.len() {
        return Verdict::Repair((1..digests.len()).filter(|i| digests[*i] != mine).collect());
    }
    for (from, d) in digests.iter().enumerate().skip(1) {
        if digests.iter().filter(|x| *x == d).count() * 2 > digests.len() {
            let fix = (1..digests.len()).filter(|i| digests[*i] != *d).collect();
            return Verdict::Pull { from, fix };
        }
    }
    Verdict::Unresolved
}

/// Each member's digest of `key`. A damaged copy gets a value of its own,
/// so it never agrees with another copy, damaged or not, and can't be part
/// of a majority.
fn row(table: &[HashMap<ObjKey, u64>], key: &ObjKey) -> Vec<Option<u64>> {
    table
        .iter()
        .enumerate()
        .map(|(i, m)| {
            m.get(key).map(|d| {
                if *d == DAMAGED {
                    u64::MAX - i as u64
                } else {
                    *d
                }
            })
        })
        .collect()
}

/// [`verdict`] on each member's digest of `key`, then, where no majority
/// decides, the rule for damage (09-replication.md §8.5): copies that
/// failed their CRCs on a deep read are repaired from the sound copies
/// when every other copy is sound and they all agree. In a pool of two
/// copies, one damaged, no majority can form, yet the sound copy is
/// known good (I500). A copy missing, or sound copies that differ, still
/// leave it unresolved.
fn scrub_verdict(table: &[HashMap<ObjKey, u64>], key: &ObjKey) -> Verdict {
    let v = verdict(&row(table, key));
    if v != Verdict::Unresolved {
        return v;
    }
    let copies: Vec<Option<u64>> = table.iter().map(|m| m.get(key).copied()).collect();
    let damaged: Vec<usize> = (0..copies.len())
        .filter(|i| copies[*i] == Some(DAMAGED))
        .collect();
    let mut sound = copies
        .iter()
        .enumerate()
        .filter(|(_, d)| **d != Some(DAMAGED));
    let Some((from, good)) = sound.next() else {
        return v;
    };
    if damaged.is_empty() || good.is_none() || !sound.all(|(_, d)| d == good) {
        return v;
    }
    let fix: Vec<usize> = damaged.into_iter().filter(|i| *i != 0).collect();
    if from == 0 {
        Verdict::Repair(fix)
    } else {
        Verdict::Pull { from, fix }
    }
}

/// How often a scrubber looks again at a pool with scrub off, and the
/// supervisor for pools new to the map.
const SCRUB_RECHECK: Duration = Duration::from_secs(30);

/// What scrub's check of holes (D223) found in a PG.
#[derive(Debug, Default)]
struct HoleCheck {
    /// Objects with blocks of zeros where another copy has holes.
    found: u32,
    repaired: u32,
    /// Of those, the ones it couldn't decide.
    undecided: u32,
    /// Why it was skipped; empty when it ran.
    skipped: String,
}

/// Whether a PG last scrubbed deep at `deep_at` (Unix seconds, 0: never)
/// is due a deep scrub at `now`, scrubbed every `every` and deep every
/// `deep_every` scrubs. Half an interval early, so a pass that starts a
/// little sooner than the last doesn't put it off by a whole pass.
/// Most blocks of one discard batch (D275): 256 MiB, held out of the
/// allocator while the batch runs.
const DISCARD_BATCH: u64 = 256 << 20 >> 12;
/// How often a device looks for freed blocks to discard, between
/// batches, and after a failed discard.
const DISCARD_EVERY: Duration = Duration::from_secs(1);
const DISCARD_PAUSE: Duration = Duration::from_millis(10);
const DISCARD_RETRY: Duration = Duration::from_secs(60);
/// At most this often a device names its checkpoint again so that what
/// the checkpoint freed can be discarded, on the way to a clean superblock
/// (D545): a superblock written and flushed each time.
const DISCARD_SEAL_EVERY: Duration = Duration::from_secs(30);

/// Whether `e` says the device takes no discards at all, rather than that
/// one failed.
fn discards_unsupported(e: &std::io::Error) -> bool {
    // Linux's EOPNOTSUPP (no discard, no hole punching) and ENOTTY (not a
    // block device after all).
    const EOPNOTSUPP: i32 = 95;
    const ENOTTY: i32 = 25;
    e.kind() == std::io::ErrorKind::Unsupported
        || matches!(e.raw_os_error(), Some(EOPNOTSUPP) | Some(ENOTTY))
}

/// How often a device reads its checkpoint pages (D269): the shortest
/// deep scrub period of the pools that scrub, `None` while none does.
/// `every` replaces each pool's interval, as for PG scrubs.
fn checkpoint_scrub_period(map: &ClusterMap, every: Duration) -> Option<Duration> {
    map.pools
        .values()
        .map(|p| p.scrub)
        .filter(|s| s.hours > 0)
        .map(|s| {
            let interval = if every.is_zero() {
                Duration::from_secs(s.hours as u64 * 3600)
            } else {
                every
            };
            interval * s.deep_every.max(1) as u32
        })
        .min()
}

/// When a scrubber's PGs are due: each a step after the one before was
/// due, not after its scrub ended, so the scrubs' own time counts inside
/// the interval (#804).
struct ScrubPace {
    /// When the last PG was due.
    due: std::time::Instant,
}

impl ScrubPace {
    fn new(now: std::time::Instant) -> ScrubPace {
        ScrubPace { due: now }
    }

    /// How long from `now` until the next PG is due, `step` after the
    /// last: none while scrubs run late, until they have caught up. At
    /// most `every`, the interval, is caught up on: past that the device
    /// can't keep to it, and there is nothing to gain from a longer debt.
    fn wait(&mut self, now: std::time::Instant, step: Duration, every: Duration) -> Duration {
        self.due += step;
        if let Some(oldest) = now.checked_sub(every) {
            self.due = self.due.max(oldest);
        }
        self.due.saturating_duration_since(now)
    }
}

fn deep_due(deep_at: u64, now: u64, every: Duration, deep_every: u8) -> bool {
    let deep = every * deep_every.max(1) as u32;
    deep_at == 0 || Duration::from_secs(now.saturating_sub(deep_at)) + every / 2 >= deep
}

/// The wall clock in Unix seconds.
fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// An operation list as `version` decodes it: builds from before D279
/// don't know checksummed writes, nor those from before D357 ranges to
/// zero.
fn decode_ops_as(version: u16, payload: &[u8]) -> Option<Vec<WireOp>> {
    let ops = decode_ops(payload).ok()?;
    let known = |o: &WireOp| match o {
        WireOp::WriteCrcs { .. } => version >= hyperstor_proto::WRITE_CRCS_VERSION,
        WireOp::ZeroRange { .. } => version >= hyperstor_proto::ZERO_RANGE_VERSION,
        o if o.is_transactional() => version >= hyperstor_proto::TXN_VERSION,
        WireOp::Refer { .. } | WireOp::AssertRevision(_) => {
            version >= hyperstor_proto::REFS_VERSION
        }
        _ => true,
    };
    ops.iter().all(known).then_some(ops)
}

/// Checks the CRCs of an operation list's checksummed writes against
/// their data (D279): the answer to send if one is unaligned or doesn't
/// match.
fn check_write_crcs(ops: &[WireOp]) -> Result<(), (Code, &'static str)> {
    for o in ops {
        if let WireOp::WriteCrcs { off, data, crcs } = o {
            if !off.is_multiple_of(4096) || !data.len().is_multiple_of(4096) {
                return Err((Code::Invalid, "a checksummed write is not whole blocks"));
            }
            if verify_crcs(data, crcs).is_err() {
                return Err((Code::Checksum, "payload checksum"));
            }
        }
    }
    Ok(())
}

/// Whether a list holds a range to zero, which only a client sends a
/// primary (D357): the primary sends its replicas what it decided, so a
/// list that reaches anything else with one is refused.
fn has_zero_range(ops: &[WireOp]) -> bool {
    ops.iter().any(|o| matches!(o, WireOp::ZeroRange { .. }))
}

/// What a primary sends its replicas for a client's [`WireOp::ZeroRange`]
/// on the volume chunk version `okey` (D357, D358), as `sh` holds it now:
/// the range dropped from the version, if it exists or an earlier effect
/// of the list made it; with `fill`, zeros written over the blocks another
/// version or branch of the chunk holds, so they read as zeros rather than
/// as theirs. A range of a chunk version nothing holds needs nothing.
fn zero_range_effects(
    sh: &hyperstor_engine::Shard,
    okey: &ObjKey,
    made: bool,
    off: u64,
    len: u64,
    fill: bool,
) -> Result<Vec<WireOp>, &'static str> {
    const B: u64 = hyperstor_engine::BLOCK as u64;
    if okey.ns != Namespace::Vol || okey.name.len() < CHUNK_NAME_LEN {
        return Err("a range to zero is a volume chunk's");
    }
    if !off.is_multiple_of(B) || !len.is_multiple_of(B) {
        return Err("a range to zero is not whole blocks");
    }
    let mut out = Vec::new();
    if made || sh.stat(okey).is_some() {
        out.push(WireOp::Zero { off, len });
    }
    if fill {
        for (lb, n) in sh.held_elsewhere(okey, CHUNK_NAME_LEN, off / B, len / B) {
            let data = vec![0u8; (n * B) as usize];
            out.push(WireOp::WriteCrcs {
                off: lb * B,
                crcs: block_crcs(&data),
                data,
            });
        }
    }
    Ok(out)
}

/// The CRC32C of a 4 KiB block of zeros.
fn zero_block_crc() -> u32 {
    static CRC: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *CRC.get_or_init(|| hyperstor_proto::block_crcs(&[0u8; 4096])[0])
}

/// Which of a checksummed write's whole blocks are zeros, or `None` if
/// none is: a block is when its CRC is the zero block's and every byte is
/// zero (34-dedup.md §37.4 A). The CRCs came with the data and were
/// checked, so a block whose CRC differs needs no look at its bytes.
fn zero_blocks(data: &[u8], crcs: &[u32]) -> Option<Vec<bool>> {
    let z = zero_block_crc();
    if !crcs.contains(&z) {
        return None;
    }
    let zeros: Vec<bool> = data
        .chunks(4096)
        .zip(crcs)
        .map(|(b, c)| *c == z && b.len() == 4096 && b.iter().all(|x| *x == 0))
        .collect();
    zeros.contains(&true).then_some(zeros)
}

/// What a primary does instead of a client's write to the volume chunk
/// version `okey` that holds blocks of zeros (34-dedup.md §37.4 A), as
/// `sh` holds the chunk now, or `None` to write it as it came: a block of
/// zeros no other version or branch of the chunk holds is dropped from
/// the version rather than written, as D357 drops a write-zeroes', and
/// reads as zeros; one another holds is written, so it reads as zeros
/// and not as theirs; other blocks are written. A drop where the version
/// doesn't exist (and the list hasn't made it) needs nothing, so the list
/// may be empty. With the list, how many blocks it drops.
fn zero_write_effects(
    sh: &hyperstor_engine::Shard,
    okey: &ObjKey,
    off: u64,
    data: &[u8],
    crcs: &[u32],
    zeros: &[bool],
) -> Option<(Vec<WireOp>, u64)> {
    const B: u64 = hyperstor_engine::BLOCK as u64;
    if okey.ns != Namespace::Vol || okey.name.len() < CHUNK_NAME_LEN || !off.is_multiple_of(B) {
        return None;
    }
    let first = off / B;
    // Blocks of zeros another object holds are written like the rest.
    let mut drop = zeros.to_vec();
    let mut i = 0;
    while i < drop.len() {
        if !drop[i] {
            i += 1;
            continue;
        }
        let run = drop[i..].iter().take_while(|z| **z).count();
        for (lb, n) in sh.held_elsewhere(okey, CHUNK_NAME_LEN, first + i as u64, run as u64) {
            let at = (lb - first) as usize;
            drop[at..at + n as usize].fill(false);
        }
        i += run;
    }
    let dropped = drop.iter().filter(|d| **d).count() as u64;
    if dropped == 0 {
        return None;
    }
    let mut made = sh.stat(okey).is_some();
    let mut out = Vec::new();
    let mut i = 0;
    while i < drop.len() {
        let d = drop[i];
        let n = drop[i..].iter().take_while(|x| **x == d).count();
        let at = first + i as u64;
        if d {
            if made {
                out.push(WireOp::Zero {
                    off: at * B,
                    len: n as u64 * B,
                });
            }
        } else {
            let end = ((i + n) * B as usize).min(data.len());
            out.push(WireOp::WriteCrcs {
                off: at * B,
                data: data[i * B as usize..end].to_vec(),
                crcs: crcs[i..i + n].to_vec(),
            });
            made = true;
        }
        i += n;
    }
    Some((out, dropped))
}

/// The blocks an object's copy holds, each with whether it is all zeros.
fn held_zeros(o: &WireObject) -> BTreeMap<u64, bool> {
    let dense = [(0, (o.data.len() / 4096) as u64)];
    let runs = o.runs.as_deref().unwrap_or(&dense);
    runs.iter()
        .flat_map(|(lb, n)| *lb..*lb + *n)
        .zip(o.data.chunks(4096))
        .map(|(lb, b)| (lb, b.iter().all(|x| *x == 0)))
        .collect()
}

/// The blocks that some of an object's copies hold as zeros and others
/// don't hold, from what each holds ([`held_zeros`]); None if a block is
/// data in one copy and not in another, which isn't for holes to settle.
fn uneven_zeros(
    mine: &BTreeMap<u64, bool>,
    theirs: &[&BTreeMap<u64, bool>],
) -> Option<BTreeSet<u64>> {
    let mut out = BTreeSet::new();
    for t in theirs {
        for lb in mine.keys().chain(t.keys()) {
            match (mine.get(lb), t.get(lb)) {
                (a, b) if a == b => {}
                (Some(true), None) | (None, Some(true)) => {
                    out.insert(*lb);
                }
                _ => return None,
            }
        }
    }
    Some(out)
}

/// The engine operation of an operation list's effect (assertions have
/// none: the primary decides them, as it does ranges to zero).
fn engine_op(key: &ObjKey, op: WireOp) -> Option<Op> {
    Some(match op {
        WireOp::AssertExists
        | WireOp::AssertAbsent
        | WireOp::AssertAttr { .. }
        | WireOp::AssertRevision(_)
        | WireOp::AssertKv { .. }
        | WireOp::AssertKvEmpty { .. }
        | WireOp::AssertReadsBefore { .. }
        | WireOp::AssertAttrAtMost { .. }
        | WireOp::ForgetReads
        | WireOp::ZeroRange { .. } => return None,
        WireOp::Touch => Op::Touch,
        WireOp::Write { off, data } => Op::Write {
            off,
            data: data.into(),
            crcs: None,
        },
        // Checked on arrival (check_write_crcs): stored as they came.
        WireOp::WriteCrcs { off, data, crcs } => Op::Write {
            off,
            data: data.into(),
            crcs: Some(crcs),
        },
        WireOp::Zero { off, len } => Op::Zero { off, len },
        WireOp::Truncate(n) => Op::Truncate(n),
        WireOp::SetAttr(k, v) => Op::SetAttr(k, v),
        WireOp::RmAttr(k) => Op::RmAttr(k),
        WireOp::KvPut(k, v) => Op::KvPut(k, v),
        WireOp::KvDel(k) => Op::KvDel(k),
        WireOp::KvDelRange(a, b) => Op::KvDelRange(a, b),
        WireOp::Delete => Op::Delete,
        WireOp::Absorb(v) => Op::Absorb(ObjKey {
            version: v,
            ..key.clone()
        }),
        WireOp::Refer {
            off,
            domain,
            content,
            offset,
            crcs,
        } => Op::Refer {
            off,
            reference: hyperstor_engine::Reference {
                domain,
                content,
                offset,
                crcs: hyperstor_engine::Crcs::from_slice(&crcs),
            },
        },
    })
}

fn wire_key(k: &ObjKey) -> WireKey {
    WireKey {
        ns: k.ns as u8,
        name: k.name.clone(),
        version: k.version,
    }
}

/// Whether `me` may delete its copy of PG `pool`.`pg` under `map` (D177):
/// the PG's epoch when the map has the PG, `me` is in neither its `up`
/// nor its `acting` set, and the PG is clean, `acting` being `up` with
/// every member live; 0 for a PG of a deleted pool (D181); `None`
/// otherwise. A PG the map lacks is left alone, and so is everything on a
/// device the map no longer has: a removed device's data is left as it is
/// (D186).
fn is_stray(map: &ClusterMap, me: u32, pool: u32, pg: u32) -> Option<u64> {
    if !map.devices.contains_key(&me) {
        return None;
    }
    // A deleted pool's PGs are nobody's (D181): epoch 0, which stays.
    if map.deleted_pools.contains(&pool) {
        return Some(0);
    }
    let p = map.pg(pool, pg)?;
    let member = p.up.contains(&me) || p.acting.contains(&me);
    let clean = !p.acting.is_empty() && p.acting == p.up && p.acting.iter().all(|d| map.live(*d));
    (!member && clean).then_some(p.epoch)
}

/// The lists that split PG `pool`.`pg` of a shard for a pool of
/// `pg_count` PGs, twice the count it was split from
/// (24-pools-and-devices.md §27.5, D173): each object of the PG that
/// belongs to its new sibling under `pg_count` moves to that PG's key,
/// whole and without a copy (`Op::Take`). Empty once it is split, so a
/// split cut short by a crash is finished by asking again. An object
/// whose new key already holds one is dropped instead: a device that
/// missed a split and catches up may have been sent the newer copy by
/// backfill (in a split itself the new key is empty, the PG not yet
/// routed to).
pub fn split_lists(sh: &hyperstor_engine::Shard, pool: u32, pg: u32, pg_count: u32) -> Vec<OpList> {
    sh.list_pg(pool, pg)
        .into_iter()
        .filter_map(|k| {
            let to = hyperstor_placement::key_pg(k.ns as u8, &k.name, pg_count);
            if to == pg {
                return None;
            }
            let dst = ObjKey {
                pg: to,
                ..k.clone()
            };
            Some(if sh.stat(&dst).is_some() {
                OpList {
                    key: k,
                    ops: vec![Op::Delete],
                }
            } else {
                OpList {
                    key: dst,
                    ops: vec![Op::Take(k)],
                }
            })
        })
        .collect()
}

/// The object that keeps, on a device, the generation it last served each
/// cache PG at (D188), as a key–value table: outside every pool, so no
/// split, backfill or stray sweep touches it.
fn cache_gens_key() -> ObjKey {
    ObjKey::new(u32::MAX, 0, Namespace::Internal, b"cache-gens".to_vec(), 0)
}

fn cache_gen_name(pool: u32, pg: u32) -> Vec<u8> {
    [pool.to_be_bytes(), pg.to_be_bytes()].concat()
}

/// The list that records generation `generation` for cache PG `pool`.`pg`.
fn cache_gen_list(pool: u32, pg: u32, generation: u64) -> OpList {
    OpList {
        key: cache_gens_key(),
        ops: vec![Op::KvPut(
            cache_gen_name(pool, pg),
            generation.to_le_bytes().to_vec(),
        )],
    }
}

fn engine_key(to: &Target, k: &WireKey) -> Result<ObjKey, ()> {
    let ns = Namespace::from_u8(k.ns).map_err(|_| ())?;
    Ok(ObjKey::new(to.pool, to.pg, ns, k.name.clone(), k.version))
}

/// Formats a blank device as device `me` of `cluster`, if `hyperstord`
/// may (D168): a block device is refused, to be formatted by
/// `hyperstor-install format-device`, which checks first that it holds
/// nothing else.
fn format_blank(
    dev: &Arc<dyn BlockDev>,
    me: u32,
    cluster: u128,
    may_format: bool,
) -> Result<(), String> {
    if !may_format {
        return Err(format!(
            "device {me}: a blank block device; hyperstord formats files only: format it with hyperstor-install format-device --path PATH --id {me}"
        ));
    }
    hyperstor_engine::format(
        dev,
        &DeviceConfig {
            device_id: me as u128,
            cluster_id: cluster,
            shards: 1,
            log_blocks: None,
            ..Default::default()
        },
    )
    .map(|_| ())
    .map_err(|e| format!("device {me}: {e}"))
}

impl ShardState {
    #[allow(clippy::too_many_arguments)]
    async fn open(
        node: u32,
        me: u32,
        addr: Option<SocketAddr>,
        may_format: bool,
        dev: Arc<dyn BlockDev>,
        meta: Vec<SocketAddr>,
        defer: Option<usize>,
        blocked: Option<Arc<std::sync::atomic::AtomicBool>>,
        metrics: Arc<metrics::ShardMetrics>,
        tls: Option<hyperstor_client::rpc::TlsIdentity>,
    ) -> Result<Rc<Self>, String> {
        // The map first: its cluster is written into a new device's
        // superblock, and a device of another device or cluster (a drive
        // moved here, a wrong path) is refused, never served (I203).
        let mut client = None;
        for _ in 0..100 {
            // As this node, from the first connection: its heartbeats
            // and reports are a node's by its certificate, and a cluster
            // in `require` gives no map without one (D377).
            let identity = tls.clone().or_else(hyperstor_client::process_identity);
            match Client::connect_members_with(
                meta.clone(),
                node as u64,
                hyperstor_client::random_u64().max(1),
                identity,
            )
            .await
            {
                Ok(c) => {
                    client = Some(c);
                    break;
                }
                Err(_) => sleep(Duration::from_millis(20)).await,
            }
        }
        let client = client.ok_or("map service unreachable")?;
        // D169: the map must have this device, on this node, at the
        // address this reactor serves. A --shard it lacks (a typo, a
        // device not added yet) is refused, not run unseen. A device just
        // added is published once fenced, so ask again for a few seconds.
        for tries in 0.. {
            let map = client.map();
            let why = match map.devices.get(&me) {
                Some(d) if d.node == node && addr.is_none_or(|a| a == d.addr) => break,
                Some(d) => format!(
                    "device {me}: the map has it on node {} at {}, not node {node} at {}: check --shard",
                    d.node,
                    d.addr,
                    addr.map_or("?".into(), |a| a.to_string())
                ),
                None if map.removed_devices.contains(&me) => format!(
                    "device {me}: removed from the map (hsctl device remove): drop its --shard; its data is left as it was"
                ),
                None => format!(
                    "device {me}: not in the map: add it first (hsctl device add --node {node} --address {}), or check --shard",
                    addr.map_or("ADDR".into(), |a| a.to_string())
                ),
            };
            if tries >= 25 {
                return Err(why);
            }
            sleep(Duration::from_millis(200)).await;
            let _ = client.refresh_map().await;
        }
        let cluster = client.map().cluster_id;
        let refused = |e: EngineError| format!("device {me}: {e}");
        // Checked from the superblock alone, before the shard is opened
        // and its log replayed: a refused device is never written.
        match hyperstor_engine::device_info(&dev) {
            Ok(info) => {
                info.belongs_to(me as u128, cluster).map_err(refused)?;
                if info.cluster_id == 0 && cluster != 0 {
                    hyperstor_engine::record_cluster(&dev, cluster).map_err(refused)?;
                    eprintln!(
                        "hyperstord: device {me}: recorded cluster {cluster} in its superblock"
                    );
                }
            }
            Err(EngineError::NotFormatted) => format_blank(&dev, me, cluster, may_format)?,
            Err(e) => return Err(refused(e)),
        }
        // D274: a device an operator asked to convert is converted as it
        // opens; the map service stops asking once it reports the format.
        // One without room for the checkpoint that converts it is left in
        // the first format, as it was, and opened so.
        // HS22 X4c (D445): likewise to the on-device index, which converts
        // to v0.0.8's format first where needed.
        let (asked, tree) = {
            let map = client.map();
            if map.tree_upgrades.contains(&me) {
                (true, true)
            } else {
                (map.upgrades.contains(&me), false)
            }
        };
        let what = if tree {
            "the on-device index"
        } else {
            "v0.0.8's shard format"
        };
        let opened = match asked.then(|| {
            let t = std::time::Instant::now();
            let r = if tree {
                hyperstor_engine::convert_to_tree(&dev)
            } else {
                hyperstor_engine::upgrade(&dev)
            };
            (t, r)
        }) {
            Some((t, Ok(r))) => {
                eprintln!(
                    "hyperstord: device {me}: converted to {what} in {:?}",
                    t.elapsed()
                );
                r
            }
            Some((_, Err(EngineError::NoSpace))) => {
                eprintln!(
                    "hyperstord: device {me}: not converted to {what}: no room to rewrite its \
                     index; free space and restart the node"
                );
                hyperstor_engine::open(&dev).map_err(refused)?
            }
            Some((_, Err(e))) => return Err(refused(e)),
            None => hyperstor_engine::open(&dev).map_err(refused)?,
        };
        let mut shard = opened.1.into_iter().next().ok_or("device has no shard")?;
        if shard.directory_copy_read() {
            eprintln!(
                "hyperstord: device {me}: its checkpoint directory was damaged; opened from \
                 the copy, and the fresh checkpoint wrote both again (D269)"
            );
        }
        // 1, 2 (v0.0.8's), 3 (block maps in the tree, X2's layout), 4 (both
        // trees, ranges' checksums in a table), 5 (checksums in the leaves,
        // D449) or 6 (the on-device index's final layout, its links with
        // their pages' checksums, D452), or 7 (6 that may hold dedup's
        // references, 34-dedup.md §37.10.2).
        let format = match (shard.has_meta_tree(), shard.has_tree(), shard.is_v2()) {
            (true, _, _) if shard.has_references() => 7,
            (true, _, _) if shard.has_child_crcs() => 6,
            (true, _, _) if shard.has_leaf_crcs() => 5,
            (true, _, _) => 4,
            (false, true, _) => 3,
            (false, false, true) => 2,
            _ => 1,
        };
        shard.set_defer_max(defer.unwrap_or(0));
        shard.set_pending_limit(PENDING_BLOCKS);
        Ok(Rc::new(ShardState {
            me,
            shard: shard_cell::ShardCell::new(shard),
            dev,
            io_timeout: Cell::new(IO_TIMEOUT),
            networks: RefCell::new(Vec::new()),
            path_rng: RefCell::new(rand::SeedableRng::seed_from_u64(
                hyperstor_client::random_u64(),
            )),
            read_timeout: Cell::new(READ_TIMEOUT),
            index_cache_cap: Cell::new(None),
            read_timeouts: Cell::new(0),
            slow: Cell::new(None),
            kind: Cell::new(hyperstor_meta::DeviceKind::File),
            format: Cell::new(format),
            dedup: dedup::State::default(),
            commit_delays: RefCell::new(None),
            ping_faults: RefCell::new(None),
            client,
            queue: RefCell::new(Vec::new()),
            committer: RefCell::new(None),
            seqs: RefCell::new(HashMap::new()),
            peers: Default::default(),
            backfill_bytes: RefCell::new(HashMap::new()),
            pings: Default::default(),
            udp: RefCell::new(None),
            udp_pings: RefCell::new(HashMap::new()),
            udp_pongs: RefCell::new(HashMap::new()),
            unauthenticated: RefCell::new(HashMap::new()),
            tls_failed: RefCell::new(Quieted::new(TLS_FAILED_EVERY)),
            batches: Cell::new(0),
            backfills: RefCell::new(HashMap::new()),
            backfill_retry: RefCell::new(HashMap::new()),
            answering: Cell::new(0),
            index_seen: Cell::new(None),
            ordered: RefCell::new(HashMap::new()),
            written_over: RefCell::new(HashMap::new()),
            overtaken_told: RefCell::new(HashSet::new()),
            served: Cell::new(0),
            fill_inflight: RefCell::new(HashMap::new()),
            required: RefCell::new(std::collections::HashSet::new()),
            lease_until: Cell::new(None),
            fenced: RefCell::new(HashMap::new()),
            fenced_at: RefCell::new(HashMap::new()),
            unpeered: RefCell::new(HashMap::new()),
            splitting: RefCell::new(HashMap::new()),
            pg_inflight: RefCell::new(HashMap::new()),
            fences: RefCell::new(HashMap::new()),
            no_digests: Cell::new(false),
            scrubbing: RefCell::new(HashSet::new()),
            scrub_asked: RefCell::new(BTreeMap::new()),
            scrubbing_pgs: RefCell::new(HashSet::new()),
            push_part_bytes: Cell::new(PUSH_PART_BYTES),
            damaged: RefCell::new(HashSet::new()),
            watched: RefCell::new(HashMap::new()),
            exec_locks: RefCell::new(HashSet::new()),
            read_marks: RefCell::default(),
            kv_written: RefCell::new(HashSet::new()),
            kv_dirty: RefCell::new(HashSet::new()),
            kv_jobs: RefCell::new(HashSet::new()),
            leases: RefCell::new(HashMap::new()),
            slow_reported: RefCell::new(HashSet::new()),
            deadlines: Rc::default(),
            failed: Cell::new(false),
            failure_reported: Cell::new(None),
            inconsistent: RefCell::new(HashMap::new()),
            partitions: RefCell::new(None),
            older: RefCell::new(None),
            sealing: RefCell::new(None),
            tls: RefCell::new(None),
            tls_follows: Cell::new(0),
            watches: RefCell::new(HashMap::new()),
            quiesce: RefCell::new(HashMap::new()),
            peered: RefCell::new(HashMap::new()),
            blocked,
            cache_gens: RefCell::new(HashMap::new()),
            metrics,
            heat: heat::Heat::default(),
            governor: governor::Governor::default(),
            drive: RefCell::new(None),
        }))
    }

    fn map(&self) -> Rc<ClusterMap> {
        self.client.map()
    }

    /// Queues a list for the next group commit.
    fn enqueue(&self, list: OpList) -> impl Future<Output = CommitResult> + 'static {
        let (tx, rx) = oneshot();
        if let Some((_, writes)) = self.watched.borrow_mut().get_mut(&list.key) {
            *writes += 1;
        }
        self.queue.borrow_mut().push((list, tx));
        if let Some(w) = self.committer.borrow_mut().take() {
            w.wake();
        }
        async move { rx.recv().await.unwrap_or(Err("commit dropped".into())) }
    }

    /// Commits everything queued now, as one batch, in queue order. Each
    /// round's writes and flush go through the reactor's ring where the
    /// device allows (I199), so the reactor answers pings and serves other
    /// work while the device works; nothing uses the shard until the
    /// commit ends.
    async fn commit_queued(&self) {
        let c = self.shard.commit().await;
        let batch = std::mem::take(&mut *self.queue.borrow_mut());
        if batch.is_empty() {
            return;
        }
        let (lists, txs): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
        let n = lists.len();
        // D27: past `full`, what grows the used space is refused.
        c.shard().set_full_ratio(self.map().full_ratios.full);
        let mut rest: std::collections::VecDeque<OpList> = lists.into();
        let mut results = Vec::with_capacity(n);
        let t = std::time::Instant::now();
        let mut waited = Duration::ZERO;
        let res = loop {
            if rest.is_empty() {
                c.shard().commit_done();
                break Ok(());
            }
            let before = c.shard().index_reads();
            let begun = c.shard().commit_begin(&mut rest);
            self.index_note(IndexPath::Commit, before, c.shard().index_reads());
            let mut round = match begun {
                Ok(r) => r,
                Err(e) => break Err(e),
            };
            let w = std::time::Instant::now();
            let mut io = self.write_round(round.take_writes()).await;
            // A checkpoint the round completes is named once its pages
            // are durable (I281).
            if let (Ok(()), Some(seal)) = (&io, round.take_seal()) {
                io = self
                    .write_round(seal.into_iter().map(|(at, b)| (at, b.into())).collect())
                    .await;
            }
            waited += w.elapsed();
            let before = c.shard().index_reads();
            let ended = c.shard().commit_end(round, io);
            self.index_note(IndexPath::Commit, before, c.shard().index_reads());
            match ended {
                Ok(mut v) => results.append(&mut v),
                Err(e) => break Err(e),
            }
        };
        // Why, where the engine knows more than the error (I529).
        let note = res
            .is_err()
            .then(|| c.shard().failure_note().map(String::from))
            .flatten();
        drop(c);
        let held = t.elapsed().saturating_sub(waited);
        if held >= STALL {
            eprintln!(
                "hyperstord: device {}: a commit of {n} list(s) took {} ms",
                self.me,
                held.as_millis()
            );
        }
        if waited >= STALL {
            eprintln!(
                "hyperstord: device {}: a commit of {n} list(s) waited {} ms for the device",
                self.me,
                waited.as_millis()
            );
        }
        self.batches.set(self.batches.get() + 1);
        match res {
            Ok(()) => {
                for (tx, r) in txs.into_iter().zip(results) {
                    let _ = tx.send(r.map_err(|e: OpError| e.to_string()));
                }
            }
            Err(e) => {
                // Every error a commit ends with fails the shard (it is
                // poisoned), whatever its kind: a tree's NoSpace or Corrupt
                // as much as an I/O error. Each is logged, the first with
                // what it was: only "failed earlier" was logged when the
                // first was neither I/O nor that (2026-12-04, I513).
                if !self.failed.get() {
                    eprintln!("hyperstord: device {} failed: {e} ({e:?})", self.me);
                    if let Some(note) = note {
                        eprintln!("hyperstord: device {}: {note}", self.me);
                    }
                    self.failed.set(true);
                }
                for tx in txs {
                    let _ = tx.send(Err(e.to_string()));
                }
            }
        }
    }

    /// Writes one commit round and flushes (I199): on the reactor's ring
    /// when the device has a descriptor, else in the device's own calls
    /// (memory and test devices), which hold the reactor as before. A
    /// device that takes longer than the I/O timeout fails the round.
    async fn write_round(
        &self,
        writes: Vec<(u64, hyperstor_engine::WriteBuf)>,
    ) -> std::io::Result<()> {
        if writes.is_empty() {
            return Ok(());
        }
        let commit_bytes: u64 = writes.iter().map(|(_, b)| b.len() as u64).sum();
        let delay = self
            .commit_delays
            .borrow()
            .as_ref()
            .map_or(Duration::ZERO, |d| d.get(self.me));
        let io = async {
            if !delay.is_zero() {
                sleep(delay).await;
            }
            match self.dev.raw_fd() {
                // SAFETY: the descriptor is the device's, which `self.dev`
                // keeps open for as long as this reactor runs; the kernel
                // holds its own reference to the file once an operation
                // starts, so even a write abandoned on the timeout below
                // never reaches another file.
                Some(fd) => unsafe { hyperstor_reactor::file::write_then_sync(fd, writes) }.await,
                None => {
                    let io: Vec<(u64, &[u8])> = writes.iter().map(|(o, b)| (*o, &b[..])).collect();
                    self.dev.write_batch(&io).and_then(|()| self.dev.flush())
                }
            }
        };
        let limit = self.io_timeout.get();
        self.heat.begin();
        let began = std::time::Instant::now();
        let r = hyperstor_reactor::time::timeout(limit, io).await;
        let took = began.elapsed();
        self.heat
            .end(hyperstor_proto::perf::Service::COMMIT, took, commit_bytes);
        self.governor
            .note(hyperstor_proto::perf::Service::COMMIT, took, commit_bytes);
        match r {
            Ok(r) => r,
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "the device took over {} ms to write a commit",
                    limit.as_millis()
                ),
            )),
        }
    }

    /// Logs and counts each time this reactor's thread is held for
    /// [`STALL`] or more (I188): a 10 ms timer that fires late. Whatever
    /// held it also delayed every ping it should have answered. The log
    /// says where the time went (I232): the thread on a CPU, waiting for
    /// one or off it, and the reactor's longest task poll and kernel call.
    async fn stall_watch(self: Rc<Self>) {
        const TICK: Duration = Duration::from_millis(10);
        // Read again on every tick, one pread each.
        let sched = std::fs::File::open("/proc/thread-self/schedstat").ok();
        let mut before = sched.as_ref().and_then(thread_sched);
        let mut usage = hyperstor_reactor::thread_usage();
        let mut work = hyperstor_engine::work::so_far();
        hyperstor_reactor::take_slowest();
        loop {
            let t = std::time::Instant::now();
            sleep(TICK).await;
            let window = t.elapsed();
            let now = sched.as_ref().and_then(thread_sched);
            let usage_was = std::mem::replace(&mut usage, hyperstor_reactor::thread_usage());
            let work_now = hyperstor_engine::work::so_far();
            let work_was = std::mem::replace(&mut work, work_now);
            // The engine's index reads, when the shard is free to look at
            // without waiting (R0).
            let index_now = self.shard.peek().map(|sh| sh.index_reads());
            let index_was = self.index_seen.replace(index_now.or(self.index_seen.get()));
            let slowest = hyperstor_reactor::take_slowest();
            self.metrics.note_reactor(hyperstor_reactor::stats());
            let late = window.saturating_sub(TICK);
            if late >= STALL {
                metrics::ShardMetrics::add(&self.metrics.stalls, 1);
                let sched = before.zip(now).map(|(b, n)| (n.0 - b.0, n.1 - b.1));
                let index = match (index_was, index_now) {
                    (Some(a), Some(b)) if b.0 > a.0 => format!(
                        "; {} index page(s) read in its own calls, {} ms",
                        b.0 - a.0,
                        (b.1 - a.1) / 1_000_000
                    ),
                    _ => String::new(),
                };
                eprintln!(
                    "hyperstord: device {}: reactor held {} ms: {}{index}{}",
                    self.me,
                    late.as_millis(),
                    held_by(window, sched, &slowest),
                    held_doing(&usage.since(&usage_was), &work.since(&work_was))
                );
            }
            before = now;
        }
    }

    /// Commits whatever is queued, as one batch, whenever anything is.
    async fn committer(self: Rc<Self>) {
        loop {
            std::future::poll_fn(|cx| {
                if self.queue.borrow().is_empty() {
                    *self.committer.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            self.commit_queued().await;
            // Let request handlers queue the next batch.
            hyperstor_reactor::yield_now().await;
        }
    }

    async fn follow_map(self: Rc<Self>) {
        loop {
            sleep(Duration::from_millis(200)).await;
            if !self.cut_off() {
                let _ = self.client.refresh_map().await;
            }
        }
    }

    /// Splits the PGs the map marks (24-pools-and-devices.md §27.5, D187)
    /// that this device is in the acting set of: pauses each, lets the
    /// requests in flight finish, moves its objects that belong to its new
    /// sibling, and reports it at the PG's epoch (again if the epoch
    /// moves); the PG stays paused until the map stops marking it, so no
    /// request finds a moved object missing. And whenever a pool's count
    /// or its flipped PGs change, moves what this device holds by an older
    /// count, so a device that missed a split catches up before it serves
    /// its PGs again.
    async fn splitter(self: Rc<Self>) {
        // Each pool's count and flipped PGs when last caught up with.
        let mut seen: HashMap<u32, (u32, BTreeSet<u32>)> = HashMap::new();
        // Test hook: when each marked PG was first seen marked, for a
        // member slow to pause it (`CommitDelays::set_member_splits`).
        let mut marked_at: HashMap<(u32, u32), std::time::Instant> = HashMap::new();
        loop {
            sleep(Duration::from_millis(100)).await;
            if self.cut_off() {
                continue;
            }
            let map = self.map();
            let is_marked = |(pool, pg): &(u32, u32)| {
                map.pools
                    .get(pool)
                    .and_then(|p| p.split.as_ref())
                    .is_some_and(|s| s.marked.contains(pg))
            };
            self.splitting.borrow_mut().retain(|k, _| is_marked(k));
            marked_at.retain(|k, _| is_marked(k));
            let late = self
                .commit_delays
                .borrow()
                .as_ref()
                .map_or(Duration::ZERO, |d| d.member_splits(self.me));
            for p in map.pools.values() {
                let done = p.split.as_ref().map(|s| s.done.clone()).unwrap_or_default();
                // Every PG held the first time; then the PGs flipped since.
                let flipped: Option<Vec<u32>> = match seen.get(&p.id) {
                    None => None,
                    Some((n, was)) if *n == p.pg_count => {
                        Some(done.difference(was).copied().collect())
                    }
                    Some((n, was)) => Some((0..*n).filter(|pg| !was.contains(pg)).collect()),
                };
                let changed = flipped.as_ref().is_none_or(|f| !f.is_empty());
                if !changed || self.catch_up(p, flipped).await {
                    seen.insert(p.id, (p.pg_count, done));
                }
                let Some(s) = &p.split else { continue };
                for &pg in &s.marked {
                    let Some(info) = map.pg(p.id, pg) else {
                        continue;
                    };
                    let k = (p.id, pg);
                    if !info.acting.contains(&self.me)
                        || self.splitting.borrow().get(&k) == Some(&info.epoch)
                    {
                        continue;
                    }
                    if !late.is_zero()
                        && info.primary() != Some(self.me)
                        && marked_at
                            .entry(k)
                            .or_insert_with(std::time::Instant::now)
                            .elapsed()
                            < late
                    {
                        continue;
                    }
                    self.splitting.borrow_mut().entry(k).or_insert(0);
                    if !self.split_pg(p.id, pg, p.pg_count * 2).await {
                        continue;
                    }
                    let r = self
                        .client
                        .call_meta(&Msg::PgSplit {
                            pool: p.id,
                            pg,
                            pg_epoch: info.epoch,
                            device: self.me,
                        })
                        .await;
                    if matches!(r, Ok((Msg::Noted { .. }, _)))
                        && let Some(e) = self.splitting.borrow_mut().get_mut(&k)
                    {
                        *e = info.epoch;
                    }
                }
            }
        }
    }

    /// Moves the objects of PG `pool`.`pg` that belong to another PG under
    /// `pg_count` there, once the requests in flight for it are answered
    /// and every write queued for it has committed. Whether every move
    /// committed.
    async fn split_pg(&self, pool: u32, pg: u32, pg_count: u32) -> bool {
        while self
            .pg_inflight
            .borrow()
            .get(&(pool, pg))
            .copied()
            .unwrap_or(0)
            > 0
        {
            sleep(Duration::from_millis(1)).await;
        }
        // A member's replicated writes aren't counted in flight: one
        // queued before the PG paused that makes an object (a chunk's
        // first) wouldn't be listed, and would stay in the old PG (#330).
        // The PG takes no more writes while it splits.
        self.drained().await;
        let lists = {
            let sh = self.look(IndexPath::Background);
            split_lists(&sh, pool, pg, pg_count)
        };
        if lists.is_empty() {
            return true;
        }
        let n = lists.len();
        // A cache pool's new PGs hold its objects, moved: they take its
        // generation, so they keep them (D188).
        let mut gens = Vec::new();
        if self.map().pools.get(&pool).map(|p| p.kind) == Some(hyperstor_meta::PoolKind::Cache) {
            let generation = self.cache_gen(pool, pg).await;
            let to: BTreeSet<u32> = lists
                .iter()
                .map(|l| l.key.pg)
                .filter(|p| *p != pg)
                .collect();
            for t in to {
                self.cache_gens.borrow_mut().insert((pool, t), generation);
                gens.push(cache_gen_list(pool, t, generation));
            }
        }
        let waits: Vec<_> = lists
            .into_iter()
            .chain(gens)
            .map(|l| self.enqueue(l))
            .collect();
        let mut ok = true;
        for w in waits {
            ok &= w.await.is_ok();
        }
        eprintln!(
            "hyperstord: device {}: PG {pool}.{pg} split, {n} object(s) moved",
            self.me
        );
        ok
    }

    /// The generation this device last served cache PG `pool`.`pg` at
    /// (D188): kept on the device, so a restart keeps it; 0 if never.
    async fn cache_gen(&self, pool: u32, pg: u32) -> u64 {
        if let Some(g) = self.cache_gens.borrow().get(&(pool, pg)) {
            return *g;
        }
        let kept = self
            .look_idle(IndexPath::Client)
            .await
            .kv_get(&cache_gens_key(), &cache_gen_name(pool, pg))
            .and_then(|v| v.try_into().ok())
            .map_or(0, u64::from_le_bytes);
        self.cache_gens.borrow_mut().insert((pool, pg), kept);
        kept
    }

    /// Moves what this device holds of `p` by an older PG count to the PG
    /// it belongs to now, pausing each PG that has some (the marked ones
    /// are the split's own): of every PG it holds, or of `only`. Whether
    /// it all committed.
    async fn catch_up(&self, p: &hyperstor_meta::PoolInfo, only: Option<Vec<u32>>) -> bool {
        let n = p.pg_count;
        let marked = p
            .split
            .as_ref()
            .map(|s| s.marked.clone())
            .unwrap_or_default();
        let held: Vec<u32> = self
            .look_idle(IndexPath::Background)
            .await
            .held_pgs()
            .into_iter()
            .filter(|&(pool, pg)| {
                pool == p.id
                    && !marked.contains(&pg)
                    && only.as_ref().is_none_or(|o| o.contains(&pg))
            })
            .map(|(_, pg)| pg)
            .collect();
        let mut ok = true;
        for pg in held {
            let flipped = pg >= n || p.split.as_ref().is_some_and(|s| s.done.contains(&pg));
            let count = if flipped { n * 2 } else { n };
            let none = {
                let sh = self.look_idle(IndexPath::Background).await;
                split_lists(&sh, p.id, pg, count).is_empty()
            };
            if none {
                continue;
            }
            let k = (p.id, pg);
            self.splitting.borrow_mut().insert(k, 0);
            ok &= self.split_pg(p.id, pg, count).await;
            self.splitting.borrow_mut().remove(&k);
        }
        ok
    }

    async fn accept(self: Rc<Self>, l: TcpListener) {
        loop {
            match l.accept().await {
                Ok((s, _)) => {
                    spawn(self.clone().serve(s));
                }
                Err(_) => sleep(Duration::from_millis(10)).await,
            }
        }
    }

    /// Checks a request against the map: the PG exists, its epoch is the
    /// one the sender used, and this device is its primary (or a member).
    async fn check(&self, to: &Target, primary: bool) -> Result<PgInfo, Msg> {
        if to.map_epoch > self.map().epoch && !self.cut_off() {
            let _ = self.client.refresh_map().await;
        }
        let map = self.map();
        // Retried by clients: the map service is told, and places the PG
        // elsewhere.
        if self.failed.get() {
            return Err(err(Code::Unavailable, &map, "device failed"));
        }
        // No valid map lease: this node may have been replaced without
        // knowing it, so it serves nothing (09-replication.md §8.4).
        if self
            .lease_until
            .get()
            .is_none_or(|t| std::time::Instant::now() >= t)
        {
            return Err(err(Code::Unavailable, &map, "no map lease"));
        }
        if let Some(e) = self.fenced.borrow().get(&(to.pool, to.pg))
            && map.epoch < *e
        {
            return Err(err(Code::Unavailable, &map, "PG fenced for a map change"));
        }
        // Retried by clients, as for a fence: the split is short.
        if self.splitting.borrow().contains_key(&(to.pool, to.pg)) {
            return Err(err(Code::Unavailable, &map, "PG splitting"));
        }
        if map.pools.get(&to.pool).map(|p| p.kind) == Some(hyperstor_meta::PoolKind::Cache)
            && map.pg(to.pool, to.pg).is_some()
        {
            let k = (to.pool, to.pg);
            let generation = map.cache_gen(to.pool, to.pg);
            if self.cache_gen(to.pool, to.pg).await != generation {
                self.cache_gens.borrow_mut().insert(k, generation);
                // Committed here, after anything already queued and before
                // this request goes on: reads don't pass through the queue.
                let keys = self
                    .off_reactor(IndexPath::Client, |sh| sh.list_pg(to.pool, to.pg))
                    .await;
                self.queue.borrow_mut().extend(
                    keys.into_iter()
                        .map(|k| OpList {
                            key: k,
                            ops: vec![Op::Delete],
                        })
                        .chain([cache_gen_list(to.pool, to.pg, generation)])
                        .map(|list| (list, oneshot().0)),
                );
                self.commit_queued().await;
            }
        }
        let Some(pg) = map.pg(to.pool, to.pg) else {
            if map.deleted_pools.contains(&to.pool) {
                return Err(err(Code::NotFound, &map, "the pool was deleted"));
            }
            return Err(err(Code::Invalid, &map, "no such PG"));
        };
        if pg.epoch != to.pg_epoch {
            return Err(err(Code::StaleMap, &map, "PG epoch changed"));
        }
        let ok = if primary {
            pg.primary() == Some(self.me)
        } else {
            pg.acting.contains(&self.me) || pg.up.contains(&self.me)
        };
        if !ok {
            return Err(err(Code::NotPrimary, &map, "not primary for this PG"));
        }
        if primary
            && pg.acting.len() > 1
            && map.pools.get(&to.pool).map(|p| p.kind) != Some(hyperstor_meta::PoolKind::Cache)
        {
            let k = (to.pool, to.pg);
            if !self.peer_pg(to.pool, to.pg, pg).await {
                let now = std::time::Instant::now();
                self.unpeered.borrow_mut().entry(k).or_insert((now, now)).1 = now;
                return Err(err(
                    Code::Unavailable,
                    &map,
                    "peering with the PG's members",
                ));
            }
            self.unpeered.borrow_mut().remove(&k);
            // It may have begun to split while it peered (#849).
            self.unsplit(to)?;
        }
        Ok(pg.clone())
    }

    /// Whether the PG still holds its objects as [`Self::check`] found it:
    /// not being split, nor split since, which moves some to its sibling
    /// (#849). Looked at after the last wait before an answer that an
    /// object missing here would make wrong, or a push that would delete
    /// it elsewhere. Refused requests are retried, on the map as it is
    /// then: a PG stays marked here until the map flips it, to a new epoch.
    fn unsplit(&self, to: &Target) -> Result<(), Msg> {
        let map = self.map();
        if self.splitting.borrow().contains_key(&(to.pool, to.pg)) {
            return Err(err(Code::Unavailable, &map, "PG splitting"));
        }
        if map
            .pg(to.pool, to.pg)
            .is_none_or(|p| p.epoch != to.pg_epoch)
        {
            return Err(err(Code::StaleMap, &map, "PG epoch changed"));
        }
        Ok(())
    }

    /// Peering (09-replication.md §8.4, I61): before a primary serves a PG at
    /// a new epoch, its members' copies are made the same as its own, so
    /// a write that reached only some members when the previous primary
    /// failed (and so was never acknowledged) can't be read from one copy
    /// and later not from another. The first request peers; requests that
    /// arrive meanwhile wait for it. Whether the PG may be served.
    async fn peer_pg(&self, pool: u32, pg: u32, info: &PgInfo) -> bool {
        let k = (pool, pg);
        let t = std::time::Instant::now();
        loop {
            match self.peered.borrow().get(&k).copied() {
                Some((e, true)) if e == info.epoch => return true,
                Some((e, false)) if e == info.epoch => {}
                _ => break,
            }
            if t.elapsed() > Duration::from_secs(2) {
                return false;
            }
            sleep(Duration::from_millis(1)).await;
        }
        self.peered.borrow_mut().insert(k, (info.epoch, false));
        let ok = self.sync_members(pool, pg, info).await;
        // Test hook: the members' answers arrive late, as across hosts.
        let slow = self
            .commit_delays
            .borrow()
            .as_ref()
            .map_or(Duration::ZERO, |d| d.peering(self.me));
        if !slow.is_zero() {
            sleep(slow).await;
        }
        if ok {
            self.peered.borrow_mut().insert(k, (info.epoch, true));
        } else {
            self.peered.borrow_mut().remove(&k);
        }
        ok
    }

    /// Pushes this device's copy of every object whose digest differs to
    /// the acting members that differ. A copy of its own left half replaced
    /// (D595) is first replaced by a sound member's: it has valid checksums,
    /// but pushing it would lose the rest of the table everywhere. Objects
    /// whose own copy is damaged otherwise are left to scrub.
    async fn sync_members(&self, pool: u32, pg: u32, info: &PgInfo) -> bool {
        let Some(table) = self.member_digests(pool, pg, info, false).await else {
            return false;
        };
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        let others: Vec<u32> = info
            .acting
            .iter()
            .copied()
            .filter(|d| *d != self.me)
            .collect();
        let keys: BTreeSet<ObjKey> = table.iter().flat_map(|m| m.keys().cloned()).collect();
        for key in keys {
            let mut mine = table[0].get(&key).copied();
            if mine == Some(DAMAGED) {
                self.shard.idle().await;
                if !self.half_replaced(&key, IndexPath::Background) {
                    continue;
                }
                for (i, m) in table.iter().enumerate().skip(1) {
                    if m.get(&key).is_some_and(|d| *d != DAMAGED)
                        && self
                            .repair_own(to, &key, others[i - 1], "peering: left half replaced")
                            .await
                    {
                        break;
                    }
                }
                mine = self.digest(&key).await;
                // No sound copy to be had: refused until there is one.
                if mine == Some(DAMAGED) {
                    continue;
                }
            }
            for (i, m) in table.iter().enumerate().skip(1) {
                if m.get(&key).copied() == mine {
                    continue;
                }
                let Some(addr) = self.addr_of(&map, others[i - 1]) else {
                    return false;
                };
                let Ok(conn) = self.peer(addr).await else {
                    return false;
                };
                let refs = conn.version() >= hyperstor_proto::REFS_VERSION;
                let Some(parts) = self.push_parts(to, &key, false, refs).await else {
                    return false;
                };
                // Split meanwhile, this copy lacks what moved: pushed, its
                // lack would delete the member's (#849).
                if self.unsplit(&to).is_err() {
                    return false;
                }
                if !push_all(&conn, parts).await {
                    return false;
                }
                metrics::ShardMetrics::add(&self.metrics.peer_pushes, 1);
                // Every copy recovery replaces is logged (#546): rare, and
                // it changes data on a device.
                let digest = |d: Option<&u64>| match d {
                    None => "missing".to_string(),
                    Some(&DAMAGED) => "damaged".to_string(),
                    Some(d) => format!("{d:016x}"),
                };
                eprintln!(
                    "hyperstord: peering: pool {pool} PG {pg} (PG epoch {}): replaced device {}'s \
                     copy of object {} with this primary's (digest {}, theirs {})",
                    info.epoch,
                    others[i - 1],
                    object_text(&key),
                    digest(mine.as_ref()),
                    digest(m.get(&key))
                );
            }
        }
        true
    }

    /// The protocol version this node speaks: this build's, unless the
    /// test hook makes it an older one's.
    fn version(&self) -> u16 {
        match &*self.older.borrow() {
            Some((node, o)) => o.version(*node).unwrap_or(VERSION),
            None => VERSION,
        }
    }

    async fn peer(&self, addr: SocketAddr) -> Result<Conn, ClientError> {
        self.partitioned(addr)?;
        // Hello first, so what the peer may be sent is known (D279).
        let hello = Msg::Hello {
            min_version: hyperstor_proto::OLDEST_VERSION,
            max_version: VERSION,
            id: self.me as u64,
            instance: 0,
        };
        // And TLS right after it, where the peer has it and the cluster
        // isn't `off` (D373).
        let tls = self.calling_tls(addr);
        let map = self.map();
        // One kept bare from before the mode left `off` or was `require`
        // is made again (D377, D562), and one in plaintext from before
        // its sessions were encrypted (D405).
        let calling = tls.is_some();
        self.peers.close_if(addr, |c| {
            hyperstor_client::bare_from_before(&map, c, calling)
        });
        self.peers.close_if(addr, |c| {
            hyperstor_client::plaintext_from_before(&map, addr, c)
        });
        // And one from before its network's transports or service level
        // changed (13-protocol.md §13.2).
        self.peers
            .close_if(addr, |c| hyperstor_client::rdma_from_before(&map, addr, c));
        let rdma = hyperstor_client::rdma_class(&map, addr.ip());
        let c = self
            .peers
            .get_with(addr, |addr| async move {
                let (c, _) = Conn::open_data(
                    addr,
                    hyperstor_client::rpc::CONNECT_TIMEOUT,
                    &hello,
                    tls.as_ref(),
                    rdma,
                )
                .await?;
                c.set_opened_off(map.data_tls == hyperstor_meta::DataTls::Off);
                // The node the map has there, and no other (D377).
                hyperstor_client::expected_peer(&map, addr, &c)?;
                Ok(c)
            })
            .await?;
        // At the handshake, and on a kept connection once a map revokes
        // its peer's certificate (D384).
        if hyperstor_client::peer_revoked(&self.map(), &c) {
            return Err(hyperstor_client::refuse_revoked(&c, addr).into());
        }
        Ok(c)
    }

    /// Drops a served connection whose caller showed a revoked
    /// certificate (D384), saying so once in the log.
    fn refuse_revoked(&self, s: &TcpStream, p: &hyperstor_client::rpc::tls::Peer) {
        eprintln!(
            "hyperstord: device {}: {} at {} shows the revoked certificate {}: connection dropped",
            self.me,
            p.who.uri(),
            s.peer_addr().map_or("?".into(), |a| a.to_string()),
            p.serial
        );
        metrics::ShardMetrics::add(&self.metrics.revoked, 1);
        let _ = s.shutdown();
    }

    /// Takes the process's identity in, if this node follows it and a
    /// renewal has come since: connections made from then on, answered
    /// or called, show the new certificate; those open stay as they are.
    fn follow_identity(&self) {
        let seen = self.tls_follows.get();
        if seen == 0 || seen == hyperstor_client::process_identity_generation() {
            return;
        }
        if let Some((id, generation)) = hyperstor_client::process_identity_now() {
            *self.tls.borrow_mut() = Some(id);
            self.tls_follows.set(generation);
        }
    }

    /// What this node calls `addr` with (D373): its identity unless the
    /// cluster's mode is `off`, required when it is `require`, and the
    /// session kept encrypted where the map says (D405).
    fn calling_tls(&self, addr: SocketAddr) -> Option<hyperstor_client::rpc::CallerTls> {
        let map = self.map();
        let mode = map.data_tls;
        self.tls
            .borrow()
            .as_ref()
            .filter(|_| mode != hyperstor_meta::DataTls::Off)
            .map(|t| {
                t.calling(mode == hyperstor_meta::DataTls::Require)
                    .encrypting(map.encrypts(addr.ip()))
            })
    }

    /// What this node answers `StartTls` with on a connection to its
    /// address `local`: nothing without an identity or in mode `off`.
    fn answering_tls(&self, local: Option<SocketAddr>) -> hyperstor_client::rpc::AnswererTls {
        let map = self.map();
        let encrypt = local.is_some_and(|a| map.encrypts(a.ip()));
        self.tls
            .borrow()
            .as_ref()
            .filter(|_| map.data_tls != hyperstor_meta::DataTls::Off)
            .map(|t| t.answering(encrypt, map.data_tls == hyperstor_meta::DataTls::Require))
    }

    /// Bytes of backfill pushes on the wire to `target`.
    fn backfill_bytes(&self, target: u32) -> usize {
        self.backfill_bytes
            .borrow()
            .get(&target)
            .copied()
            .unwrap_or(0)
    }

    /// The connection to `addr` that carries only pings (I187).
    ///
    /// Authenticated like any other where this node calls with its
    /// certificate (D373, D377): a `Pong` over it then comes from the
    /// node the map has there, which in `require` is the only kind that
    /// counts. Why not leave it bare: `Ping` is answered to anyone, so
    /// only the caller can know who answered.
    async fn ping_peer(&self, addr: SocketAddr) -> Result<Conn, ClientError> {
        self.partitioned(addr)?;
        let Some(tls) = self.calling_tls(addr) else {
            return Ok(self.pings.get(addr).await?);
        };
        let hello = Msg::Hello {
            min_version: hyperstor_proto::OLDEST_VERSION,
            max_version: VERSION,
            id: self.me as u64,
            instance: 0,
        };
        let map = self.map();
        // One kept bare from before the mode left `off` or was `require`
        // is made again (D377, D562), and one in plaintext from before
        // its sessions were encrypted (D405).
        self.pings
            .close_if(addr, |c| hyperstor_client::bare_from_before(&map, c, true));
        self.pings.close_if(addr, |c| {
            hyperstor_client::plaintext_from_before(&map, addr, c)
        });
        let c = self
            .pings
            .get_with(addr, |addr| async move {
                let (c, _) = Conn::open(
                    addr,
                    hyperstor_client::rpc::CONNECT_TIMEOUT,
                    &hello,
                    Some(&tls),
                )
                .await?;
                hyperstor_client::expected_peer(&map, addr, &c)?;
                Ok(c)
            })
            .await?;
        if hyperstor_client::peer_revoked(&self.map(), &c) {
            return Err(hyperstor_client::refuse_revoked(&c, addr).into());
        }
        Ok(c)
    }

    /// Test hook: pushes and writes each pick a connection, as in a build
    /// from before [`Ordered`].
    fn unordered(&self) -> bool {
        let d = self.commit_delays.borrow();
        d.as_ref().is_some_and(|d| d.unordered())
    }

    /// The connection for pushes of PG `pool`.`pg` to `device`, which its
    /// writes to the device take too while the answer is held
    /// ([`Ordered`]). None if the device can't be reached, or the one
    /// others push over has just broken: they fail, and then it is made
    /// again.
    async fn order(&self, pool: u32, pg: u32, device: u32) -> Option<Ordered<'_>> {
        let k = (pool, pg, device);
        if self.unordered() {
            let conn = self.peer(self.addr_of(&self.map(), device)?).await.ok()?;
            return Some(Ordered { st: self, k, conn });
        }
        let join = || {
            let mut o = self.ordered.borrow_mut();
            let (conn, users) = o.get_mut(&k)?;
            if conn.is_dead() {
                return Some(None);
            }
            *users += 1;
            Some(Some(Ordered {
                st: self,
                k,
                conn: conn.clone(),
            }))
        };
        if let Some(o) = join() {
            return o;
        }
        let addr = self.addr_of(&self.map(), device)?;
        let conn = self.peer(addr).await.ok()?;
        // Another may have begun meanwhile.
        if let Some(o) = join() {
            return o;
        }
        self.ordered.borrow_mut().insert(k, (conn.clone(), 1));
        Some(Ordered { st: self, k, conn })
    }

    /// The connection for a write of PG `to` to `device`: the one pushes
    /// to it go over, if any do, else one picked for this write.
    async fn write_conn(
        &self,
        map: &ClusterMap,
        to: &Target,
        device: u32,
    ) -> Option<Result<Conn, ClientError>> {
        let t = std::time::Instant::now();
        loop {
            let pushing = (self.ordered.borrow())
                .get(&(to.pool, to.pg, device))
                .map(|(c, _)| c.clone());
            match pushing {
                Some(c) if !c.is_dead() || t.elapsed() > REPL_TIMEOUT => return Some(Ok(c)),
                // Broken: its pushes fail now, and then it is let go.
                Some(_) => sleep(Duration::from_millis(1)).await,
                None => break,
            }
        }
        let addr = self.addr_of(map, device)?;
        Some(self.peer(addr).await)
    }

    /// Where to reach `device` for one request: among its endpoints on
    /// this node's first network that has any, by two random choices,
    /// weighted by their ports' weights, on requests outstanding (D207,
    /// D208); else its address.
    fn addr_of(&self, map: &ClusterMap, device: u32) -> Option<SocketAddr> {
        let addrs = map.weighted_addrs_on(device, &self.networks.borrow());
        if addrs.len() < 2 {
            return addrs.first().map(|(a, _)| *a);
        }
        let loads: Vec<hyperstor_fabric::path::PathLoad> = addrs
            .iter()
            .map(|(a, w)| hyperstor_fabric::path::PathLoad {
                weight: *w,
                bytes_in_flight: self.peers.pending(*a) as u64,
                rtt_us: 0,
            })
            .collect();
        let i = hyperstor_fabric::path::choose(&loads, &mut *self.path_rng.borrow_mut())?;
        Some(addrs[i].0)
    }

    /// Refuses a peer the partitions test hook cuts this node from, and
    /// an endpoint it cuts.
    fn partitioned(&self, addr: SocketAddr) -> Result<(), ClientError> {
        if let Some((_, p)) = &*self.partitions.borrow()
            && p.addr_blocked(addr)
        {
            return Err(ClientError::Rpc(hyperstor_client::rpc::RpcError::Io(
                "endpoint cut (test hook)".into(),
            )));
        }
        if let Some((node, p)) = &*self.partitions.borrow()
            && let Some(d) = {
                let map = self.map();
                map.devices
                    .values()
                    .find(|d| {
                        d.addr == addr
                            || map
                                .endpoints
                                .get(&d.id)
                                .is_some_and(|e| e.iter().any(|(_, a)| *a == addr))
                    })
                    .cloned()
            }
            && p.blocked(*node, d.node)
        {
            return Err(ClientError::Rpc(hyperstor_client::rpc::RpcError::Io(
                "partitioned (test hook)".into(),
            )));
        }
        Ok(())
    }

    /// Sizes the on-device index's cache from the data the device holds
    /// (D454), unless `--index-cache-mib` set it: on open, then as the
    /// data grows or shrinks by an eighth. Logged when it changes.
    async fn size_index_cache(&self) {
        let Some(cap) = self.index_cache_cap.get() else {
            return;
        };
        let mut sh = self.shard.get_mut().await;
        if !sh.has_tree() {
            return;
        }
        let st = sh.stats();
        let used = st.data_blocks.saturating_sub(st.free_blocks) * hyperstor_engine::BLOCK as u64;
        let (now, want) = (
            sh.index_cache(),
            hyperstor_engine::shard::index_cache_for(used, cap),
        );
        if want.abs_diff(now) < now / 8 {
            return;
        }
        sh.set_index_cache(want);
        drop(sh);
        eprintln!(
            "hyperstord: device {}: index cache {} MiB, sized from {} GiB in use (at most {} MiB)",
            self.me,
            want >> 20,
            used >> 30,
            cap.max(hyperstor_engine::shard::INDEX_CACHE) >> 20
        );
    }

    /// Copies the engine's counters into the admin port's gauges, once a
    /// second: `stats()` is constant-time (I37). Once a minute, sizes the
    /// index cache (D454). Each second, takes a renewed identity in.
    async fn gauges(self: Rc<Self>) {
        use std::sync::atomic::Ordering::Relaxed;
        let block = hyperstor_engine::BLOCK as u64;
        let mut tick = 0u64;
        loop {
            tick += 1;
            if tick.is_multiple_of(60) {
                self.size_index_cache().await;
            }
            self.follow_identity();
            {
                let st = self.shard.get().await.stats();
                let m = &self.metrics;
                m.objects.store(st.objects, Relaxed);
                m.free_bytes.store(st.free_blocks * block, Relaxed);
                m.data_bytes.store(st.data_blocks * block, Relaxed);
                m.log_used_bytes.store(st.log_used_blocks * block, Relaxed);
                m.log_bytes.store(st.log_blocks * block, Relaxed);
                m.commits.store(st.commits, Relaxed);
                m.checkpoints.store(st.checkpoints, Relaxed);
                m.checkpoint_damage.store(st.checkpoint_damage, Relaxed);
                m.index_damage.store(st.index_damage, Relaxed);
                m.index_rewritten.store(st.index_rewritten, Relaxed);
                m.index_checkpointed.store(st.index_checkpointed, Relaxed);
                m.discarded_bytes
                    .store(st.discarded_blocks * block, Relaxed);
                m.discard_queued_bytes
                    .store(st.discard_queued_blocks * block, Relaxed);
                m.map_epoch.store(self.map().epoch, Relaxed);
                // What no path counted, from the engine's total and the
                // paths' sums at one moment (this thread counts both), so
                // it never goes back (I540); kept at its high-water mark.
                let (total, total_ns) = self.shard.get().await.index_reads();
                m.note_index_other(total, total_ns);
                let (hits, reads, evictions, cached, dirty) =
                    self.shard.get().await.index_cache_stats();
                m.cache_hits.store(hits, Relaxed);
                m.cache_reads.store(reads, Relaxed);
                m.cache_evictions.store(evictions, Relaxed);
                m.cache_bytes.store(cached, Relaxed);
                m.cache_dirty_bytes.store(dirty, Relaxed);
            }
            sleep(Duration::from_secs(1)).await;
        }
    }

    /// Sizes the on-device index's leaves for the device's block maps
    /// (D408), for the admin port's gauges: [`LEAF_SLICE`] objects a
    /// second, a pass every [`LEAF_EVERY`], so the reactor is held for a
    /// slice at a time. Only totals leave the node, never a map.
    async fn size_leaves(self: Rc<Self>) {
        use std::sync::atomic::Ordering::Relaxed;
        loop {
            let mut tally = hyperstor_engine::leaf::LeafTally::default();
            let mut at = None;
            let mut slice = LeafSlice::new();
            loop {
                // Each attempt sizes into a tally of its own, kept once it
                // read every page it needed (D462).
                let (next, part) = self
                    .off_reactor(IndexPath::Leaves, |sh| {
                        let mut part = hyperstor_engine::leaf::LeafTally::default();
                        let next = sh.size_leaves(at.as_ref(), LEAF_STEP, &mut part);
                        (next, part)
                    })
                    .await;
                tally.merge(&part);
                match next {
                    Some(k) => at = Some(k),
                    None => break,
                }
                if let Some(pause) = slice.after(LEAF_STEP) {
                    sleep(pause).await;
                }
            }
            let m = &self.metrics;
            m.leaf_objects.store(tally.objects, Relaxed);
            m.leaf_blocks.store(tally.blocks, Relaxed);
            m.leaf_runs.store(tally.runs, Relaxed);
            m.leaf_per_block.store(tally.bytes.per_block, Relaxed);
            m.leaf_per_block64.store(tally.bytes.per_block64, Relaxed);
            m.leaf_ranges.store(tally.bytes.ranges, Relaxed);
            m.leaf_packed.store(tally.bytes.packed, Relaxed);
            m.leaf_passes.fetch_add(1, Relaxed);
            sleep(LEAF_EVERY).await;
        }
    }

    async fn serve(self: Rc<Self>, s: TcpStream) {
        // The caller's address, taken now: once it has closed, the
        // socket no longer knows it (#519).
        let from = s.peer_addr().map_or("?".into(), |a| a.to_string());
        let s = Rc::new(s);
        // What carries the session's frames (13-protocol.md §13.2): the
        // connection itself. `s` stays the session's connection, for its
        // handshakes, its addresses and its end.
        let mut link = Link::tcp(s.clone());
        let (mut tx, rx) = channel::<Frame>();
        let out = link.clone();
        spawn(async move { out.write_from(rx).await });
        // The client instance named at `Hello`; 0 for peers, which don't
        // send one and are never blocklisted.
        let mut instance = 0;
        // The host the client named after `Hello` (D261); empty: none.
        let mut host = String::new();
        // The capabilities the client has shown on this connection (D363).
        let mut caps: Vec<Capability> = Vec::new();
        // Who the caller proved to be (D373); None: it didn't authenticate.
        let mut peer: Option<hyperstor_client::rpc::tls::Peer> = None;
        // The map epoch its certificate was last checked against the
        // revoked list at (D384).
        let mut checked = 0;
        // The caller offered to keep its session (D406): it can be made
        // to, by calling again.
        let mut offered = false;
        // Counted once it asks for something unauthenticated.
        let mut counted = false;
        // Counted and logged once it is refused something (D377).
        let mut refused = false;
        // The protocol version this session speaks: the caller's `Hello`
        // against this node's own; 0 before one.
        let mut speaks = 0;
        // What the map said of moving sessions at this node's address to
        // RDMA when this one began (26-networks.md §29.3), and the map
        // epoch that was last compared at.
        let mut rdma_say: Option<Option<hyperstor_client::rpc::verbs::Class>> = None;
        let mut rdma_checked = 0;
        // Whether its caller asked to move it (`StartRdma`), moved or not.
        let mut rdma_asked = false;
        // Which connection this is, for pushes and writes over different
        // ones (#845).
        let conn = self.served.get() + 1;
        self.served.set(conn);
        loop {
            let Ok((h, msg, payload)) = link.read_request().await else {
                link.shutdown();
                return;
            };
            // An older build can't decode a kind it doesn't know, and
            // drops the connection as above.
            if let Some((node, o)) = &*self.older.borrow()
                && o.unknown(*node, h.kind)
            {
                let _ = s.shutdown();
                return;
            }
            let reply = |m: &Msg, p: &[u8]| {
                let _ = tx.send(Frame::new(h.req, m, p));
            };
            // A session whose network began or stopped listing `ib` or
            // `roce`, or changed its service level, since it began (13-protocol.md
            // §13.2): dropped at its next request, checked once a map, so
            // its caller calls again under the map's new say, whatever
            // its own map says (a client's is only as new as its last
            // retry). Only where that can move it: a session on a queue
            // pair at any change, and one on its connection when the map
            // now lists one of them and its caller asked to move before, or
            // couldn't have known to (the network listed none when it
            // began). A session whose caller never asked while it could
            // (the map service's, a node's pings) stays as it is, as do
            // callers of builds that never move and sessions that stay
            // encrypted.
            {
                let map = self.map();
                if map.epoch != rdma_checked {
                    rdma_checked = map.epoch;
                    let now = s
                        .local_addr()
                        .ok()
                        .and_then(|a| hyperstor_client::rdma_class(&map, a.ip()));
                    let began = *rdma_say.get_or_insert(now);
                    let may_move =
                        link.name() != "tcp" || now.is_some() && (rdma_asked || began.is_none());
                    if began != now
                        && may_move
                        && speaks >= hyperstor_proto::RDMA_VERSION
                        && !peer.as_ref().is_some_and(|p| p.encrypted)
                    {
                        link.shutdown();
                        let _ = s.shutdown();
                        return;
                    }
                }
            }
            // A certificate revoked since the handshake (D384): the
            // connection is dropped at its next request, checked once a
            // map.
            if let Some(p) = &peer {
                let map = self.map();
                if map.epoch != checked {
                    checked = map.epoch;
                    if hyperstor_client::cert_revoked(&map, p) {
                        self.refuse_revoked(&s, p);
                        return;
                    }
                    // A session in plaintext whose address is now
                    // encrypted (D405): dropped, so its caller, who
                    // could have kept it, calls again and is answered
                    // `StartTlsEncrypted`, whatever its map says.
                    if offered && !p.encrypted && s.local_addr().is_ok_and(|a| map.encrypts(a.ip()))
                    {
                        let _ = s.shutdown();
                        return;
                    }
                }
            }
            // By the caller's certificate (D377), and in `require` only
            // what a connection starts with before one is shown.
            {
                let map = self.map();
                if let Err(why) = hyperstor_client::may_send(
                    map.data_tls == hyperstor_meta::DataTls::Require,
                    peer.as_ref().map(|p| &p.who),
                    &msg,
                    &map,
                ) {
                    if !refused {
                        refused = true;
                        metrics::ShardMetrics::add(&self.metrics.refused, 1);
                        eprintln!("hyperstord: device {}: {from} refused: {why}", self.me);
                    }
                    reply(&err(Code::Denied, &map, &why), &[]);
                    continue;
                }
            }
            if let Msg::Hello { instance: i, .. } = msg {
                instance = i;
            }
            if let Msg::Host { name } = &msg {
                host = name.clone();
            }
            // A blocklisted instance gets nothing more (06-metadata.md §4.1),
            // nor does a request under a blocklisted lease identity (D150).
            if !matches!(msg, Msg::Ping)
                && let Some(m) = fenced(&self.map(), instance, msg.target().map_or(0, |t| t.lease))
            {
                reply(&m, &[]);
                continue;
            }
            // A pool that requires capabilities serves a client only what
            // the connection holds one for (D371): a lookup in what it
            // showed, no key and no MAC per request.
            if let Some((to, key, write)) = msg.object_access()
                && self
                    .map()
                    .pools
                    .get(&to.pool)
                    .is_some_and(|p| p.capabilities)
                && let Err(why) = allowed(
                    &caps,
                    peer.as_ref().map(|p| p.who.role),
                    key,
                    write,
                    unix_now(),
                )
            {
                reply(&err(Code::Denied, &self.map(), why), &[]);
                continue;
            }
            // Dedup's domain keys are the cluster's services' alone
            // (34-dedup.md §37.10.1): a client that held one could test
            // whether a guessed unit is stored.
            if let Some((to, key, _)) = msg.object_access()
                && to.pool == hyperstor_meta::META_POOL
                && key.name.starts_with(b"dedup/key/")
                && let Some(p) = peer.as_ref()
                && !matches!(
                    p.who.role,
                    hyperstor_pki::Role::Node | hyperstor_pki::Role::Meta
                )
            {
                reply(
                    &err(
                        Code::Denied,
                        &self.map(),
                        "dedup keys are the cluster's own",
                    ),
                    &[],
                );
                continue;
            }
            // A read-only volume's chunks take no client's writes of data
            // (D420): dropping a snapshot's versions and flattening are the
            // map service's to refuse. Peers (instance 0) carry what a
            // primary already decided.
            if instance != 0
                && let Msg::Write { key, .. } | Msg::Exec { key, .. } = &msg
                && let Some(why) = read_only(&self.map(), key)
            {
                reply(&err(Code::Denied, &self.map(), why), &[]);
                continue;
            }
            if peer.is_none()
                && !counted
                && !matches!(
                    msg,
                    Msg::Hello { .. } | Msg::Ping | Msg::StartTls | Msg::StartTlsOffer { .. }
                )
            {
                counted = true;
                metrics::ShardMetrics::add(&self.metrics.unauthenticated, 1);
                if let Ok(a) = s.peer_addr() {
                    let mut seen = self.unauthenticated.borrow_mut();
                    // A flood of addresses is the count's to show.
                    if seen.len() < UNAUTHENTICATED_KEPT || seen.contains_key(&a.ip()) {
                        let e = seen.entry(a.ip()).or_insert((0, std::time::Instant::now()));
                        e.0 = e.0.saturating_add(1);
                        e.1 = std::time::Instant::now();
                    }
                }
            }
            match msg {
                Msg::StartTls | Msg::StartTlsOffer { .. } => {
                    let offer = match msg {
                        Msg::StartTlsOffer { encrypt } => Some(encrypt),
                        _ => None,
                    };
                    offered = offer.is_some();
                    let no = err(
                        Code::Invalid,
                        &self.map(),
                        "this node doesn't start TLS: it has no identity, or the cluster's mode is off",
                    );
                    let answered = hyperstor_client::rpc::answer_start_tls(
                        &s,
                        &tx,
                        h.req,
                        &self.answering_tls(s.local_addr().ok()),
                        no,
                        offer,
                    )
                    .await;
                    // The test hook: a kernel without TLS fails to keep
                    // the session (D414).
                    let answered = match answered {
                        Ok(Some(p))
                            if p.encrypted
                                && self
                                    .older
                                    .borrow()
                                    .as_ref()
                                    .is_some_and(|(n, o)| o.no_ktls(*n)) =>
                        {
                            Err(hyperstor_client::rpc::RpcError::Protocol(
                                "kernel TLS: No such file or directory (os error 2)".into(),
                            ))
                        }
                        a => a,
                    };
                    match answered {
                        // A revoked certificate is refused at the
                        // handshake (D384).
                        Ok(Some(p)) if hyperstor_client::cert_revoked(&self.map(), &p) => {
                            self.refuse_revoked(&s, &p);
                            return;
                        }
                        Ok(who) => {
                            checked = self.map().epoch;
                            if who.as_ref().is_some_and(|p| p.encrypted) {
                                metrics::ShardMetrics::add(&self.metrics.encrypted, 1);
                            }
                            // A host is who its certificate says, said or
                            // not (D377): realm bindings and capabilities
                            // go by this name, and one that left `Host`
                            // out would otherwise count as bound to none.
                            if let Some(p) = &who
                                && p.who.role == hyperstor_client::rpc::Role::Host
                            {
                                host = p.who.id.clone();
                            }
                            peer = who;
                        }
                        // The stream is mid-handshake: nothing more can
                        // be read from it as frames.
                        // A peer that gave up while this reactor was held
                        // fails one per connection: logged once a minute.
                        Err(e) => {
                            let n = self.tls_failed.borrow_mut().note(std::time::Instant::now());
                            match n {
                                Some(0) => eprintln!(
                                    "hyperstord: device {}: TLS with {from}: {e}",
                                    self.me
                                ),
                                Some(n) => eprintln!(
                                    "hyperstord: device {}: TLS with {from}: {e} \
                                     ({n} more handshakes failed since the last such line)",
                                    self.me
                                ),
                                None => {}
                            }
                            let _ = s.shutdown();
                            return;
                        }
                    }
                }
                Msg::StartRdma {
                    qpn,
                    psn,
                    lid,
                    gid,
                    window,
                    chunk,
                    mtu,
                } => {
                    rdma_asked = true;
                    let theirs = hyperstor_client::rpc::verbs::Params {
                        qpn,
                        psn,
                        lid,
                        gid,
                        window,
                        chunk,
                        mtu,
                    };
                    let no = err(
                        Code::Invalid,
                        &self.map(),
                        "this node keeps the session on its connection: the map lists no ib for its network, the node has no RDMA there, or the session is encrypted",
                    );
                    // The map's say for the address the caller reached
                    // this node at, which is what the caller asked it of
                    // (26-networks.md §29.3). A session that stays
                    // encrypted stays where it is: a queue pair's bytes
                    // aren't (D405).
                    let allowed = match s.local_addr() {
                        Ok(at) if !peer.as_ref().is_some_and(|p| p.encrypted) => {
                            hyperstor_client::rdma_class(&self.map(), at.ip())
                        }
                        _ => None,
                    };
                    let bulk = speaks >= hyperstor_proto::BULK_VERSION;
                    let answered = hyperstor_client::rpc::answer_start_rdma(
                        &s, &tx, h.req, theirs, allowed, bulk, no,
                    )
                    .await;
                    match answered {
                        // The session's frames come and go by the queue
                        // pair from here (13-protocol.md §13.2): replies
                        // get a new queue and its writer, and the
                        // connection's writer ends with the old one.
                        Ok(Some(moved)) => {
                            metrics::ShardMetrics::add(&self.metrics.rdma, 1);
                            let (moved_tx, moved_rx) = channel::<Frame>();
                            let out = moved.clone();
                            spawn(async move { out.write_from(moved_rx).await });
                            tx = moved_tx;
                            link = moved;
                        }
                        Ok(None) => {}
                        Err(_) => {
                            let _ = s.shutdown();
                            return;
                        }
                    }
                }
                Msg::Capability { sealed } => {
                    let keys = self.sealing.borrow().as_ref().map(|s| s.keys());
                    let opened = match keys {
                        None => Err("this node holds no sealing keys".to_string()),
                        Some(_) if caps.len() >= CAPABILITIES_MAX => Err(format!(
                            "a connection keeps at most {CAPABILITIES_MAX} capabilities"
                        )),
                        Some(k) => k
                            .open(&sealed, unix_now(), instance, &host)
                            .map_err(|e| e.to_string()),
                    };
                    match opened {
                        Ok(c) => {
                            caps.retain(|h| (h.lineage, h.branch) != (c.lineage, c.branch));
                            caps.push(c);
                            reply(
                                &Msg::Noted {
                                    map_epoch: self.map().epoch,
                                },
                                &[],
                            )
                        }
                        Err(why) => reply(&err(Code::Denied, &self.map(), why), &[]),
                    }
                }
                Msg::Hello { max_version, .. } => {
                    speaks = max_version.min(self.version());
                    reply(
                        &Msg::HelloOk {
                            version: self.version(),
                            node: self.me as u64,
                            map_epoch: self.map().epoch,
                        },
                        &[],
                    )
                }
                Msg::Ping => reply(&Msg::Pong, &[]),
                Msg::Host { .. } => reply(
                    &Msg::Noted {
                        map_epoch: self.map().epoch,
                    },
                    &[],
                ),
                Msg::Write { to, key, off, crcs } => {
                    metrics::ShardMetrics::add(&self.metrics.writes, 1);
                    metrics::ShardMetrics::add(&self.metrics.write_bytes, payload.len() as u64);
                    self.heat.request(
                        to.pool,
                        to.pg,
                        heat::volume_of(&key.name),
                        true,
                        payload.len() as u64,
                    );
                    self.write(
                        h.req,
                        instance,
                        to,
                        key,
                        off,
                        crcs,
                        payload,
                        None,
                        tx.clone(),
                    )
                    .await;
                }
                Msg::FsWrite {
                    to,
                    key,
                    off,
                    crcs,
                    version,
                } => {
                    metrics::ShardMetrics::add(&self.metrics.writes, 1);
                    metrics::ShardMetrics::add(&self.metrics.write_bytes, payload.len() as u64);
                    let file = match (key.ns, FileChunk::parse(&key.name)) {
                        (hyperstor_placement::NS_FS, Some((c, branch))) => FileWrite {
                            fence: ObjKey::new(
                                to.pool,
                                to.pg,
                                Namespace::Fs,
                                c.fence_name(branch),
                                0,
                            ),
                            version,
                            floor: (c.lineage, branch),
                        },
                        _ => {
                            reply(&err(Code::Invalid, &self.map(), "not a file chunk"), &[]);
                            continue;
                        }
                    };
                    self.write(
                        h.req,
                        instance,
                        to,
                        key,
                        off,
                        crcs,
                        payload,
                        Some(file),
                        tx.clone(),
                    )
                    .await;
                }
                Msg::FsFence {
                    to,
                    key,
                    version,
                    from,
                    end,
                    epoch,
                } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me
                            .fs_fence(instance, to, key, version, from, end, epoch)
                            .await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Repl {
                    to,
                    seq: _,
                    key,
                    off,
                    crcs,
                } => {
                    metrics::ShardMetrics::add(&self.metrics.repls, 1);
                    metrics::ShardMetrics::add(&self.metrics.repl_bytes, payload.len() as u64);
                    self.repl(h.req, conn, to, key, off, crcs, payload, tx.clone())
                        .await
                }
                Msg::Exec { to, key } => {
                    self.exec(h.req, instance, to, key, payload, tx.clone())
                        .await
                }
                Msg::Lease {
                    to,
                    key,
                    mode,
                    takeover,
                    label,
                } => {
                    let who = (instance, host.clone());
                    self.lease(h.req, who, to, key, mode, takeover, label, tx.clone())
                        .await
                }
                Msg::LeaseRelease { to, key } => {
                    self.lease_release(h.req, instance, to, key, tx.clone())
                        .await
                }
                Msg::LeaseDelegates { to, key, delegates } => {
                    self.lease_delegates(h.req, instance, to, key, delegates, tx.clone())
                        .await
                }
                Msg::LeasePromote {
                    to,
                    key,
                    label,
                    dry_run,
                } => {
                    let who = (instance, host.clone());
                    // A reply lost (the fault rig): handled, and the
                    // connection dropped once it is.
                    let lose = self
                        .older
                        .borrow()
                        .as_ref()
                        .is_some_and(|(node, o)| o.take_lost_reply(*node, h.kind));
                    if lose {
                        let (lost, mut rx) = channel::<Frame>();
                        self.lease_promote(h.req, who, to, key, label, dry_run, lost)
                            .await;
                        let _ = rx.recv().await;
                        let _ = s.shutdown();
                        return;
                    }
                    self.lease_promote(h.req, who, to, key, label, dry_run, tx.clone())
                        .await
                }
                Msg::LeaseRenew {
                    pool,
                    map_epoch,
                    leases,
                } => {
                    // From a task of its own: one check per lease.
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.lease_renew(pool, map_epoch, leases).await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::ReplExec { to, key, .. } => {
                    self.repl_exec(h.req, conn, to, key, payload, tx.clone())
                        .await
                }
                Msg::Lookup {
                    to,
                    key,
                    kv_from,
                    kv_to,
                    kv_limit,
                    sized,
                    read_ts,
                } => {
                    let (m, p) = self
                        .lookup(to, key, kv_from, kv_to, kv_limit, sized, read_ts)
                        .await;
                    reply(&m, &p);
                }
                Msg::PushObject { to, key } => {
                    metrics::ShardMetrics::add(&self.metrics.pushes, 1);
                    metrics::ShardMetrics::add(&self.metrics.push_bytes, payload.len() as u64);
                    self.push_object(h.req, conn, to, key, payload, tx.clone())
                        .await
                }
                Msg::PushKv { to, key } => {
                    metrics::ShardMetrics::add(&self.metrics.pushes, 1);
                    metrics::ShardMetrics::add(&self.metrics.push_bytes, payload.len() as u64);
                    self.push_kv(h.req, conn, to, key, payload, tx.clone())
                        .await
                }
                // Reads wait for the device off the connection's loop, so a
                // connection has many in flight (D190); each answer goes by
                // its request id.
                Msg::Read { to, key, off, len } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    let (pool, pg, vol) = (to.pool, to.pg, heat::volume_of(&key.name));
                    spawn(async move {
                        let arrived = std::time::Instant::now();
                        let spans = Spans::begin(len as usize);
                        let refs = speaks >= hyperstor_proto::REFS_VERSION;
                        // A content object never changes: any in-sync
                        // member serves it, not only the primary (D505).
                        let member = key.ns == hyperstor_proto::NS_CAS
                            && me.map().pg(to.pool, to.pg).and_then(|p| p.primary()) != Some(me.me);
                        let (m, p) = if member {
                            me.read_as(to, key, off, len, false, false, &spans).await
                        } else {
                            me.read(to, key, off, len, refs, &spans).await
                        };
                        me.heat.request(pool, pg, vol, false, p.len() as u64);
                        me.metrics.read_latency.observe(arrived.elapsed());
                        metrics::ShardMetrics::add(&me.metrics.reads, 1);
                        metrics::ShardMetrics::add(&me.metrics.read_bytes, p.len() as u64);
                        let f = Frame::shared(req, &m, &p);
                        read_timed(spans, &m, len, &p);
                        let _ = tx.send(f);
                    });
                }
                // Cut off from the map service (test hook): its messages
                // don't arrive.
                Msg::Fence { .. } | Msg::MapPush { .. } if self.cut_off() => {}
                Msg::Fence { epoch, pgs } => {
                    let me = self.clone();
                    let tx = tx.clone();
                    let req = h.req;
                    for k in &pgs {
                        let mut f = self.fenced.borrow_mut();
                        let e = f.entry(*k).or_default();
                        if epoch > *e {
                            *e = epoch;
                            self.fenced_at
                                .borrow_mut()
                                .insert(*k, std::time::Instant::now());
                        }
                    }
                    // Answer once every write already accepted for these
                    // PGs has been answered.
                    spawn(async move {
                        while pgs
                            .iter()
                            .any(|k| me.pg_inflight.borrow().get(k).copied().unwrap_or(0) > 0)
                        {
                            sleep(Duration::from_millis(1)).await;
                        }
                        let _ = tx.send(Frame::new(req, &Msg::FenceOk, &[]));
                    });
                }
                Msg::ScrubNow { .. } if self.cut_off() => {}
                Msg::ScrubNow { pgs, deep, cancel } => {
                    let mut asked = self.scrub_asked.borrow_mut();
                    let mut queued = 0;
                    for k in pgs {
                        if cancel {
                            asked.remove(&k);
                        } else if self.scrubs(k).is_some() {
                            *asked.entry(k).or_default() |= deep;
                            queued += 1;
                        }
                    }
                    drop(asked);
                    reply(&Msg::ScrubNowOk { queued }, &[]);
                }
                Msg::MapPush { map, .. } => {
                    if let Ok(m) = ClusterMap::decode(&map) {
                        self.client.install_map(m);
                    }
                    reply(&Msg::MapPushOk, &[]);
                }
                Msg::ReadAt {
                    to,
                    key,
                    layers,
                    off,
                    len,
                } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    let (pool, pg, vol) = (to.pool, to.pg, heat::volume_of(&key.name));
                    spawn(async move {
                        let arrived = std::time::Instant::now();
                        let spans = Spans::begin(len as usize);
                        let refs = speaks >= hyperstor_proto::REFS_VERSION;
                        let (m, p) = me
                            .read_at(to, key, layers, off, len, true, refs, &spans)
                            .await;
                        me.heat.request(pool, pg, vol, false, p.len() as u64);
                        me.metrics.read_latency.observe(arrived.elapsed());
                        metrics::ShardMetrics::add(&me.metrics.reads, 1);
                        metrics::ShardMetrics::add(&me.metrics.read_bytes, p.len() as u64);
                        let f = Frame::shared(req, &m, &p);
                        read_timed(spans, &m, len, &p);
                        let _ = tx.send(f);
                    });
                }
                Msg::Sources {
                    to,
                    key,
                    layers,
                    off,
                    len,
                } => {
                    let (m, p) = self
                        .read_at(to, key, layers, off, len, false, false, &Spans::off())
                        .await;
                    reply(&m, &p);
                }
                Msg::Versions { to, key } => {
                    let m = match self.check(&to, true).await {
                        Err(m) => m,
                        Ok(_) => match engine_key(&to, &key) {
                            Ok(k) => Msg::VersionsOk {
                                versions: self
                                    .off_reactor(IndexPath::Client, |sh| sh.versions(&k))
                                    .await,
                            },
                            Err(()) => err(Code::Invalid, &self.map(), "bad namespace"),
                        },
                    };
                    reply(&m, &[]);
                }
                Msg::DropVersions {
                    to,
                    key,
                    from,
                    upto,
                } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.drop_versions(instance, to, key, from, upto).await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Flatten { to, key, layers } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.flatten(instance, to, key, layers).await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Watch { to, key, version } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.watch(to, key, version).await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Quiesced { to, key, token } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.quiesced(to, key, token).await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Snapshot { to, key, token } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.snapshot(instance, to, key, token, payload).await;
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Quiesce { to, key, token } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = match me.hold(to, key, token).await {
                            Ok(_) => Msg::ExecOk,
                            Err(m) => m,
                        };
                        let _ = tx.send(Frame::new(req, &m, &[]));
                    });
                }
                Msg::Release { to, key, token } => {
                    if let Ok(okey) = engine_key(&to, &key)
                        && self
                            .quiesce
                            .borrow()
                            .get(&okey)
                            .is_some_and(|q| q.token == token)
                    {
                        self.resume(&okey);
                    }
                    reply(&Msg::ExecOk, &[]);
                }
                Msg::ReadCopy {
                    to,
                    key,
                    layers,
                    off,
                    len,
                } => {
                    // Off the connection's loop, as it may wait for writes
                    // queued before it (D190).
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let spans = Spans::begin(len as usize);
                        let (m, p) = match layers {
                            Some(l) => {
                                me.read_at_as(to, key, l, off, len, true, false, false, &spans)
                                    .await
                            }
                            None => me.read_as(to, key, off, len, false, false, &spans).await,
                        };
                        let f = Frame::shared(req, &m, &p);
                        read_timed(spans, &m, len, &p);
                        let _ = tx.send(f);
                    });
                }
                Msg::Fetch { to, key } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let (m, p) = me.fetch(to, key).await;
                        let _ = tx.send(Frame::owned(req, &m, p));
                    });
                }
                Msg::FetchPart {
                    to,
                    key,
                    first,
                    kv_from,
                } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let (m, p) = me.fetch_part(to, key, first, kv_from).await;
                        let _ = tx.send(Frame::owned(req, &m, p));
                    });
                }
                Msg::Digests { .. } if self.no_digests.get() => {
                    reply(&err(Code::Invalid, &self.map(), "unsupported request"), &[])
                }
                Msg::DedupLookup {
                    to,
                    domain,
                    ids,
                    from,
                } => {
                    let m = self.dedup_answer(to, domain, ids, from).await;
                    reply(&m, &[]);
                }
                Msg::DedupConvert { to, name, version } => {
                    let m = self.dedup_convert(to, name, version).await;
                    reply(&m, &[]);
                }
                Msg::DedupUndo {
                    to,
                    max_bytes,
                    pace,
                } => {
                    // A batch takes a while: answered from a task of its
                    // own, as replication on this connection goes on.
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let m = me.dedup_undo(to, max_bytes, pace).await;
                        let _ = tx.send(Frame::owned(req, &m, Vec::new()));
                    });
                }
                Msg::Digests { to, deep } => {
                    // Answered from a task of its own: a deep read takes a
                    // while, and replication on this connection goes on.
                    // A light one waits for a turn (I531); a deep one is a
                    // scrub's, paced by its own rate.
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let (m, p) = if deep {
                            me.digests(to, deep).await
                        } else {
                            match me.answer_turn().await {
                                Some(_turn) => me.digests(to, deep).await,
                                None => (me.gave_up(), Vec::new()),
                            }
                        };
                        let _ = tx.send(Frame::owned(req, &m, p));
                    });
                }
                Msg::Holds { to } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let (m, p) = match me.answer_turn().await {
                            Some(_turn) => me.holds(to).await,
                            None => (me.gave_up(), Vec::new()),
                        };
                        let _ = tx.send(Frame::owned(req, &m, p));
                    });
                }
                Msg::Referring { to, after } => {
                    let (me, tx, req) = (self.clone(), tx.clone(), h.req);
                    spawn(async move {
                        let (m, p) = match me.answer_turn().await {
                            Some(_turn) => me.referring(to, after).await,
                            None => (me.gave_up(), Vec::new()),
                        };
                        let _ = tx.send(Frame::owned(req, &m, p));
                    });
                }
                Msg::Push { to, key, crcs } => {
                    metrics::ShardMetrics::add(&self.metrics.pushes, 1);
                    metrics::ShardMetrics::add(&self.metrics.push_bytes, payload.len() as u64);
                    self.push(h.req, conn, to, key, crcs, payload, tx.clone())
                        .await
                }
                _ => reply(&err(Code::Invalid, &self.map(), "unsupported request"), &[]),
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn write(
        self: &Rc<Self>,
        req: u64,
        instance: u64,
        to: Target,
        key: WireKey,
        off: u64,
        crcs: Vec<u32>,
        data: IoBuf,
        file: Option<FileWrite>,
        tx: Sender<Frame>,
    ) {
        let arrived = std::time::Instant::now();
        // A large write is timed stage by stage, where stages are
        // ([`Spans`]).
        let spans = Spans::begin(data.len());
        // Every write is answered once: an error is counted here, success
        // is timed where it's answered.
        let counts = self.metrics.clone();
        let send = move |m: Msg| {
            if matches!(m, Msg::Error { .. }) {
                metrics::ShardMetrics::add(&counts.write_errors, 1);
            }
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        let pg = match self.check(&to, true).await {
            Ok(p) => p,
            Err(m) => return send(m),
        };
        if let Some(f) = &file {
            self.know_fence(&f.fence, to.pg_epoch).await;
        }
        spans.mark();
        if verify_crcs(&data, &crcs).is_err() {
            return send(err(Code::Checksum, &self.map(), "payload checksum"));
        }
        spans.lap(Stage::NodeWriteVerify);
        let Ok(okey) = engine_key(&to, &key) else {
            return send(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        // Connect to every replica first; then queue everything with no
        // wait in between, so every copy sees writes in the same order.
        let (conns, fills) = match self.replicas(&to, &pg).await {
            Ok(c) => c,
            Err(m) => return send(m),
        };
        // Checked again after the last wait: a write queued from here on
        // comes after the map that blocklists its sender.
        if let Some(m) = fenced(&self.map(), instance, to.lease) {
            return send(m);
        }
        // A file's write under an epoch a snapshot closed, by the same map
        // and with no wait from here to its queueing (D508): one that
        // passes is queued before this node takes the map with the floor,
        // so before the map service hears it holds it and the snapshot
        // ends.
        if let Some(f) = &file {
            let floor = self.map().fs_floors.get(&f.floor).copied().unwrap_or(0);
            if key.version < floor {
                return send(err(
                    Code::Snapshotted,
                    &self.map(),
                    format!("epoch {} is closed: the floor is {floor}", key.version),
                ));
            }
        }
        if let Err(m) = self.replicas_current(&to, &conns, &fills) {
            return send(m);
        }
        // Being repaired from a member (`repair_own`): queued now, the
        // write could be overwritten by the copy fetched. Rare; retried.
        if !self.exec_locks.borrow().is_empty() && self.exec_locks.borrow().contains(&okey) {
            return send(err(Code::Unavailable, &self.map(), "object being repaired"));
        }
        // A file's write against its fence, with no wait from here to its
        // queueing: a fence sets its newer version once every queued
        // commit is done, so a write that passed the older one is in the
        // engine before the fence cuts, and every later one is refused
        // (D483).
        let is_file = file.is_some();
        if let Some(f) = file {
            let known = self
                .fences
                .borrow()
                .get(&f.fence)
                .filter(|e| e.0 == to.pg_epoch)
                .map(|e| (e.1, e.2));
            let Some((fenced_at, done)) = known else {
                return send(err(
                    Code::Unavailable,
                    &self.map(),
                    "the file's fence is being read",
                ));
            };
            if fenced_at > f.version {
                return send(err(
                    Code::Truncated,
                    &self.map(),
                    format!(
                        "data version {} is older than the file's fence, {fenced_at}",
                        f.version
                    ),
                ));
            }
            if fenced_at == f.version && !done {
                return send(err(
                    Code::Unavailable,
                    &self.map(),
                    "the file's fence is cutting",
                ));
            }
        }
        // A volume's blocks of zeros are dropped rather than written
        // (34-dedup.md §37.4 A), decided on the chunk as committed, with
        // no wait from here to the queueing. An earlier write to the same
        // blocks was answered once committed, so it is seen; the chunk's
        // other versions and branches change only by lists queued in
        // order before this one, or after. Nothing here waited for the
        // shard to be idle: while a commit is in flight the chunk isn't
        // looked at, and the zeros are written as data, as before D491
        // (I610: `borrow` panicked, crash-looping the pilot's nodes).
        let decided = if is_file {
            None
        } else {
            zero_blocks(&data, &crcs).and_then(|z| {
                let sh = self.looking(IndexPath::Client, self.shard.peek()?);
                zero_write_effects(&sh, &okey, off, &data, &crcs, &z)
            })
        };
        if let Some((_, dropped)) = &decided {
            metrics::ShardMetrics::add(&self.metrics.write_zero_blocks, *dropped);
        }
        let decided = decided.map(|(e, _)| e);
        if decided.as_ref().is_some_and(|e| e.is_empty()) {
            // Nothing to drop: the version doesn't hold the blocks.
            self.metrics.write_latency.observe(arrived.elapsed());
            return send(Msg::WriteOk { revision: 0 });
        }
        // Counted until answered, so a fence waits for it.
        *self
            .pg_inflight
            .borrow_mut()
            .entry((to.pool, to.pg))
            .or_default() += 1;
        let seq = {
            let mut seqs = self.seqs.borrow_mut();
            let s = seqs.entry((to.pool, to.pg)).or_default();
            *s += 1;
            *s
        };
        // A write as it came, or the list decided for its zeros, which a
        // replica from before D279 gets as plain writes.
        let (repl, lists) = match &decided {
            None => (
                Msg::Repl {
                    to,
                    seq,
                    key: key.clone(),
                    off,
                    crcs: crcs.clone(),
                },
                None,
            ),
            Some(e) => {
                let plain: Vec<_> = e.iter().cloned().map(WireOp::without_crcs).collect();
                (
                    Msg::ReplExec {
                        to,
                        seq,
                        key: key.clone(),
                    },
                    Some((IoBuf::from(encode_ops(e)), IoBuf::from(encode_ops(&plain)))),
                )
            }
        };
        let body_for = |c: &Conn| match &lists {
            None => &data,
            Some((_, plain)) if c.version() < hyperstor_proto::WRITE_CRCS_VERSION => plain,
            Some((body, _)) => body,
        };
        // One payload for every replica's frame and the engine, sent and
        // written from where it arrived when large (HS5b, I343).
        let remote: Vec<_> = conns
            .iter()
            .map(|(d, c)| (*d, c.start_shared(&repl, body_for(c))))
            .collect();
        let deadline = std::time::Instant::now() + REPL_TIMEOUT;
        let filling: Vec<_> = fills
            .iter()
            .map(|(d, c)| {
                *self
                    .fill_inflight
                    .borrow_mut()
                    .entry((to.pool, to.pg, *d))
                    .or_default() += 1;
                (*d, c.start_shared(&repl, body_for(c)))
            })
            .collect();
        spans.mark();
        let ops = match decided {
            None => vec![Op::Write {
                off,
                data,
                // Checked against the data above (I306).
                crcs: Some(crcs),
            }],
            Some(e) => e.into_iter().filter_map(|o| engine_op(&okey, o)).collect(),
        };
        let local = self.enqueue(OpList { key: okey, ops });
        let me = self.clone();
        let (pool, pgn) = (to.pool, to.pg);
        spawn(async move {
            for (d, f) in filling {
                if !matches!(f.await, Ok((Msg::ReplOk { .. }, _))) {
                    me.fill_failed(pool, pgn, d);
                }
                if let Some(n) = me.fill_inflight.borrow_mut().get_mut(&(pool, pgn, d)) {
                    *n -= 1;
                }
            }
        });
        let me2 = self.clone();
        spawn(async move {
            let r = local.await;
            spans.lap(Stage::NodeWriteCommit);
            let m = me2.metrics.clone();
            let failed = me2.await_replicas(to, remote, deadline).await;
            spans.lap(Stage::NodeWriteReplicas);
            let m2 = me2.clone();
            let _inflight = InflightGuard(me2, (to.pool, to.pg));
            let ok = r.is_ok() && failed.is_none();
            let failed_dev = m2.failed.get();
            if ok {
                // Counted before the answer goes: whoever gets it finds
                // its stages counted.
                spans.end(
                    Stage::NodeWrite,
                    &[
                        Stage::NodeWriteVerify,
                        Stage::NodeWriteCommit,
                        Stage::NodeWriteReplicas,
                    ],
                );
            }
            send(match (r, failed) {
                (Ok(c), None) => Msg::WriteOk {
                    revision: c.revision,
                },
                (Err(e), _) if failed_dev => Msg::Error {
                    code: Code::Unavailable,
                    map_epoch: 0,
                    detail: format!("device failed: {e}"),
                },
                (Err(e), _) => Msg::Error {
                    code: commit_code(&e),
                    map_epoch: 0,
                    detail: e,
                },
                (_, Some(e)) => Msg::Error {
                    code: Code::Unavailable,
                    map_epoch: 0,
                    detail: format!("replica: {e}"),
                },
            });
            if ok {
                m.write_latency.observe(arrived.elapsed());
            }
        });
    }

    /// Waits for each replica's answer to a replicated change until
    /// `deadline` (the operation timeout from when it was sent), with one
    /// timer for them all. A member that doesn't answer in time, or whose
    /// connection breaks, is reported to the map service, which takes it
    /// out of the PG (D91). The first failure, if any.
    async fn await_replicas<F>(
        self: &Rc<Self>,
        to: Target,
        remote: Vec<(u32, F)>,
        deadline: std::time::Instant,
    ) -> Option<String>
    where
        F: Future<Output = Result<hyperstor_client::rpc::Reply, hyperstor_client::rpc::RpcError>>,
    {
        let failed: RefCell<Option<String>> = RefCell::new(None);
        // The member being waited for, when the time runs out.
        let waiting = Cell::new(None);
        let all = async {
            for (d, f) in remote {
                waiting.set(Some(d));
                let why = match f.await {
                    Ok((Msg::ReplOk { .. }, _)) => continue,
                    Ok((Msg::Error { detail, .. }, _)) => detail,
                    Ok((m, _)) => format!("unexpected {m:?}"),
                    Err(e) => {
                        self.report_slow(to, d);
                        e.to_string()
                    }
                };
                failed.borrow_mut().get_or_insert(why);
            }
        };
        let in_time = {
            let mut all = std::pin::pin!(all);
            let mut expired = std::pin::pin!(self.deadlines.at(deadline));
            std::future::poll_fn(|cx| {
                if all.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                if expired.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                Poll::Pending
            })
            .await
        };
        if !in_time && let Some(d) = waiting.get() {
            self.report_slow(to, d);
            failed
                .borrow_mut()
                .get_or_insert(format!("device {d} didn't answer within {REPL_TIMEOUT:?}"));
        }
        failed.into_inner()
    }

    /// Tells the map service, once per PG epoch, that `device` is too slow
    /// for the PG (D91).
    fn report_slow(self: &Rc<Self>, to: Target, device: u32) {
        let k = (to.pool, to.pg, to.pg_epoch, device);
        if !self.slow_reported.borrow_mut().insert(k) {
            return;
        }
        let me = self.clone();
        spawn(async move {
            let _ = me
                .client
                .call_meta(&Msg::MemberSlow {
                    reporter: me.me,
                    pool: to.pool,
                    pg: to.pg,
                    pg_epoch: to.pg_epoch,
                    device,
                })
                .await;
        });
    }

    /// Whether a write may still go to the replicas [`Self::replicas`]
    /// chose: checked after the writer's last wait, with none from here to
    /// its queueing and sending, which is when the PG's other work counts
    /// it (#330). Refused writes are retried by clients, on the map as it
    /// is then.
    /// - The PG's epoch moved: the replicas may have changed.
    /// - The PG began splitting here: its objects may be listed and moved
    ///   already. A write queued now would land in the old PG on every
    ///   copy, acknowledged, and be dropped by catching up once the object
    ///   is in the new PG.
    /// - A backfill ended: its target is required now, and then an acting
    ///   member at a new epoch. A best-effort copy sent to it isn't waited
    ///   for; one it refused would leave the PG's new member, and so
    ///   possibly its new primary, without an acknowledged write.
    /// - Pushes to one of the replicas began, over another connection: the
    ///   write could arrive before a push of its object as it was before
    ///   it, which would undo it there ([`Ordered`]).
    fn replicas_current(
        &self,
        to: &Target,
        conns: &[(u32, Conn)],
        fills: &[(u32, Conn)],
    ) -> Result<(), Msg> {
        let map = self.map();
        if map
            .pg(to.pool, to.pg)
            .is_none_or(|p| p.epoch != to.pg_epoch)
        {
            return Err(err(Code::StaleMap, &map, "PG epoch changed"));
        }
        if self.splitting.borrow().contains_key(&(to.pool, to.pg)) {
            return Err(err(Code::Unavailable, &map, "PG splitting"));
        }
        let required = self.required.borrow();
        if fills
            .iter()
            .any(|(d, _)| required.contains(&(to.pool, to.pg, *d)))
        {
            return Err(err(Code::Unavailable, &map, "a backfill ended"));
        }
        let ordered = self.ordered.borrow();
        if !ordered.is_empty()
            && conns.iter().chain(fills).any(|(d, c)| {
                ordered
                    .get(&(to.pool, to.pg, *d))
                    .is_some_and(|(o, _)| !o.same(c))
            })
        {
            return Err(err(Code::Unavailable, &map, "a copy is being pushed"));
        }
        Ok(())
    }

    /// Connections to a PG's replicas for a write: acting members, which
    /// must all answer, and backfill targets, which get it too (so they
    /// miss nothing after their copy), best effort. Refused when too few
    /// copies are acting.
    async fn replicas(
        self: &Rc<Self>,
        to: &Target,
        pg: &PgInfo,
    ) -> Result<(Vec<(u32, Conn)>, Vec<(u32, Conn)>), Msg> {
        let map = self.map();
        // The pool may have been deleted since (D181).
        let Some(pool) = map.pools.get(&to.pool) else {
            return Err(err(Code::NotFound, &map, "no such pool"));
        };
        if (pg.acting_count() as u8) < pool.min_size {
            return Err(err(Code::Unavailable, &map, "too few copies"));
        }
        let mut conns = Vec::new();
        // Members being filled now: live ones (a down member waits).
        let filling = map.filling(pg);
        let required: Vec<u32> = filling
            .iter()
            .copied()
            .filter(|d| self.required.borrow().contains(&(to.pool, to.pg, *d)))
            .collect();
        for d in pg
            .acting
            .iter()
            .skip(1)
            .filter(|d| **d != NO_DEVICE)
            .chain(required.iter())
        {
            let Some(conn) = self.write_conn(&map, to, *d).await else {
                return Err(err(Code::Unavailable, &map, "replica has no address"));
            };
            match conn {
                Ok(c) => conns.push((*d, c)),
                Err(e) => {
                    // An acting member this primary can't reach is taken
                    // out of the PG as a slow one is (D91): its node may be
                    // up for everyone else (a partition between two nodes).
                    if pg.acting.contains(d) {
                        self.report_slow(*to, *d);
                    }
                    return Err(err(Code::Unavailable, &map, format!("replica: {e}")));
                }
            }
        }
        let mut fills = Vec::new();
        for d in filling.into_iter().filter(|d| !required.contains(d)) {
            match self.write_conn(&map, to, d).await {
                Some(Ok(c)) => fills.push((d, c)),
                _ => self.fill_failed(to.pool, to.pg, d),
            }
        }
        Ok((conns, fills))
    }

    /// An atomic operation list on one object (06-metadata.md §4.2). The
    /// primary decides the assertions against the object as it is once
    /// every queued commit is done, holding the key so no other list on it
    /// is decided meanwhile; then it queues the effects here and sends them
    /// to every replica with no wait in between, so every copy applies them
    /// in the same order as writes. Replicas apply effects only: revisions
    /// differ between copies, so assertions are on attributes (I6).
    async fn exec(
        self: &Rc<Self>,
        req: u64,
        instance: u64,
        to: Target,
        key: WireKey,
        payload: IoBuf,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        let Some(ops) = decode_ops_as(self.version(), &payload) else {
            return send(err(Code::Invalid, &self.map(), "malformed operation list"));
        };
        if let Err((code, why)) = check_write_crcs(&ops) {
            return send(err(code, &self.map(), why));
        }
        self.kv_wrote(&to, &key);
        // A content object stored: its candidate's PG is told to convert
        // (34-dedup.md §37.10.3, D546).
        let stored = (key.ns == hyperstor_proto::NS_CAS
            && ops.iter().any(|o| matches!(o, WireOp::Write { .. })))
        .then(|| (self.clone(), to.pool, key.name.clone()));
        let pg_of = (to.pool, to.pg, to.pg_epoch);
        let decide =
            |me: &Self, okey: &ObjKey| match me.reads_before(pg_of, okey, &ops).and_then(|()| {
                me.assertions_hold(okey, &ops)
                    .map_err(|why| err(Code::Conflict, &me.map(), why))
            }) {
                Err(m) => Err(m),
                Ok(()) => {
                    let mut effects = Vec::new();
                    for o in ops.iter().filter(|o| !o.is_assertion()) {
                        match o {
                            // Decided here: never reaches the engine or the
                            // replicas.
                            WireOp::ForgetReads => me.read_marks.borrow_mut().forget(
                                okey,
                                pg_of.2,
                                hyperstor_client::random_u64,
                            ),
                            // Decided here, on the object and its chunk as they
                            // are now (D357).
                            WireOp::ZeroRange { off, len, fill } => {
                                let sh = me.look(IndexPath::Client);
                                let more = zero_range_effects(
                                    &sh,
                                    okey,
                                    !effects.is_empty(),
                                    *off,
                                    *len,
                                    *fill,
                                )
                                .map_err(|why| err(Code::Invalid, &me.map(), why))?;
                                effects.extend(more);
                            }
                            o => effects.push(o.clone()),
                        }
                    }
                    Ok(effects)
                }
            };
        let done = self.decide_and_apply(instance, to, key, decide).await;
        spawn(async move {
            let done = done.await;
            let ok = done.is_ok();
            send(match done {
                Ok(()) => Msg::ExecOk,
                Err(m) => m,
            });
            if ok && let Some((me, pool, name)) = stored {
                me.dedup_stored(pool, name).await;
            }
        });
    }

    /// A file's fence as its PG's primary (D483): takes `version` unless
    /// the fence has a newer one (or has cut at this one), then drops the
    /// file's bytes in the PG in `[from, end)`, `end` [`FENCE_TO_END`]
    /// for a truncate (the chunk holding `from` cut there) or a punched
    /// hole's end (its blocks dropped, partial ones zeroed), and marks
    /// the cut done.
    /// Only chunk versions at `epoch` or later are cut: those before it
    /// are snapshots' (D508).
    /// The answer: `ExecOk`, or why not; any step may be retried.
    #[allow(clippy::too_many_arguments)]
    async fn fs_fence(
        self: &Rc<Self>,
        instance: u64,
        to: Target,
        key: WireKey,
        version: u64,
        from: u64,
        end: u64,
        epoch: u64,
    ) -> Msg {
        let Some((fence, branch)) = (key.ns == hyperstor_placement::NS_FS)
            .then(|| FileChunk::parse_fence(&key.name))
            .flatten()
        else {
            return err(Code::Invalid, &self.map(), "not a file's fence");
        };
        let answered = Cell::new(false);
        let took = self
            .decide_and_apply(instance, to, key.clone(), |me, okey| {
                let (at, done) = fence_state(&me.look(IndexPath::Client), okey);
                if at > version || (at == version && done) {
                    me.set_fence(okey, to.pg_epoch, at, done);
                    answered.set(true);
                    return Ok(Vec::new());
                }
                // Writes refused from now: those that passed are queued.
                me.set_fence(okey, to.pg_epoch, version, false);
                let mut effects = vec![
                    WireOp::Touch,
                    WireOp::SetAttr(FENCE_VERSION.to_vec(), version.to_be_bytes().to_vec()),
                    WireOp::SetAttr(FENCE_DONE.to_vec(), vec![0]),
                ];
                // What it hides of versions it keeps for snapshots, for
                // the space walk (D565); none to hide under epoch 0.
                if epoch > 0 {
                    use hyperstor_proto::space::{CUTS_ATTR, Cut, add_cut, decode_cuts};
                    let mut cuts = me
                        .look(IndexPath::Client)
                        .attrs(okey)
                        .and_then(|a| a.get(CUTS_ATTR))
                        .map(|b| decode_cuts(b))
                        .unwrap_or_default();
                    add_cut(&mut cuts, Cut { epoch, from, end });
                    effects.push(WireOp::SetAttr(
                        CUTS_ATTR.to_vec(),
                        hyperstor_proto::space::encode_cuts(&cuts),
                    ));
                }
                Ok(effects)
            })
            .await
            .await;
        if let Err(m) = took {
            return m;
        }
        if answered.get() {
            return Msg::ExecOk;
        }
        // Every write that passed the older version was committed before
        // the version was taken (`decide_and_apply` decides once the queue
        // is empty, with no wait before the version is set): the chunks
        // they made are listed, and every copy applies the cut after them.
        let mut prefix = fence.lineage.to_be_bytes().to_vec();
        prefix.extend_from_slice(&fence.inode.to_be_bytes());
        let mut past = prefix.clone();
        past.extend_from_slice(&[0xff; 32]);
        let (lo, hi) = (
            ObjKey::new(to.pool, to.pg, Namespace::Fs, prefix, 0),
            ObjKey::new(to.pool, to.pg, Namespace::Fs, past, 0),
        );
        let keys = self
            .off_reactor(IndexPath::Client, |sh| sh.list(&lo, &hi))
            .await;
        if let Err(m) = self.unsplit(&to) {
            return m;
        }
        let size = 1u64 << fence.shift;
        for k in keys {
            let Some((c, b)) = FileChunk::parse(&k.name) else {
                continue;
            };
            let start = c.chunk.saturating_mul(size);
            if b != branch
                || k.version < epoch
                || start.saturating_add(size) <= from
                || start >= end
            {
                continue;
            }
            let wk = WireKey {
                ns: hyperstor_placement::NS_FS,
                name: k.name.clone(),
                version: k.version,
            };
            // The chunk holding the cut keeps what is before it: its
            // blocks past it unmapped, and the block holding it, which a
            // truncate keeps whole, written again with zeros from the cut.
            let at = from.saturating_sub(start);
            let decide = async |me: &Self, okey: &ObjKey| -> Result<Vec<WireOp>, Msg> {
                let Some(size) = me.look(IndexPath::Client).stat(okey).map(|s| s.size) else {
                    return Ok(Vec::new());
                };
                if start >= from && start.saturating_add(1 << fence.shift) <= end {
                    return Ok(vec![WireOp::Delete]);
                }
                if end != FENCE_TO_END {
                    return punch_effects(me, okey, size, from.max(start) - start, end - start)
                        .await;
                }
                if size <= at {
                    return Ok(Vec::new());
                }
                let mut effects = vec![WireOp::Truncate(at)];
                let block = at / FS_BLOCK * FS_BLOCK;
                if at != block {
                    let mut kept = match me
                        .device_read(ReadKind::Background, |sh| {
                            sh.read_begin(okey, block, FS_BLOCK)
                        })
                        .await
                    {
                        Ok(b) => b.to_vec(),
                        Err(EngineError::NotFound) => vec![0; FS_BLOCK as usize],
                        Err(e) => return Err(err(Code::Io, &me.map(), e.to_string())),
                    };
                    kept[(at - block) as usize..].fill(0);
                    effects.push(WireOp::Write {
                        off: block,
                        data: kept,
                    });
                }
                Ok(effects)
            };
            let cut = self
                .decide_and_apply_with(instance, to, wk, decide)
                .await
                .await;
            if let Err(m) = cut {
                return m;
            }
        }
        let done = self
            .decide_and_apply(instance, to, key.clone(), |me, okey| {
                Ok(
                    if fence_state(&me.look(IndexPath::Client), okey).0 == version {
                        vec![WireOp::SetAttr(FENCE_DONE.to_vec(), vec![1])]
                    } else {
                        Vec::new()
                    },
                )
            })
            .await
            .await;
        match done {
            Ok(()) => {
                if let Ok(okey) = engine_key(&to, &key) {
                    let now = self
                        .fences
                        .borrow()
                        .get(&okey)
                        .is_some_and(|e| e.0 == to.pg_epoch && e.1 == version);
                    if now {
                        self.set_fence(&okey, to.pg_epoch, version, true);
                    }
                }
                Msg::ExecOk
            }
            Err(m) => m,
        }
    }

    /// Reads fence `key` from the engine into `fences` unless it is known
    /// at PG epoch `epoch` (D483).
    async fn know_fence(&self, key: &ObjKey, epoch: u64) {
        if self.fences.borrow().get(key).is_some_and(|e| e.0 == epoch) {
            return;
        }
        let (version, done) = {
            let sh = self.look_idle(IndexPath::Client).await;
            fence_state(&sh, key)
        };
        // A fence that took a version meanwhile knows better.
        if !self.fences.borrow().get(key).is_some_and(|e| e.0 == epoch) {
            self.set_fence(key, epoch, version, done);
        }
    }

    fn set_fence(&self, key: &ObjKey, epoch: u64, version: u64, done: bool) {
        let mut f = self.fences.borrow_mut();
        if f.len() >= FENCES_KEPT && !f.contains_key(key) {
            f.clear();
        }
        f.insert(key.clone(), (epoch, version, done));
    }

    /// Changes one object as its primary (06-metadata.md §4.2): holding the
    /// key, once every queued commit is done, `decide` looks at the object
    /// as it is and returns the effects to apply (or the answer, if
    /// none); then they are queued here and sent to every replica with no
    /// wait in between, so every copy applies them in the same order as
    /// writes. Replicas apply effects only: revisions differ between
    /// copies, so decisions rest on attributes (I6). The future returned
    /// resolves once every copy has them.
    async fn decide_and_apply(
        self: &Rc<Self>,
        instance: u64,
        to: Target,
        key: WireKey,
        decide: impl FnOnce(&Self, &ObjKey) -> Result<Vec<WireOp>, Msg>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Msg>>>> {
        self.decide_and_apply_with(instance, to, key, async |me: &Self, okey: &ObjKey| {
            decide(me, okey)
        })
        .await
    }

    /// [`Self::decide_and_apply`] with a `decide` that may wait, for reads
    /// on the ring (`flatten`): the key stays held meanwhile, so this
    /// primary's writes to it are refused and retried, as during a repair,
    /// and the fence is checked again once `decide` is done.
    async fn decide_and_apply_with(
        self: &Rc<Self>,
        instance: u64,
        to: Target,
        key: WireKey,
        decide: impl AsyncFnOnce(&Self, &ObjKey) -> Result<Vec<WireOp>, Msg>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Msg>>>> {
        let fail = |m: Msg| -> std::pin::Pin<Box<dyn Future<Output = Result<(), Msg>>>> {
            Box::pin(async move { Err(m) })
        };
        let pg = match self.check(&to, true).await {
            Ok(p) => p,
            Err(m) => return fail(m),
        };
        let Ok(okey) = engine_key(&to, &key) else {
            return fail(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        let (conns, fills) = match self.replicas(&to, &pg).await {
            Ok(c) => c,
            Err(m) => return fail(m),
        };
        let unlock = |me: &Self| {
            me.exec_locks.borrow_mut().remove(&okey);
        };
        loop {
            while self.exec_locks.borrow().contains(&okey) {
                sleep(Duration::from_millis(1)).await;
            }
            self.exec_locks.borrow_mut().insert(okey.clone());
            self.drained().await;
            if !self.half_replaced(&okey, IndexPath::Client) {
                break;
            }
            // Never decided on part of a table (D595).
            unlock(self);
            if let Err(m) = self.heal(to, &okey).await {
                return fail(m);
            }
        }
        // From here to the queueing, only `decide` may wait, holding the
        // key: nothing else reaches the object in between.
        if let Some(m) = fenced(&self.map(), instance, to.lease) {
            unlock(self);
            return fail(m);
        }
        let decided = decide(self, &okey).await;
        // Decided on an object a split had moved (#849).
        if let Err(m) = self.unsplit(&to) {
            unlock(self);
            return fail(m);
        }
        let effects = match decided {
            Ok(e) => e,
            Err(m) => {
                unlock(self);
                return fail(m);
            }
        };
        if let Some(m) = fenced(&self.map(), instance, to.lease) {
            unlock(self);
            return fail(m);
        }
        if effects.is_empty() {
            unlock(self);
            return Box::pin(async { Ok(()) });
        }
        if let Err(m) = self.replicas_current(&to, &conns, &fills) {
            unlock(self);
            return fail(m);
        }
        *self
            .pg_inflight
            .borrow_mut()
            .entry((to.pool, to.pg))
            .or_default() += 1;
        let seq = {
            let mut seqs = self.seqs.borrow_mut();
            let s = seqs.entry((to.pool, to.pg)).or_default();
            *s += 1;
            *s
        };
        let repl = Msg::ReplExec { to, seq, key };
        let body = IoBuf::from(encode_ops(&effects));
        // A replica from before D279 gets plain writes, which it can read.
        let plain = if effects
            .iter()
            .any(|o| matches!(o, WireOp::WriteCrcs { .. }))
        {
            encode_ops(
                &effects
                    .iter()
                    .cloned()
                    .map(WireOp::without_crcs)
                    .collect::<Vec<_>>(),
            )
            .into()
        } else {
            body.clone()
        };
        let body_for = |c: &Conn| {
            if c.version() >= hyperstor_proto::WRITE_CRCS_VERSION {
                &body
            } else {
                &plain
            }
        };
        let remote: Vec<_> = conns
            .iter()
            .map(|(d, c)| (*d, c.start_shared(&repl, body_for(c))))
            .collect();
        let deadline = std::time::Instant::now() + REPL_TIMEOUT;
        let filling: Vec<_> = fills
            .iter()
            .map(|(d, c)| {
                *self
                    .fill_inflight
                    .borrow_mut()
                    .entry((to.pool, to.pg, *d))
                    .or_default() += 1;
                (*d, c.start_shared(&repl, body_for(c)))
            })
            .collect();
        let local = self.enqueue(OpList {
            key: okey.clone(),
            ops: effects
                .into_iter()
                .filter_map(|o| engine_op(&okey, o))
                .collect(),
        });
        // Queued: the next list on this key waits for it to commit.
        unlock(self);
        let me = self.clone();
        let (pool, pgn) = (to.pool, to.pg);
        spawn(async move {
            for (d, f) in filling {
                if !matches!(f.await, Ok((Msg::ReplOk { .. }, _))) {
                    me.fill_failed(pool, pgn, d);
                }
                if let Some(n) = me.fill_inflight.borrow_mut().get_mut(&(pool, pgn, d)) {
                    *n -= 1;
                }
            }
        });
        let me2 = self.clone();
        let changed = okey.clone();
        Box::pin(async move {
            let r = local.await;
            let failed = me2.await_replicas(to, remote, deadline).await;
            let failed_dev = me2.failed.get();
            if r.is_ok() && failed.is_none() {
                me2.notify(&changed, WATCH_CHANGED, 0);
            }
            let _inflight = InflightGuard(me2, (pool, pgn));
            match (r, failed) {
                (Ok(_), None) => Ok(()),
                (Err(e), _) if failed_dev => Err(Msg::Error {
                    code: Code::Unavailable,
                    map_epoch: 0,
                    detail: format!("device failed: {e}"),
                }),
                (Err(e), _) => Err(Msg::Error {
                    code: commit_code(&e),
                    map_epoch: 0,
                    detail: e,
                }),
                (_, Some(e)) => Err(Msg::Error {
                    code: Code::Unavailable,
                    map_epoch: 0,
                    detail: format!("replica: {e}"),
                }),
            }
        })
    }

    /// The keys of a chunk's versions to read through, first first: for
    /// each layer (branch, oldest and newest epoch), that branch's versions
    /// in the range, newest first (08-engine.md §7.2).
    fn layer_keys(
        &self,
        to: &Target,
        base: &WireKey,
        layers: &[(u32, u64, u64)],
    ) -> Result<Vec<(ObjKey, u32)>, ()> {
        let ns = Namespace::from_u8(base.ns).map_err(|_| ())?;
        let sh = self.look(IndexPath::Client);
        let mut keys = Vec::new();
        for (branch, oldest, newest) in layers {
            let k = ObjKey::new(to.pool, to.pg, ns, branch_name(&base.name, *branch), 0);
            for v in sh
                .versions(&k)
                .into_iter()
                .rev()
                .filter(|v| v <= newest && v >= oldest)
            {
                keys.push((
                    ObjKey {
                        version: v,
                        ..k.clone()
                    },
                    *branch,
                ));
            }
        }
        Ok(keys)
    }

    /// A read of a volume chunk at an epoch, through its versions and its
    /// clone parents (D101). As [`Self::read`], what was read is the
    /// engine's buffer as it is.
    #[allow(clippy::too_many_arguments)]
    async fn read_at(
        &self,
        to: Target,
        key: WireKey,
        layers: Vec<(u32, u64, u64)>,
        off: u64,
        len: u64,
        data: bool,
        refs: bool,
        spans: &Spans,
    ) -> (Msg, IoBuf) {
        self.read_at_as(to, key, layers, off, len, data, true, refs, spans)
            .await
    }

    /// A client's read: [`Self::device_read_crcs`], or with `refs` (a
    /// client of [`hyperstor_proto::REFS_VERSION`]) one that leaves blocks
    /// in content objects to it ([`Self::device_read_keeping`]).
    async fn client_read(
        &self,
        refs: bool,
        spans: &Spans,
        plan: impl FnMut(&mut hyperstor_engine::Shard) -> Result<ReadPlan, EngineError>,
    ) -> Result<(AlignedBuf, Vec<u32>, Vec<WireRef>), EngineError> {
        if !refs {
            let (b, c) = self.device_read_crcs(ReadKind::Client, spans, plan).await?;
            return Ok((b, c, Vec::new()));
        }
        let (b, c, r) = self
            .device_read_keeping(ReadKind::Client, spans, plan)
            .await?;
        let wire = r
            .into_iter()
            .map(|(at, r)| WireRef {
                at: at as u32,
                domain: r.domain,
                content: r.content,
                offset: r.offset,
                crcs: r.crcs.to_vec(),
            })
            .collect();
        Ok((b, c, wire))
    }

    /// [`Self::read_at`] by the primary, or by a member for the primary
    /// ([`Msg::ReadCopy`], D190).
    #[allow(clippy::too_many_arguments)]
    async fn read_at_as(
        &self,
        to: Target,
        key: WireKey,
        layers: Vec<(u32, u64, u64)>,
        off: u64,
        len: u64,
        data: bool,
        primary: bool,
        refs: bool,
        spans: &Spans,
    ) -> (Msg, IoBuf) {
        if let Err(m) = self.read_len(len) {
            return (m, IoBuf::default());
        }
        let pg = match self.read_check(&to, primary).await {
            Ok(p) => p,
            Err(m) => return (m, IoBuf::default()),
        };
        // A file's read by a reader whose head epoch a snapshot or a
        // rollback has since closed (D526): it learns the new head, and
        // the epochs a rollback skips, and reads again. Decided by the
        // map that holds the floor, with no wait to the read, so a read
        // that passes is one before the rollback that moved the floor.
        // The reader's branch is its first layer's (D529): a clone reads
        // its parents' branches after its own, under their floors.
        if primary
            && key.ns == hyperstor_placement::NS_FS
            && key.version != 0
            && let Some((c, named)) = FileChunk::parse(&key.name)
        {
            let branch = layers.first().map_or(named, |l| l.0);
            let floor = self
                .map()
                .fs_floors
                .get(&(c.lineage, branch))
                .copied()
                .unwrap_or(0);
            if key.version <= floor {
                return (
                    err(
                        Code::Snapshotted,
                        &self.map(),
                        format!("head {} is closed: the floor is {floor}", key.version - 1),
                    ),
                    IoBuf::default(),
                );
            }
        }
        self.shard.idle().await;
        let Ok(keyed) = self.layer_keys(&to, &key, &layers) else {
            return (
                err(Code::Invalid, &self.map(), "bad namespace"),
                IoBuf::default(),
            );
        };
        let keys: Vec<ObjKey> = keyed.iter().map(|(k, _)| k.clone()).collect();
        // Where each block comes from, for the client's cache (D102).
        let sources = self
            .look_idle(IndexPath::Client)
            .await
            .layer_sources(&keys, off, len)
            .into_iter()
            .map(|i| i.map_or((u32::MAX, 0), |i| (keyed[i].1, keyed[i].0.version)))
            .collect();
        if let Err(m) = self.unsplit(&to) {
            return (m, IoBuf::default());
        }
        if !data {
            return (
                Msg::ReadAtOk {
                    crcs: Vec::new(),
                    sources,
                },
                IoBuf::default(),
            );
        }
        let r = self
            .client_read(refs, spans, |sh| {
                sh.read_layered_payload_begin(&keys, off, len)
            })
            .await;
        if let Err(m) = self.unsplit(&to) {
            return (m, IoBuf::default());
        }
        let (data, crcs, wrefs) = match r {
            // The engine's buffer as it is, and the CRCs its blocks were
            // checked against, each one its layer's.
            Ok((b, crcs, r)) => (IoBuf::from(b), crcs, r),
            // No layer exists: reads as zeros.
            Err(EngineError::NotFound) => {
                let zeros = vec![0; len as usize];
                let crcs = block_crcs(&zeros);
                spans.lap(Stage::NodeFinish);
                (zeros.into(), crcs, Vec::new())
            }
            Err(EngineError::Checksum { lblock }) => {
                return (
                    err(Code::Checksum, &self.map(), format!("block {lblock}")),
                    IoBuf::default(),
                );
            }
            Err(e) if primary && timed_out(&e) => {
                let m = Msg::ReadCopy {
                    to,
                    key,
                    layers: Some(layers),
                    off,
                    len,
                };
                // A member's read answers: it counts its own stages, this
                // read none.
                spans.abandon();
                let (m, p) = self.read_elsewhere(&pg, m, &e).await;
                return (m, p.into());
            }
            Err(e) => {
                if matches!(e, EngineError::Io(_) | EngineError::Poisoned) && !timed_out(&e) {
                    self.failed.set(true);
                }
                return (err(Code::Io, &self.map(), e.to_string()), IoBuf::default());
            }
        };
        if !wrefs.is_empty() {
            return (
                Msg::ReadRefsOk {
                    crcs,
                    sources,
                    refs: wrefs,
                },
                data,
            );
        }
        (Msg::ReadAtOk { crcs, sources }, data)
    }

    /// Deletes the versions of `key`'s name with epochs from `from` to
    /// `upto`, one by one, each replicated as a delete.
    async fn drop_versions(
        self: &Rc<Self>,
        instance: u64,
        to: Target,
        key: WireKey,
        from: u64,
        upto: u64,
    ) -> Msg {
        if let Err(m) = self.check(&to, true).await {
            return m;
        }
        let Ok(okey) = engine_key(&to, &key) else {
            return err(Code::Invalid, &self.map(), "bad namespace");
        };
        let versions: Vec<u64> = self
            .look_idle(IndexPath::Client)
            .await
            .versions(&okey)
            .into_iter()
            .filter(|v| *v >= from && *v <= upto)
            .collect();
        if let Err(m) = self.unsplit(&to) {
            return m;
        }
        for v in versions {
            let k = WireKey {
                version: v,
                ..key.clone()
            };
            let done = self
                .decide_and_apply(instance, to, k, |_, _| Ok(vec![WireOp::Delete]))
                .await;
            if let Err(m) = done.await {
                return m;
            }
        }
        Msg::ExecOk
    }

    /// Copies into a clone's chunk (`key`, at its head epoch) every block
    /// no version of its own branch holds, read through `layers`, its
    /// parents (10-volumes.md §10.4). Decided and replicated as writes.
    /// The blocks are read on the ring, a run at a time, holding the key
    /// ([`Self::decide_and_apply_with`]).
    async fn flatten(
        self: &Rc<Self>,
        instance: u64,
        to: Target,
        key: WireKey,
        layers: Vec<(u32, u64, u64)>,
    ) -> Msg {
        let decide = async move |me: &Self, okey: &ObjKey| {
            let (parents, runs) = {
                let sh = me.look(IndexPath::Client);
                let mut parents = Vec::new();
                let ns = okey.ns;
                for (branch, oldest, newest) in &layers {
                    // The parents' names: the chunk's name (lineage and
                    // index, 24 bytes) without the clone's branch.
                    let chunk = &okey.name[..okey.name.len().min(CHUNK_NAME_LEN)];
                    let k = ObjKey::new(okey.pool, okey.pg, ns, branch_name(chunk, *branch), 0);
                    for v in sh
                        .versions(&k)
                        .into_iter()
                        .rev()
                        .filter(|v| v <= newest && v >= oldest)
                    {
                        parents.push(ObjKey {
                            version: v,
                            ..k.clone()
                        });
                    }
                }
                let own: Vec<ObjKey> = sh
                    .versions(okey)
                    .into_iter()
                    .map(|v| ObjKey {
                        version: v,
                        ..okey.clone()
                    })
                    .collect();
                let blocks = parents
                    .iter()
                    .filter_map(|k| sh.stat(k))
                    .map(|s| s.size.div_ceil(hyperstor_engine::BLOCK as u64))
                    .max()
                    .unwrap_or(0);
                // Runs of blocks the clone lacks and a parent holds: (first, count).
                let mut runs: Vec<(u64, u64)> = Vec::new();
                for lb in 0..blocks {
                    let missing = !own.iter().any(|k| sh.holds(k, lb))
                        && parents.iter().any(|k| sh.holds(k, lb));
                    if !missing {
                        continue;
                    }
                    match runs.last_mut() {
                        Some((first, n)) if *first + *n == lb => *n += 1,
                        _ => runs.push((lb, 1)),
                    }
                }
                (parents, runs)
            };
            let mut effects: Vec<WireOp> = Vec::new();
            for (first, n) in runs {
                let data = me
                    .device_read(ReadKind::Background, |sh| {
                        sh.read_layered_begin(&parents, first * 4096, n * 4096)
                    })
                    .await
                    .map_err(|e| match e {
                        EngineError::Checksum { .. } => {
                            err(Code::Checksum, &me.map(), e.to_string())
                        }
                        e => err(Code::Io, &me.map(), e.to_string()),
                    })?;
                effects.push(WireOp::Write {
                    off: first * 4096,
                    data: data.to_vec(),
                });
            }
            Ok(effects)
        };
        let done = self.decide_and_apply_with(instance, to, key, decide).await;
        match done.await {
            Ok(()) => Msg::ExecOk,
            Err(m) => m,
        }
    }

    /// Wakes every watch of `key` with `event`.
    fn notify(&self, key: &ObjKey, event: u8, token: u64) {
        if self.watches.borrow().is_empty() {
            return;
        }
        if let Some(ws) = self.watches.borrow_mut().remove(key) {
            for w in ws {
                let _ = w.send((event, token));
            }
        }
    }

    /// A lease holder's watch of its header (D103): answered at once if the
    /// header is past `version` or a quiesce is pending, else when either
    /// happens, or after 20 s (the holder watches again).
    async fn watch(&self, to: Target, key: WireKey, version: u64) -> Msg {
        if let Err(m) = self.check(&to, true).await {
            return m;
        }
        let Ok(okey) = engine_key(&to, &key) else {
            return err(Code::Invalid, &self.map(), "bad namespace");
        };
        if let Some(q) = self.quiesce.borrow().get(&okey) {
            return Msg::WatchOk {
                event: WATCH_QUIESCE,
                token: q.token,
            };
        }
        let now = self
            .look_idle(IndexPath::Client)
            .await
            .attrs(&okey)
            .map_or(0, header_version);
        if now > version {
            return Msg::WatchOk {
                event: WATCH_CHANGED,
                token: 0,
            };
        }
        let (tx, rx) = oneshot();
        self.watches.borrow_mut().entry(okey).or_default().push(tx);
        let (event, token) =
            match hyperstor_reactor::time::timeout(Duration::from_secs(20), rx.recv()).await {
                Ok(Some(e)) => e,
                _ => (WATCH_CHANGED, 0),
            };
        Msg::WatchOk { event, token }
    }

    /// The holder, or one of its delegates (`to.lease`), has stopped
    /// writing and drained, for quiesce `token`: once all have, tell the
    /// waiting snapshot; answer once it is taken or abandoned.
    async fn quiesced(&self, to: Target, key: WireKey, token: u64) -> Msg {
        let Ok(okey) = engine_key(&to, &key) else {
            return err(Code::Invalid, &self.map(), "bad namespace");
        };
        let (tx, rx) = oneshot();
        {
            let mut q = self.quiesce.borrow_mut();
            match q.get_mut(&okey) {
                Some(q) if q.token == token => {
                    q.pending.retain(|l| *l != to.lease);
                    if q.pending.is_empty()
                        && let Some(d) = q.drained.take()
                    {
                        let _ = d.send(());
                    }
                    q.resume.push(tx);
                }
                // Abandoned already, or another snapshot's.
                _ => return Msg::ExecOk,
            }
        }
        let _ = hyperstor_reactor::time::timeout(Duration::from_secs(5), rx.recv()).await;
        Msg::ExecOk
    }

    /// A snapshot (10-volumes.md §10.3): with the volume's holder, if any,
    /// quiesced first (abandoned if it doesn't within 2 s), the header's
    /// change is applied as an operation list; then the holder resumes.
    async fn snapshot(
        self: &Rc<Self>,
        instance: u64,
        to: Target,
        key: WireKey,
        token: u64,
        payload: IoBuf,
    ) -> Msg {
        let Some(ops) = decode_ops_as(self.version(), &payload) else {
            return err(Code::Invalid, &self.map(), "malformed operation list");
        };
        if has_zero_range(&ops) {
            return err(
                Code::Invalid,
                &self.map(),
                "a range to zero goes alone to an exec",
            );
        }
        // As for any operation list (I374): checked before the holder is
        // quiesced, so a list refused for its data holds nothing up.
        if let Err((code, why)) = check_write_crcs(&ops) {
            return err(code, &self.map(), why);
        }
        let held = if token == 0 {
            match self
                .hold(to, key.clone(), hyperstor_client::random_u64().max(1))
                .await
            {
                Ok(h) => h,
                Err(m) => return m,
            }
        } else {
            // A group's: under the hold its Quiesce took, if the volume was
            // held then; a hold that expired meanwhile abandons it.
            if let Err(m) = self.check(&to, true).await {
                return m;
            }
            let Ok(okey) = engine_key(&to, &key) else {
                return err(Code::Invalid, &self.map(), "bad namespace");
            };
            let mine = self
                .quiesce
                .borrow()
                .get(&okey)
                .is_some_and(|q| q.token == token);
            let leased = self
                .look_idle(IndexPath::Client)
                .await
                .attrs(&okey)
                .is_some_and(|a| a.contains_key(LEASE_ATTR));
            if leased && !mine {
                return err(
                    Code::Busy,
                    &self.map(),
                    "the group's hold on this volume ended",
                );
            }
            mine
        };
        let Ok(okey) = engine_key(&to, &key) else {
            return err(Code::Invalid, &self.map(), "bad namespace");
        };
        if ops
            .iter()
            .any(|o| matches!(o, WireOp::AssertReadsBefore { .. } | WireOp::ForgetReads))
        {
            return err(Code::Invalid, &self.map(), "read marks outside a commit");
        }
        let decide = |me: &Self, okey: &ObjKey| match me.assertions_hold(okey, &ops) {
            Err(why) => Err(err(Code::Conflict, &me.map(), why)),
            Ok(()) => Ok(ops
                .iter()
                .filter(|o| !o.is_assertion())
                .cloned()
                .collect::<Vec<_>>()),
        };
        let done = self.decide_and_apply(instance, to, key, decide).await;
        let r = done.await;
        if held {
            self.resume(&okey);
        }
        match r {
            Ok(()) => Msg::ExecOk,
            Err(m) => m,
        }
    }

    /// Quiesces the volume's holder, if it has one, and holds it with
    /// `token` (D103): its writes wait until [`Self::resume`], or until the
    /// hold expires. Whether a holder is held; abandoned (`Busy`) if it
    /// doesn't drain within 2 s.
    async fn hold(self: &Rc<Self>, to: Target, key: WireKey, token: u64) -> Result<bool, Msg> {
        self.check(&to, true).await?;
        let Ok(okey) = engine_key(&to, &key) else {
            return Err(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        // Who must drain: the holder, and every delegate under its lease.
        let pending: Vec<u64> = self
            .look_idle(IndexPath::Client)
            .await
            .attrs(&okey)
            .map_or_else(Vec::new, |a| {
                a.get(LEASE_ATTR)
                    .and_then(|h| decode_holder(h))
                    .map(|h| h.lease)
                    .into_iter()
                    .chain(
                        a.get(DELEGATES_ATTR)
                            .map_or_else(Vec::new, |b| decode_delegates(b)),
                    )
                    .collect()
            });
        let held = !pending.is_empty();
        if held {
            if self.quiesce.borrow().contains_key(&okey) {
                return Err(err(
                    Code::Busy,
                    &self.map(),
                    "another snapshot is quiescing",
                ));
            }
            let (tx, rx) = oneshot();
            self.quiesce.borrow_mut().insert(
                okey.clone(),
                Quiesce {
                    token,
                    pending,
                    drained: Some(tx),
                    resume: Vec::new(),
                },
            );
            self.notify(&okey, WATCH_QUIESCE, token);
            let drained = matches!(
                hyperstor_reactor::time::timeout(QUIESCE_WITHIN, rx.recv()).await,
                Ok(Some(()))
            );
            if !drained {
                self.resume(&okey);
                return Err(err(
                    Code::Busy,
                    &self.map(),
                    format!(
                        "the volume's holder didn't quiesce within {QUIESCE_WITHIN:?}; snapshot abandoned"
                    ),
                ));
            }
            // A hold nobody ends (its client died) ends by itself.
            let me = self.clone();
            spawn(async move {
                sleep(HOLD_AT_MOST).await;
                if me
                    .quiesce
                    .borrow()
                    .get(&okey)
                    .is_some_and(|q| q.token == token)
                {
                    me.resume(&okey);
                }
            });
        }
        Ok(held)
    }

    /// Ends a quiesce: the holder resumes.
    fn resume(&self, okey: &ObjKey) {
        if let Some(q) = self.quiesce.borrow_mut().remove(okey) {
            for r in q.resume {
                let _ = r.send(());
            }
        }
    }

    /// Takes a volume's lease for the identity `to.lease` of `instance` as
    /// its header's primary (06-metadata.md §9, D75, D150). Granted if nobody
    /// holds it, or that identity does. Another holder's lease lasts
    /// [`LEASE_EXPIRES`] past its last renewal here, or past when this
    /// device first saw it (a new primary gives it a full lease); once it
    /// has expired, `takeover` breaks it, but only if its identity and
    /// every delegate's are blocklisted in this device's map.
    #[allow(clippy::too_many_arguments)]
    /// `who`: the connection's client instance and the host it named.
    async fn lease(
        self: &Rc<Self>,
        req: u64,
        who: (u64, String),
        to: Target,
        key: WireKey,
        mode: u8,
        takeover: bool,
        label: String,
        tx: Sender<Frame>,
    ) {
        let (instance, host) = who;
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if mode != LEASE_RW {
            // Shared `ro` leases are for snapshots (D18), which come with
            // HS4.
            return send(err(Code::Invalid, &self.map(), "only rw leases for now"));
        }
        if instance == 0 {
            return send(err(Code::Invalid, &self.map(), "no instance: send Hello"));
        }
        let lease = to.lease;
        if lease == 0 {
            return send(err(Code::Invalid, &self.map(), "no lease identity"));
        }
        if label.len() > hyperstor_proto::LABEL_MAX {
            return send(err(Code::Invalid, &self.map(), "label too long"));
        }
        let version = Rc::new(Cell::new(0));
        let v2 = version.clone();
        let decide = move |me: &Self, okey: &ObjKey| {
            let sh = me.look(IndexPath::Client);
            let attrs = match sh.attrs(okey) {
                Some(a) if sh.stat(okey).is_some() => a,
                _ => return Err(err(Code::NotFound, &me.map(), "no such volume")),
            };
            v2.set(header_version(attrs));
            if header_deleting(attrs) {
                return Err(err(Code::Invalid, &me.map(), "the volume is being deleted"));
            }
            // A host bound to realms attaches only their volumes (D251,
            // D259), on the name it gave (D261).
            let map = me.map();
            // A moved project's volumes are its tenant's now (D303).
            let tenant = map.volume_tenant(header_tenant(attrs), header_project(attrs));
            if !map.host_may_attach(&host, tenant) {
                let realm = map.tenant_realms.get(&tenant).copied().unwrap_or(0);
                return Err(err(
                    Code::Invalid,
                    &map,
                    format!("host {host} isn't bound to realm {realm} of tenant {tenant}"),
                ));
            }
            let holder = attrs.get(LEASE_ATTR).and_then(|h| decode_holder(h));
            let delegates = attrs
                .get(DELEGATES_ATTR)
                .map_or_else(Vec::new, |b| decode_delegates(b));
            let (pg_epoch, now) = (to.pg_epoch, std::time::Instant::now());
            let grant = |me: &Self| {
                me.leases
                    .borrow_mut()
                    .insert(okey.clone(), (lease, now + LEASE_EXPIRES, pg_epoch));
            };
            let mine = Holder {
                lease,
                instance,
                mode,
                label: label.clone(),
            };
            match holder {
                None => {}
                Some(h) if h.lease == lease => {
                    grant(me);
                    // Taken again by another instance with the identity
                    // (none does yet): the record names it.
                    return Ok(if h == mine {
                        Vec::new()
                    } else {
                        vec![WireOp::SetAttr(LEASE_ATTR.to_vec(), encode_holder(&mine))]
                    });
                }
                Some(h) => {
                    let until = me.lease_until(okey, h.lease, pg_epoch, now);
                    if now < until {
                        return Err(Msg::LeaseHeld {
                            holder: h.lease,
                            delegates,
                            remaining_ms: (until - now).as_millis().max(1) as u32,
                            label: h.label,
                        });
                    }
                    let map = me.map();
                    let cut_off = map.blocked(h.lease) && delegates.iter().all(|d| map.blocked(*d));
                    if !(takeover && cut_off) {
                        return Err(Msg::LeaseHeld {
                            holder: h.lease,
                            delegates,
                            remaining_ms: 0,
                            label: h.label,
                        });
                    }
                }
            }
            grant(me);
            let mut ops = vec![WireOp::SetAttr(LEASE_ATTR.to_vec(), encode_holder(&mine))];
            // The last holder's delegates don't act under this lease.
            if attrs.contains_key(DELEGATES_ATTR) {
                ops.push(WireOp::RmAttr(DELEGATES_ATTR.to_vec()));
            }
            Ok(ops)
        };
        let okey = engine_key(&to, &key).ok();
        let done = self.decide_and_apply(instance, to, key, decide).await;
        let me = self.clone();
        spawn(async move {
            send(match done.await {
                Ok(()) => Msg::LeaseOk {
                    version: version.get(),
                },
                Err(m) => {
                    // Not known to have been written: the header decides
                    // again next time.
                    if !matches!(m, Msg::LeaseHeld { .. })
                        && let Some(k) = okey
                        && me.leases.borrow().get(&k).is_some_and(|l| l.0 == lease)
                    {
                        me.leases.borrow_mut().remove(&k);
                    }
                    m
                }
            })
        });
    }

    /// Until when `holder` holds the lease on `okey`, as this device knows
    /// it: from its last renewal here at this PG epoch; else a full lease
    /// from now, recorded (it may have renewed with another primary).
    fn lease_until(
        &self,
        okey: &ObjKey,
        holder: u64,
        pg_epoch: u64,
        now: std::time::Instant,
    ) -> std::time::Instant {
        let mut l = self.leases.borrow_mut();
        match l.get(okey) {
            Some((h, until, e)) if *h == holder && *e == pg_epoch => *until,
            _ => {
                l.insert(okey.clone(), (holder, now + LEASE_EXPIRES, pg_epoch));
                now + LEASE_EXPIRES
            }
        }
    }

    /// Gives up the lease `to.lease` on a volume, with its delegates;
    /// nothing if that isn't the lease held.
    async fn lease_release(
        self: &Rc<Self>,
        req: u64,
        instance: u64,
        to: Target,
        key: WireKey,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        let version = Rc::new(Cell::new(0));
        let v2 = version.clone();
        let decide = move |me: &Self, okey: &ObjKey| {
            let sh = me.look(IndexPath::Client);
            let Some(attrs) = sh.attrs(okey) else {
                return Ok(Vec::new());
            };
            v2.set(header_version(attrs));
            let holder = attrs.get(LEASE_ATTR).and_then(|h| decode_holder(h));
            if holder.is_none_or(|h| h.lease != to.lease) {
                return Ok(Vec::new());
            }
            me.leases.borrow_mut().remove(okey);
            let mut ops = vec![WireOp::RmAttr(LEASE_ATTR.to_vec())];
            if attrs.contains_key(DELEGATES_ATTR) {
                ops.push(WireOp::RmAttr(DELEGATES_ATTR.to_vec()));
            }
            Ok(ops)
        };
        let done = self.decide_and_apply(instance, to, key, decide).await;
        spawn(async move {
            send(match done.await {
                Ok(()) => Msg::LeaseOk {
                    version: version.get(),
                },
                Err(m) => m,
            })
        });
    }

    /// Records the delegates of the lease `to.lease` (D33, D151): refused
    /// with [`Msg::LeaseHeld`] unless that is the lease held.
    async fn lease_delegates(
        self: &Rc<Self>,
        req: u64,
        instance: u64,
        to: Target,
        key: WireKey,
        delegates: Vec<u64>,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if delegates.contains(&0) {
            return send(err(Code::Invalid, &self.map(), "delegate 0"));
        }
        let version = Rc::new(Cell::new(0));
        let v2 = version.clone();
        let decide = move |me: &Self, okey: &ObjKey| {
            let sh = me.look(IndexPath::Client);
            let attrs = match sh.attrs(okey) {
                Some(a) if sh.stat(okey).is_some() => a,
                _ => return Err(err(Code::NotFound, &me.map(), "no such volume")),
            };
            v2.set(header_version(attrs));
            match attrs.get(LEASE_ATTR).and_then(|h| decode_holder(h)) {
                Some(h) if h.lease == to.lease => {}
                h => {
                    return Err(Msg::LeaseHeld {
                        holder: h.as_ref().map_or(0, |h| h.lease),
                        delegates: Vec::new(),
                        remaining_ms: 0,
                        label: h.map(|h| h.label).unwrap_or_default(),
                    });
                }
            }
            Ok(vec![if delegates.is_empty() {
                WireOp::RmAttr(DELEGATES_ATTR.to_vec())
            } else {
                WireOp::SetAttr(DELEGATES_ATTR.to_vec(), encode_delegates(&delegates))
            }])
        };
        let done = self.decide_and_apply(instance, to, key, decide).await;
        spawn(async move {
            send(match done.await {
                Ok(()) => Msg::LeaseOk {
                    version: version.get(),
                },
                Err(m) => m,
            })
        });
    }

    /// Makes delegate `to.lease` the holder of the volume's lease (D350,
    /// D351; a live migration's switch), for `instance`, labelled
    /// `label`: refused with [`Msg::LeaseHeld`] unless the holder lists
    /// it. The holder's other delegates go with its lease; its renewals
    /// fail from then on, and the new holder blocklists it. With
    /// `dry_run`, only checks.
    #[allow(clippy::too_many_arguments)]
    async fn lease_promote(
        self: &Rc<Self>,
        req: u64,
        who: (u64, String),
        to: Target,
        key: WireKey,
        label: String,
        dry_run: bool,
        tx: Sender<Frame>,
    ) {
        let (instance, host) = who;
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if instance == 0 {
            return send(err(Code::Invalid, &self.map(), "no instance: send Hello"));
        }
        let lease = to.lease;
        if lease == 0 {
            return send(err(Code::Invalid, &self.map(), "no lease identity"));
        }
        if label.len() > hyperstor_proto::LABEL_MAX {
            return send(err(Code::Invalid, &self.map(), "label too long"));
        }
        let version = Rc::new(Cell::new(0));
        let v2 = version.clone();
        let decide = move |me: &Self, okey: &ObjKey| {
            let sh = me.look(IndexPath::Client);
            let attrs = match sh.attrs(okey) {
                Some(a) if sh.stat(okey).is_some() => a,
                _ => return Err(err(Code::NotFound, &me.map(), "no such volume")),
            };
            v2.set(header_version(attrs));
            if header_deleting(attrs) {
                return Err(err(Code::Invalid, &me.map(), "the volume is being deleted"));
            }
            // The target host must be one that may attach it (D251, D259).
            let map = me.map();
            let tenant = map.volume_tenant(header_tenant(attrs), header_project(attrs));
            if !map.host_may_attach(&host, tenant) {
                let realm = map.tenant_realms.get(&tenant).copied().unwrap_or(0);
                return Err(err(
                    Code::Invalid,
                    &map,
                    format!("host {host} isn't bound to realm {realm} of tenant {tenant}"),
                ));
            }
            let holder = attrs.get(LEASE_ATTR).and_then(|h| decode_holder(h));
            let delegates = attrs
                .get(DELEGATES_ATTR)
                .map_or_else(Vec::new, |b| decode_delegates(b));
            let Some(h) = holder else {
                return Err(err(
                    Code::Invalid,
                    &map,
                    "the volume has no holder to take the lease from",
                ));
            };
            // Promoted already, by this client: a request sent again after
            // its reply was lost (I421). Answered as the first was.
            if h.lease == lease && h.instance == instance {
                return Ok(Vec::new());
            }
            if !delegates.contains(&lease) {
                return Err(Msg::LeaseHeld {
                    holder: h.lease,
                    delegates,
                    remaining_ms: 0,
                    label: h.label,
                });
            }
            if dry_run {
                return Ok(Vec::new());
            }
            me.leases.borrow_mut().insert(
                okey.clone(),
                (
                    lease,
                    std::time::Instant::now() + LEASE_EXPIRES,
                    to.pg_epoch,
                ),
            );
            let mine = Holder {
                lease,
                instance,
                mode: LEASE_RW,
                label: label.clone(),
            };
            Ok(vec![
                WireOp::SetAttr(LEASE_ATTR.to_vec(), encode_holder(&mine)),
                WireOp::RmAttr(DELEGATES_ATTR.to_vec()),
            ])
        };
        let okey = engine_key(&to, &key).ok();
        let done = self.decide_and_apply(instance, to, key, decide).await;
        let me = self.clone();
        spawn(async move {
            send(match done.await {
                Ok(()) => Msg::LeaseOk {
                    version: version.get(),
                },
                Err(m) => {
                    // Not known to have been written: the old holder's
                    // renewals decide again from the header.
                    if !dry_run
                        && let Some(k) = okey
                        && me.leases.borrow().get(&k).is_some_and(|l| l.0 == lease)
                    {
                        me.leases.borrow_mut().remove(&k);
                    }
                    m
                }
            })
        });
    }

    /// Renews leases on headers this device is primary of (D75), each by
    /// its identity (D150); a fenced identity's is lost. Nothing is
    /// written: the expiry is kept in memory.
    async fn lease_renew(
        &self,
        pool: u32,
        map_epoch: u64,
        leases: Vec<(u32, u64, Vec<u8>, u64)>,
    ) -> Msg {
        let mut results = Vec::with_capacity(leases.len());
        for (pg, pg_epoch, name, lease) in leases {
            let to = Target {
                pool,
                pg,
                map_epoch,
                pg_epoch,
                lease,
            };
            let key = WireKey {
                ns: Namespace::Meta as u8,
                name,
                version: 0,
            };
            let (Ok(_), Ok(okey)) = (self.check(&to, true).await, engine_key(&to, &key)) else {
                results.push((LEASE_RETRY, 0));
                continue;
            };
            let sh = self.look_idle(IndexPath::Client).await;
            let attrs = sh.attrs(&okey).filter(|_| sh.stat(&okey).is_some());
            let version = attrs.map_or(0, header_version);
            let holder = attrs
                .and_then(|a| a.get(LEASE_ATTR))
                .and_then(|h| decode_holder(h));
            let mut l = self.leases.borrow_mut();
            // Granted to another here, and not yet written.
            let taken = l
                .get(&okey)
                .is_some_and(|(h, _, e)| *e == pg_epoch && *h != lease);
            if holder.is_some_and(|h| h.lease == lease) && !taken && !self.map().blocked(lease) {
                l.insert(
                    okey,
                    (lease, std::time::Instant::now() + LEASE_EXPIRES, pg_epoch),
                );
                results.push((LEASE_RENEWED, version));
            } else {
                results.push((LEASE_LOST, version));
            }
        }
        Msg::LeaseRenewOk { results }
    }

    /// Whether `ops`' assertions hold for the object as it is now.
    fn assertions_hold(&self, key: &ObjKey, ops: &[WireOp]) -> Result<(), String> {
        let sh = self.look(IndexPath::Client);
        let exists = sh.stat(key).is_some();
        for op in ops {
            match op {
                WireOp::AssertExists if !exists => return Err("the object doesn't exist".into()),
                WireOp::AssertAbsent if exists => return Err("the object exists".into()),
                WireOp::AssertAttr { name, value } => {
                    let have = sh.attrs(key).and_then(|a| a.get(name));
                    if have != value.as_ref() {
                        return Err(format!(
                            "attribute {} is not as asserted",
                            String::from_utf8_lossy(name)
                        ));
                    }
                }
                WireOp::AssertAttrAtMost { name, max } => {
                    let have = sh.attrs(key).and_then(|a| a.get(name)).map(|v| {
                        let mut b = [0u8; 8];
                        let n = v.len().min(8);
                        b[8 - n..].copy_from_slice(&v[v.len() - n..]);
                        u64::from_be_bytes(b)
                    });
                    if have.is_some_and(|h| h > *max) {
                        return Err(format!(
                            "attribute {} is above {max}",
                            String::from_utf8_lossy(name)
                        ));
                    }
                }
                WireOp::AssertKv { key: k, value } if sh.kv_get(key, k) != value.as_deref() => {
                    return Err(format!(
                        "key {} is not as asserted",
                        String::from_utf8_lossy(k)
                    ));
                }
                WireOp::AssertKvEmpty { from, to }
                    if !sh.kv_scan(key, from, Some(to), 1).is_empty() =>
                {
                    return Err("a span of keys asserted empty isn't".into());
                }
                // Decided apart, by `reads_before`.
                WireOp::AssertReadsBefore { .. } => {}
                // Dedup's conversion, on the revision its pass hashed: a
                // write since aborts it (34-dedup.md §37.10.3).
                WireOp::AssertRevision(r) => {
                    let now = sh.stat(key).map_or(0, |st| st.revision);
                    if now != *r {
                        return Err(format!("revision {now}, not {r} as asserted"));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Whether `ops`' read assertions hold on `key` of PG `pg_of` (pool,
    /// PG, epoch): every read served in a transaction was below the
    /// commit's timestamp, and this primary knows its reads (D446). Else
    /// `ReadAfter`, with the token for the next try.
    fn reads_before(
        &self,
        pg_of: (u32, u32, u64),
        key: &ObjKey,
        ops: &[WireOp],
    ) -> Result<(), Msg> {
        let (_, _, epoch) = pg_of;
        for op in ops {
            if let WireOp::AssertReadsBefore { ts, token } = op
                && let Err(mine) = self.read_marks.borrow_mut().check(
                    key,
                    epoch,
                    *ts,
                    *token,
                    hyperstor_client::random_u64,
                )
            {
                return Err(err(Code::ReadAfter, &self.map(), mine.to_string()));
            }
        }
        Ok(())
    }

    /// A replica's part of [`Self::exec`]: the effects, in order.
    async fn repl_exec(
        self: &Rc<Self>,
        req: u64,
        conn: u64,
        to: Target,
        key: WireKey,
        payload: IoBuf,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if let Err(m) = self.check(&to, false).await {
            return send(m);
        }
        let Some(ops) = decode_ops_as(self.version(), &payload) else {
            return send(err(Code::Invalid, &self.map(), "malformed operation list"));
        };
        // A primary decides ranges to zero; its replicas get what it decided.
        if has_zero_range(&ops) {
            return send(err(
                Code::Invalid,
                &self.map(),
                "a range to zero reached a replica",
            ));
        }
        // Checked again here: damage between the primary and this copy.
        if let Err((code, why)) = check_write_crcs(&ops) {
            return send(err(code, &self.map(), why));
        }
        let Ok(okey) = engine_key(&to, &key) else {
            return send(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        // The end of an object pushed in several parts (D595).
        if let Some(token) = replaced_token(&ops) {
            return send(if self.replaced(&okey, &token).await {
                Msg::ReplOk { revision: 0 }
            } else {
                err(
                    Code::Conflict,
                    &self.map(),
                    "another replacement of the object has begun",
                )
            });
        }
        let ops = ops
            .into_iter()
            .filter_map(|o| engine_op(&okey, o))
            .collect();
        self.note_written(conn, &okey);
        let local = self.enqueue(OpList { key: okey, ops });
        spawn(async move {
            send(match local.await {
                Ok(c) => Msg::ReplOk {
                    revision: c.revision,
                },
                Err(e) => Msg::Error {
                    code: Code::Io,
                    map_epoch: 0,
                    detail: e,
                },
            });
        });
    }

    /// An object's size, attributes and a range of its key–value table,
    /// from the primary.
    #[allow(clippy::too_many_arguments)]
    async fn lookup(
        &self,
        to: Target,
        key: WireKey,
        kv_from: Vec<u8>,
        kv_to: Option<Vec<u8>>,
        kv_limit: u32,
        sized: bool,
        read_ts: u64,
    ) -> (Msg, Vec<u8>) {
        if let Err(m) = self.check(&to, true).await {
            return (m, Vec::new());
        }
        let Ok(okey) = engine_key(&to, &key) else {
            return (err(Code::Invalid, &self.map(), "bad namespace"), Vec::new());
        };
        if read_ts != 0 {
            self.read_marked(&to, &okey, read_ts).await;
        }
        self.shard.idle().await;
        while self.half_replaced(&okey, IndexPath::Client) {
            // Never part of a table (D595).
            if let Err(m) = self.heal(to, &okey).await {
                return (m, Vec::new());
            }
            self.shard.idle().await;
        }
        if let Err(m) = self.unsplit(&to) {
            return (m, Vec::new());
        }
        let sh = self.look(IndexPath::Client);
        let Some(st) = sh.stat(&okey) else {
            return (Msg::LookupOk { found: false }, Vec::new());
        };
        let looked = Looked {
            size: st.size,
            attrs: sh
                .attrs(&okey)
                .map(|a| a.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default(),
            kv: sh.kv_scan(&okey, &kv_from, kv_to.as_deref(), kv_limit as usize),
            kv_bytes: sized.then_some(st.kv_bytes),
        };
        (Msg::LookupOk { found: true }, encode_looked(&looked))
    }

    /// Marks a transaction's read of `okey` at `ts` (D446), then waits
    /// until every commit already decided on it is applied: a commit
    /// decided before the mark passed its read assertion without it, so
    /// the read must see it. Those decided are queued (deciding and
    /// queueing don't wait in between), and the queue is taken whole by
    /// the next commit, so the read waits for that one to end.
    async fn read_marked(&self, to: &Target, okey: &ObjKey, ts: u64) {
        self.read_marks
            .borrow_mut()
            .read(okey, to.pg_epoch, ts, hyperstor_client::random_u64);
        if !self.queue.borrow().iter().any(|(l, _)| l.key == *okey) {
            return;
        }
        // One commit in flight ends first, then the one that takes it.
        let until = self.batches.get() + if self.shard.busy() { 2 } else { 1 };
        while self.batches.get() < until && !self.failed.get() {
            hyperstor_reactor::yield_now().await;
        }
    }

    /// Notes that connection `conn` writes `key`, if this device is being
    /// filled with its PG.
    fn note_written(&self, conn: u64, key: &ObjKey) {
        let filled = self
            .map()
            .pg(key.pool, key.pg)
            .is_some_and(|p| !p.acting.contains(&self.me));
        if !filled {
            return;
        }
        let now = std::time::Instant::now();
        let recent =
            |w: &mut Vec<(u64, std::time::Instant)>| w.retain(|(_, t)| now - *t < OVERTAKEN_FOR);
        let mut o = self.written_over.borrow_mut();
        // Swept each time it would grow past a power of two.
        if o.len() >= 1024 && o.len().is_power_of_two() && !o.contains_key(key) {
            o.retain(|_, w| {
                recent(w);
                !w.is_empty()
            });
        }
        let w = o.entry(key.clone()).or_default();
        recent(w);
        match w.iter_mut().find(|(c, _)| *c == conn) {
            Some(e) => e.1 = now,
            None => w.push((conn, now)),
        }
    }

    /// The answer to a push of `key` over connection `conn` that a write
    /// over another may have overtaken: the push would undo it (#845). A
    /// primary from before [`Ordered`] may send them so. Refused, its
    /// backfill starts over and compares again; one that shares the
    /// writes' connection is never refused.
    fn overtaken(&self, conn: u64, to: &Target, key: &ObjKey) -> Option<Msg> {
        let now = std::time::Instant::now();
        let other = (self.written_over.borrow().get(key)?.iter())
            .any(|(c, t)| *c != conn && now - *t < OVERTAKEN_FOR);
        if !other {
            return None;
        }
        if (self.overtaken_told.borrow_mut()).insert((to.pool, to.pg, to.pg_epoch)) {
            eprintln!(
                "hyperstord: device {}: PG {}.{} (PG epoch {}): refused a copy of {}, written \
                 meanwhile over another connection; its primary compares again",
                self.me,
                to.pool,
                to.pg,
                to.pg_epoch,
                object_text(key)
            );
        }
        Some(err(
            Code::Unavailable,
            &self.map(),
            "written meanwhile over another connection",
        ))
    }

    /// Replaces an object with a primary's whole copy: refill, repair and
    /// peering (09-replication.md §8.5).
    async fn push_object(
        self: &Rc<Self>,
        req: u64,
        conn: u64,
        to: Target,
        key: WireKey,
        payload: IoBuf,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if let Err(m) = self.check(&to, false).await {
            return send(m);
        }
        let Ok(obj) = decode_object(&payload) else {
            return send(err(
                Code::Checksum,
                &self.map(),
                "malformed or damaged object",
            ));
        };
        let Ok(okey) = engine_key(&to, &key) else {
            return send(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        self.shard.idle().await;
        // No wait from here to the queueing.
        if let Some(m) = self.overtaken(conn, &to, &okey) {
            return send(m);
        }
        let (lists, token) = self.object_lists(&okey, obj, None);
        let done: Vec<_> = lists.into_iter().map(|l| self.enqueue(l)).collect();
        let me = self.clone();
        spawn(async move {
            let mut ok = true;
            for d in done {
                ok &= d.await.is_ok();
            }
            if let Some(token) = token.filter(|_| ok) {
                ok = me.replaced(&okey, &token).await;
            }
            if ok {
                me.damaged.borrow_mut().remove(&okey);
            }
            send(if ok {
                Msg::PushOk
            } else {
                Msg::Error {
                    code: Code::Io,
                    map_epoch: 0,
                    detail: "push failed".into(),
                }
            });
        });
    }

    /// A part of an object too large for one push ([`Msg::PushKv`]): its
    /// key–value entries added to what the last [`Msg::PushObject`] on
    /// this connection made. This connection's messages are handled in
    /// order, so the parts land after the object they continue.
    async fn push_kv(
        self: &Rc<Self>,
        req: u64,
        conn: u64,
        to: Target,
        key: WireKey,
        payload: IoBuf,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if let Err(m) = self.check(&to, false).await {
            return send(m);
        }
        let Ok(kv) = hyperstor_proto::decode_pairs(&payload) else {
            return send(err(Code::Checksum, &self.map(), "malformed key-value part"));
        };
        let Ok(okey) = engine_key(&to, &key) else {
            return send(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        self.shard.idle().await;
        // No wait from here to the queueing.
        if let Some(m) = self.overtaken(conn, &to, &okey) {
            return send(m);
        }
        let done: Vec<_> = self
            .kv_lists(&okey, kv)
            .into_iter()
            .map(|l| self.enqueue(l))
            .collect();
        spawn(async move {
            let mut ok = true;
            for d in done {
                ok &= d.await.is_ok();
            }
            send(if ok {
                Msg::PushOk
            } else {
                Msg::Error {
                    code: Code::Io,
                    map_epoch: 0,
                    detail: "push failed".into(),
                }
            });
        });
    }

    /// Key–value entries as `KvPut` lists the engine accepts.
    fn kv_lists(&self, okey: &ObjKey, kv: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<OpList> {
        let limit = self.shard.borrow().max_list_bytes() / 2;
        let mut lists = Vec::new();
        let mut batch = Vec::new();
        let mut bytes = 0;
        for (k, v) in kv {
            bytes += k.len() + v.len() + 32;
            batch.push(Op::KvPut(k, v));
            if bytes >= limit {
                lists.push(OpList {
                    key: okey.clone(),
                    ops: std::mem::take(&mut batch),
                });
                bytes = 0;
            }
        }
        if !batch.is_empty() {
            lists.push(OpList {
                key: okey.clone(),
                ops: batch,
            });
        }
        lists
    }

    /// The lists that replace an object with `obj`, in lists the engine
    /// accepts: the first replaces the data and attributes, the rest carry
    /// the key–value table in batches (or it as well, if it is small). With
    /// more than one, or as a part of
    /// replacement `token`, the first also marks the copy as half replaced
    /// (D595), and the caller ends that ([`Self::replaced`]) with the token
    /// returned once every list is committed; none if the sender marked it
    /// and will end it.
    fn object_lists(
        &self,
        okey: &ObjKey,
        obj: WireObject,
        token: Option<Vec<u8>>,
    ) -> (Vec<OpList>, Option<Vec<u8>>) {
        let mut rest = self.kv_lists(okey, obj.kv);
        let limit = self.shard.borrow().max_list_bytes() / 2;
        let mut table = Vec::new();
        if let [only] = &mut rest[..] {
            let held: usize = only
                .ops
                .iter()
                .map(|o| match o {
                    Op::KvPut(k, v) => k.len() + v.len() + 32,
                    _ => 0,
                })
                .sum();
            if held + obj.data.len() <= limit {
                table = std::mem::take(&mut only.ops);
                rest.clear();
            }
        }
        let senders = obj.attrs.iter().any(|(k, _)| k == REPLACING);
        let token = token.or_else(|| (!rest.is_empty() && !senders).then(replacing_token));
        let mut first = vec![Op::Delete];
        match obj.runs {
            // Each run where it was: the holes stay holes (issue #158).
            Some(runs) => {
                let mut at = 0;
                for (lb, n) in runs {
                    let len = n as usize * 4096;
                    first.push(Op::Write {
                        off: lb * 4096,
                        data: obj.data[at..at + len].to_vec().into(),
                        crcs: None,
                    });
                    at += len;
                }
            }
            None if !obj.data.is_empty() => first.push(Op::Write {
                off: 0,
                data: obj.data.into(),
                crcs: None,
            }),
            None => {}
        }
        // Its blocks in content objects, referred to as the sender's are.
        for r in obj.refs {
            first.push(Op::Refer {
                off: r.at as u64 * 4096,
                reference: hyperstor_engine::Reference {
                    domain: r.domain,
                    content: r.content,
                    offset: r.offset,
                    crcs: hyperstor_engine::Crcs::from_slice(&r.crcs),
                },
            });
        }
        first.push(Op::Truncate(obj.size));
        first.extend(obj.attrs.into_iter().map(|(k, v)| Op::SetAttr(k, v)));
        first.extend(
            token
                .iter()
                .map(|t| Op::SetAttr(REPLACING.to_vec(), t.clone())),
        );
        first.extend(table);
        let mut lists = vec![OpList {
            key: okey.clone(),
            ops: first,
        }];
        lists.extend(rest);
        (lists, token)
    }

    #[allow(clippy::too_many_arguments)]
    async fn repl(
        self: &Rc<Self>,
        req: u64,
        conn: u64,
        to: Target,
        key: WireKey,
        off: u64,
        crcs: Vec<u32>,
        data: IoBuf,
        tx: Sender<Frame>,
    ) {
        // Timed stage by stage as a client's write is ([`Self::write`]).
        let spans = Spans::begin(data.len());
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if let Err(m) = self.check(&to, false).await {
            return send(m);
        }
        spans.mark();
        if verify_crcs(&data, &crcs).is_err() {
            return send(err(Code::Checksum, &self.map(), "payload checksum"));
        }
        spans.lap(Stage::NodeReplVerify);
        let Ok(okey) = engine_key(&to, &key) else {
            return send(err(Code::Invalid, &self.map(), "bad namespace"));
        };
        spans.mark();
        self.note_written(conn, &okey);
        let local = self.enqueue(OpList {
            key: okey,
            ops: vec![Op::Write {
                off,
                data,
                crcs: Some(crcs),
            }],
        });
        spawn(async move {
            let r = local.await;
            spans.lap(Stage::NodeReplCommit);
            if r.is_ok() {
                spans.end(
                    Stage::NodeRepl,
                    &[Stage::NodeReplVerify, Stage::NodeReplCommit],
                );
            }
            send(match r {
                Ok(c) => Msg::ReplOk {
                    revision: c.revision,
                },
                Err(e) => Msg::Error {
                    code: Code::Io,
                    map_epoch: 0,
                    detail: e,
                },
            });
        });
    }

    /// Notes that a backfill target missed a write or push.
    fn fill_failed(&self, pool: u32, pg: u32, device: u32) {
        if let Some(f) = self.backfills.borrow_mut().get_mut(&(pool, pg, device)) {
            *f = true;
        }
    }

    /// What this node holds of a PG, as `(key, digest)` in key order, once
    /// every commit queued so far is done: everything that reached this
    /// node before the request is in it (09-replication.md §8.5).
    /// Counts the index pages read in this thread's own calls between
    /// `before` and `after` ([`hyperstor_engine::Shard::index_reads`]) against `path` (R0).
    /// Counts what opening the device read of its index, all of it in
    /// this thread's calls before anything else ran, against
    /// [`IndexPath::Open`] (I577): the engine's total less what the paths
    /// counted meanwhile, so nothing is counted twice.
    async fn note_opened(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        let total = self.shard.get().await.index_reads();
        let m = &self.metrics;
        let counted: u64 = m.index_sync_reads.iter().map(|a| a.load(Relaxed)).sum();
        let counted_us: u64 = m.index_sync_read_us.iter().map(|a| a.load(Relaxed)).sum();
        let i = IndexPath::ALL
            .iter()
            .position(|p| *p == IndexPath::Open)
            .unwrap();
        m.index_sync_reads[i].fetch_add(total.0.saturating_sub(counted), Relaxed);
        m.index_sync_read_us[i].fetch_add((total.1 / 1000).saturating_sub(counted_us), Relaxed);
    }

    /// The shard now, as [`ShardCell::borrow`](shard_cell::ShardCell::borrow), with the index pages read
    /// through it counted against `path` (#843): what looks an object up
    /// in place uses this, not the bare shard, whose reads are `other`.
    /// Not held across an `.await`, nor while another count of the same
    /// reads runs, or they would be counted twice.
    pub(crate) fn look(&self, path: IndexPath) -> Look<'_> {
        self.looking(path, self.shard.borrow())
    }

    /// [`Self::look`] once no commit is in flight, as [`ShardCell::get`](shard_cell::ShardCell::get).
    pub(crate) async fn look_idle(&self, path: IndexPath) -> Look<'_> {
        self.looking(path, self.shard.get().await)
    }

    fn looking<'a>(
        &'a self,
        path: IndexPath,
        sh: std::cell::Ref<'a, hyperstor_engine::Shard>,
    ) -> Look<'a> {
        Look {
            st: self,
            before: sh.index_reads(),
            sh,
            path,
        }
    }

    fn index_note(&self, path: IndexPath, before: (u64, u64), after: (u64, u64)) {
        use std::sync::atomic::Ordering::Relaxed;
        let i = IndexPath::ALL.iter().position(|p| *p == path).unwrap();
        let m = &self.metrics;
        m.index_sync_reads[i].fetch_add(after.0.saturating_sub(before.0), Relaxed);
        m.index_sync_read_us[i].fetch_add(after.1.saturating_sub(before.1) / 1000, Relaxed);
    }

    /// Reads index pages a call missed (D462) in one batch through the
    /// device's io_uring (or in this call for devices without a
    /// descriptor) and hands them to the shard. False if the read failed
    /// or a page was refused: the caller then reads in its own call.
    async fn read_missed_pages(&self, misses: &[hyperstor_engine::IndexMiss]) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let ios: Vec<(u64, usize, usize)> = misses
            .iter()
            .enumerate()
            .map(|(i, m)| {
                (
                    m.pno * hyperstor_engine::BLOCK as u64,
                    i * hyperstor_engine::BLOCK,
                    hyperstor_engine::BLOCK,
                )
            })
            .collect();
        let buf = AlignedBuf::zeroed(misses.len() * hyperstor_engine::BLOCK);
        let read = match self.dev.raw_fd() {
            // SAFETY: as for `device_read`: the descriptor is the
            // device's, open while this reactor runs, and the kernel
            // holds its own reference once a read starts.
            Some(fd) => hyperstor_reactor::time::timeout(self.read_timeout.get(), unsafe {
                hyperstor_reactor::file::read_into(fd, buf, &ios)
            })
            .await
            .ok()
            .and_then(Result::ok),
            None => self
                .shard
                .get()
                .await
                .read_index_pages(misses)
                .ok()
                .map(|bufs| {
                    let mut b = AlignedBuf::zeroed(misses.len() * hyperstor_engine::BLOCK);
                    for (i, p) in bufs.iter().enumerate() {
                        b[i * hyperstor_engine::BLOCK..(i + 1) * hyperstor_engine::BLOCK]
                            .copy_from_slice(&p[..hyperstor_engine::BLOCK]);
                    }
                    b
                }),
        };
        let Some(buf) = read else { return false };
        let pages: Vec<(hyperstor_engine::IndexMiss, &[u8])> = misses
            .iter()
            .enumerate()
            .map(|(i, m)| {
                (
                    *m,
                    &buf[i * hyperstor_engine::BLOCK..(i + 1) * hyperstor_engine::BLOCK],
                )
            })
            .collect();
        self.metrics
            .index_ring_reads
            .fetch_add(pages.len() as u64, Relaxed);
        self.shard.get_mut().await.take_index_pages(&pages).is_ok()
    }

    /// Runs `f`, a call that only reads, with no index page read in this
    /// reactor's own calls (D462, #571 R2): the pages it misses are read
    /// together through the reactor's io_uring, taken in, and `f` runs
    /// again. After [`INDEX_ROUNDS`] rounds, or if the ring's read fails
    /// or a page read is refused, `f` runs reading what it still lacks
    /// itself, as before, its reads counted against `path`.
    async fn off_reactor<T>(
        &self,
        path: IndexPath,
        f: impl Fn(&hyperstor_engine::Shard) -> T,
    ) -> T {
        for _ in 0..INDEX_ROUNDS {
            let misses = match self.shard.get_mut().await.without_index_reads(|s| f(s)) {
                Ok(v) => return v,
                Err(m) => m,
            };
            if !self.read_missed_pages(&misses).await {
                break;
            }
        }
        let sh = self.shard.get().await;
        let before = sh.index_reads();
        let out = f(&sh);
        self.index_note(path, before, sh.index_reads());
        out
    }

    /// A turn to answer a peer's light `Digests` or `Holds`
    /// ([`INDEX_ANSWERS`] at once, I531); none if the wait outlasted the
    /// caller's deadline, since it has given up.
    async fn answer_turn(&self) -> Option<AnswerTurn<'_>> {
        let asked = std::time::Instant::now();
        while self.answering.get() >= INDEX_ANSWERS {
            if asked.elapsed() >= CALL_TIMEOUT {
                return None;
            }
            sleep(Duration::from_millis(5)).await;
        }
        self.answering.set(self.answering.get() + 1);
        Some(AnswerTurn(&self.answering))
    }

    /// The answer to a question whose caller gave up while it waited.
    fn gave_up(&self) -> Msg {
        err(
            Code::Busy,
            &self.map(),
            "busy answering others; asked too long ago",
        )
    }

    async fn digests(&self, to: Target, deep: bool) -> (Msg, Vec<u8>) {
        if let Err(m) = self.check(&to, false).await {
            return (m, Vec::new());
        }
        if deep {
            self.verify_pg(to.pool, to.pg).await;
        }
        self.drained().await;
        let entries: Vec<_> = self
            .local_digests(to.pool, to.pg)
            .await
            .into_iter()
            .map(|(k, d)| (wire_key(&k), d))
            .collect();
        if let Err(m) = self.unsplit(&to) {
            return (m, Vec::new());
        }
        (Msg::DigestsOk, encode_digests(&entries))
    }

    /// Which blocks this node holds of each object of a PG (D223), once
    /// every commit queued so far is done, as [`Self::digests`].
    async fn holds(&self, to: Target) -> (Msg, Vec<u8>) {
        if let Err(m) = self.check(&to, false).await {
            return (m, Vec::new());
        }
        self.drained().await;
        let entries: Vec<_> = self
            .local_holds(to.pool, to.pg)
            .await
            .into_iter()
            .map(|(k, h)| (wire_key(&k), h))
            .collect();
        if let Err(m) = self.unsplit(&to) {
            return (m, Vec::new());
        }
        (Msg::HoldsOk, encode_holds(&entries))
    }

    /// [`Self::holds`] of this device, from the index, paced by
    /// [`Pacer`].
    async fn local_holds(&self, pool: u32, pg: u32) -> Vec<(ObjKey, HeldBlocks)> {
        let keys = self
            .off_reactor(IndexPath::Walk, |sh| sh.list_pg(pool, pg))
            .await;
        let mut out = Vec::with_capacity(keys.len());
        let mut pacer = Pacer::new();
        // A batch of objects at a time, their leaves read through the ring
        // together (D462, D464).
        for batch in keys.chunks(WALK_BATCH) {
            let held: Vec<_> = self
                .off_reactor(IndexPath::Walk, |sh| {
                    batch.iter().map(|k| sh.held(k)).collect()
                })
                .await;
            for (k, h) in batch.iter().zip(held) {
                if let Some((digest, blocks)) = h {
                    out.push((k.clone(), HeldBlocks { digest, blocks }));
                }
                pacer.pace().await;
            }
        }
        out
    }

    /// This device's digests of a PG; [`DAMAGED`] for objects a deep scrub
    /// found damaged. Paced by [`Pacer`] (I183, I519), and a large object's digest in parts (I188), so
    /// that pings and heartbeats get through. An
    /// object written meanwhile is digested as its batch finds it: scrub
    /// looks twice before it repairs, and backfill sends what differs,
    /// with live writes covering the rest.
    async fn local_digests(&self, pool: u32, pg: u32) -> Vec<(ObjKey, u64)> {
        let keys = self
            .off_reactor(IndexPath::Walk, |sh| sh.list_pg(pool, pg))
            .await;
        let mut out = Vec::with_capacity(keys.len());
        let mut pacer = Pacer::new();
        for (i, k) in keys.iter().enumerate() {
            // A batch's leaves read through the ring together before its
            // digests are taken, which then find them cached (D462, D464).
            if i % WALK_BATCH == 0 {
                let batch = &keys[i..(i + WALK_BATCH).min(keys.len())];
                self.off_reactor(IndexPath::Walk, |sh| {
                    for k in batch {
                        std::hint::black_box(sh.held(k));
                    }
                })
                .await;
            }
            let d = self.digest(k).await;
            pacer.pace().await;
            let Some(d) = d else {
                continue;
            };
            let d = if self.damaged.borrow().contains(k) {
                DAMAGED
            } else {
                d
            };
            out.push((k.clone(), d));
        }
        out
    }

    /// An object's digest, [`DAMAGED`] for a copy left half replaced
    /// (D595), and for no other.
    async fn digest(&self, key: &ObjKey) -> Option<u64> {
        let d = self.content_digest(key).await?;
        // No wait since it was taken: of the same copy.
        Some(if self.half_replaced(key, IndexPath::Walk) {
            DAMAGED
        } else if d == DAMAGED {
            DAMAGED + 1
        } else {
            d
        })
    }

    /// Whether this device's copy of `key` is being replaced in parts, or
    /// was left so (D595), its index reads counted against `path`. Only
    /// where the shard may be borrowed.
    fn half_replaced(&self, key: &ObjKey, path: IndexPath) -> bool {
        replacing(&self.look(path), key).is_some()
    }

    /// Ends the replacement `token` of `key` once every part of it is
    /// committed, so the copy counts again. Nothing to do if the object was
    /// deleted or replaced whole since; false if another replacement of it
    /// has begun.
    async fn replaced(&self, key: &ObjKey, token: &[u8]) -> bool {
        self.drained().await;
        match replacing(&self.look(IndexPath::Background), key) {
            None => return true,
            Some(t) if t != token => return false,
            Some(_) => {}
        }
        self.enqueue(OpList {
            key: key.clone(),
            ops: vec![Op::RmAttr(REPLACING.to_vec())],
        })
        .await
        .is_ok()
    }

    /// Makes sure this primary's copy of `key` isn't a half replaced one
    /// (D595): waits for a repair under way, then fetches a member's copy
    /// if it still is. The answer for the caller if that can't be done now.
    async fn heal(&self, to: Target, key: &ObjKey) -> Result<(), Msg> {
        let t = std::time::Instant::now();
        let mut tried = false;
        loop {
            while self.exec_locks.borrow().contains(key) {
                if t.elapsed() > REPL_TIMEOUT {
                    return Err(err(
                        Code::Unavailable,
                        &self.map(),
                        "the object is being repaired",
                    ));
                }
                sleep(Duration::from_millis(1)).await;
            }
            self.shard.idle().await;
            if self.exec_locks.borrow().contains(key) {
                continue;
            }
            if !self.half_replaced(key, IndexPath::Client) {
                return Ok(());
            }
            if tried {
                return Err(err(
                    Code::Unavailable,
                    &self.map(),
                    "this copy was left half replaced, and no member's could be fetched",
                ));
            }
            tried = true;
            let members: Vec<u32> = self
                .map()
                .pg(to.pool, to.pg)
                .map(|p| p.acting.clone())
                .unwrap_or_default();
            for m in members {
                if m != self.me
                    && m != NO_DEVICE
                    && self.repair_own(to, key, m, "left half replaced").await
                {
                    break;
                }
            }
        }
    }

    /// An object's digest ([`Shard::digest`](hyperstor_engine::Shard::digest)); a large one a part of
    /// [`DIGEST_PART`] bytes at a time with a yield between (I188), so that
    /// pings get through: at once, a table of 215 MB held the reactor for
    /// 290 ms, near the peer timeout. If the object changes between parts,
    /// the digest begins again; after two such restarts it is taken at
    /// once.
    async fn content_digest(&self, key: &ObjKey) -> Option<u64> {
        let mut restarts = 0;
        let mut step = {
            let sh = self.shard.get().await;
            let before = sh.index_reads();
            let step = sh.digest_begin(key);
            self.index_note(IndexPath::Walk, before, sh.index_reads());
            step?
        };
        loop {
            match step {
                DigestPart::Done(d) => return Some(d),
                DigestPart::More(g) => {
                    hyperstor_reactor::yield_now().await;
                    let sh = self.shard.get().await;
                    let before = sh.index_reads();
                    let next = match sh.digest_part(g, DIGEST_PART) {
                        Some(s) => Some(s),
                        None if restarts < 2 => {
                            restarts += 1;
                            sh.digest_begin(key)
                        }
                        None => {
                            let d = sh.digest(key);
                            self.index_note(IndexPath::Walk, before, sh.index_reads());
                            return d;
                        }
                    };
                    self.index_note(IndexPath::Walk, before, sh.index_reads());
                    step = next?;
                }
            }
        }
    }

    /// Deep scrub of this device's copy of a PG: reads every object, which
    /// checks every block's CRC (08-engine.md §7.2), and marks the objects
    /// that fail. At most the pool's deep rate (D224); the reads wait for
    /// the device on the ring, so I/O goes on.
    async fn verify_pg(&self, pool: u32, pg: u32) {
        let keys = self
            .off_reactor(IndexPath::Background, |sh| sh.list_pg(pool, pg))
            .await;
        for key in keys {
            // On the ring, with recovery's share of reads (I257).
            let read = self
                .device_read(ReadKind::Background, |sh| {
                    let size = sh.stat(&key).ok_or(EngineError::NotFound)?.size;
                    sh.read_begin(&key, 0, size.div_ceil(4096) * 4096)
                })
                .await;
            match read {
                Ok(b) => {
                    let rate = self
                        .map()
                        .pools
                        .get(&pool)
                        .map_or(ScrubSettings::default().deep_rate_mib, |p| {
                            p.scrub.deep_rate_mib
                        });
                    // Slowed further while the device's latency is high
                    // (D573).
                    let pause =
                        Duration::from_secs_f64(b.len() as f64 / (rate as f64 * (1 << 20) as f64));
                    sleep(self.governor.stretch(pause, f64::from(rate))).await;
                }
                Err(EngineError::Checksum { .. }) => {
                    if self.damaged.borrow_mut().insert(key) {
                        metrics::ShardMetrics::add(&self.metrics.scrub_damaged, 1);
                    }
                }
                _ => hyperstor_reactor::yield_now().await,
            }
        }
    }

    /// Replaces an object with a primary's copy (backfill, 09-replication.md §8.5).
    /// Namespace 0 means: delete every object of the PG first.
    #[allow(clippy::too_many_arguments)]
    async fn push(
        self: &Rc<Self>,
        req: u64,
        conn: u64,
        to: Target,
        key: WireKey,
        crcs: Vec<u32>,
        data: IoBuf,
        tx: Sender<Frame>,
    ) {
        let send = move |m: Msg| {
            let _ = tx.send(Frame::new(req, &m, &[]));
        };
        if let Err(m) = self.check(&to, false).await {
            return send(m);
        }
        let lists: Vec<OpList> = if key.ns == 0 {
            self.look(IndexPath::Background)
                .list_pg(to.pool, to.pg)
                .into_iter()
                .map(|k| OpList {
                    key: k,
                    ops: vec![Op::Delete],
                })
                .collect()
        } else {
            if verify_crcs(&data, &crcs).is_err() {
                return send(err(Code::Checksum, &self.map(), "payload checksum"));
            }
            let Ok(okey) = engine_key(&to, &key) else {
                return send(err(Code::Invalid, &self.map(), "bad namespace"));
            };
            // No wait from here to the queueing.
            if let Some(m) = self.overtaken(conn, &to, &okey) {
                return send(m);
            }
            let mut ops = vec![Op::Delete];
            if !data.is_empty() {
                ops.push(Op::Write {
                    off: 0,
                    data,
                    crcs: Some(crcs),
                });
            }
            vec![OpList { key: okey, ops }]
        };
        let replaced: Vec<ObjKey> = lists.iter().map(|l| l.key.clone()).collect();
        let done: Vec<_> = lists.into_iter().map(|l| self.enqueue(l)).collect();
        let me = self.clone();
        spawn(async move {
            let mut ok = true;
            for d in done {
                ok &= d.await.is_ok();
            }
            if ok {
                let mut damaged = me.damaged.borrow_mut();
                for k in &replaced {
                    damaged.remove(k);
                }
            }
            send(if ok {
                Msg::PushOk
            } else {
                Msg::Error {
                    code: Code::Io,
                    map_epoch: 0,
                    detail: "push failed".into(),
                }
            });
        });
    }

    /// True while the test hook cuts this node off from the map service.
    fn cut_off(&self) -> bool {
        self.blocked
            .as_ref()
            .is_some_and(|b| b.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// The sealing keys this node holds, which key its pings (D379).
    fn ping_keys(&self) -> Option<Arc<hyperstor_pki::seal::SealingKeys>> {
        self.sealing
            .borrow()
            .as_ref()
            .map(|s| s.keys())
            .filter(|k| !k.is_empty())
    }

    /// Whether only keyed pings count: the cluster's mode is `require`.
    fn pings_keyed_only(&self) -> bool {
        self.map().data_tls == hyperstor_meta::DataTls::Require
    }

    /// Answers peers' UDP pings with the nonce each carries, and notes
    /// which peer answered each of this device's own in time (D185).
    ///
    /// A keyed ping (D379) is answered when its MAC holds and it is for
    /// this node, with a keyed answer under the same key; a keyed answer
    /// counts when its MAC holds for the node that was pinged. One
    /// without a key is answered and counted as before, except in mode
    /// `require`, where it is ignored.
    async fn udp_pings(self: Rc<Self>, sock: Rc<UdpSocket>, node: u32) {
        let mut buf = [0u8; 64];
        loop {
            let (n, from) = match sock.recv_from(&mut buf).await {
                Ok(r) => r,
                Err(_) => {
                    sleep(PING_WAIT).await;
                    continue;
                }
            };
            let answered = |nonce: u64, from_node: Option<u32>| {
                let mut pings = self.udp_pings.borrow_mut();
                // An answer for another node than was pinged takes
                // nothing: the ping still waits for its own.
                if let Some((_, _, pinged)) = pings.get(&nonce)
                    && from_node.is_some_and(|n| n != *pinged)
                {
                    return;
                }
                if let Some((path, sent, _)) = pings.remove(&nonce)
                    && sent.elapsed() <= PING_WAIT
                {
                    self.udp_pongs
                        .borrow_mut()
                        .insert(path, std::time::Instant::now());
                }
            };
            if n == UDP_KEYED_LEN {
                let Some(keys) = self.ping_keys() else {
                    continue;
                };
                if let Some((nonce, to, id)) = open_keyed_ping(&keys, UDP_KEYED_PING, &buf[..n]) {
                    if to == node
                        && let Some(pong) = keyed_ping(&keys, id, UDP_KEYED_PONG, nonce, node)
                    {
                        let _ = sock.send_to(&pong, from);
                    }
                } else if let Some((nonce, of, _)) =
                    open_keyed_ping(&keys, UDP_KEYED_PONG, &buf[..n])
                {
                    answered(nonce, Some(of));
                }
                continue;
            }
            if n != UDP_PLAIN_LEN || self.pings_keyed_only() {
                continue;
            }
            let kind: [u8; 4] = buf[..4].try_into().unwrap();
            if kind == UDP_PING {
                buf[..4].copy_from_slice(&UDP_PONG);
                let _ = sock.send_to(&buf[..12], from);
            } else if kind == UDP_PONG {
                answered(u64::from_le_bytes(buf[4..12].try_into().unwrap()), None);
            }
        }
    }

    /// Pings every node this reactor shares a PG with, every 100 ms, on
    /// each of its paths: its devices' endpoints on this node's networks,
    /// else its address. Reports to the map service a node silent on every
    /// path for `peer_timeout` (D40), and an endpoint silent while the node
    /// answers on another (D210). The map service marks a node or an
    /// endpoint down on reports from two distinct nodes. Pings go over
    /// UDP, and over TCP too until a path first answers over UDP (D185).
    async fn peer_watch(self: Rc<Self>, node: u32, peer_timeout: Duration) {
        let last_ok: Rc<RefCell<HashMap<SocketAddr, std::time::Instant>>> = Rc::default();
        // Nodes reported since they last answered: logged once each; and
        // endpoints the same way.
        let reported: Rc<RefCell<HashSet<u32>>> = Rc::default();
        let mut reported_eps: HashSet<SocketAddr> = HashSet::new();
        // Paths that have answered over UDP, so need no TCP ping; when each
        // was first watched; those logged as answering over TCP only.
        let mut udp_seen: HashSet<SocketAddr> = HashSet::new();
        let mut watched: HashMap<SocketAddr, std::time::Instant> = HashMap::new();
        let mut tcp_only: HashSet<SocketAddr> = HashSet::new();
        const TICK: Duration = Duration::from_millis(100);
        let mut ticked = std::time::Instant::now();
        loop {
            sleep(TICK).await;
            // A tick this late means this reactor was held (I188): the
            // pings it sent meanwhile timed out or their answers wait
            // unread. That says nothing about the peers, so their silence
            // is counted afresh. Otherwise two nodes held at once report
            // every other node, as a primary digesting a large table did.
            let late = ticked.elapsed() >= TICK + STALL;
            ticked = std::time::Instant::now();
            // In `require` only keyed pings count (D379), and a node
            // that hasn't fetched the keys yet (seconds after its start)
            // can send none: it can't tell a dead peer from its own lack
            // of a key, so it counts no silence and reports nobody.
            let keys = self.ping_keys();
            let keyed_only = self.pings_keyed_only();
            if late || (keyed_only && keys.is_none()) {
                for t in last_ok.borrow_mut().values_mut() {
                    *t = ticked;
                }
            }
            let map = self.map();
            let networks = self.networks.borrow().clone();
            let mut peers: HashMap<u32, Vec<SocketAddr>> = HashMap::new();
            let mut addrs: HashMap<u32, SocketAddr> = HashMap::new();
            for pg in map.pgs.values() {
                if !pg.acting.contains(&self.me) && !pg.up.contains(&self.me) {
                    continue;
                }
                for d in pg.acting.iter().chain(pg.up.iter()) {
                    if let Some(dev) = map.devices.get(d)
                        && dev.node != node
                        && map.nodes.get(&dev.node).is_some_and(|n| n.up)
                    {
                        addrs.entry(dev.node).or_insert(dev.addr);
                        let paths = peers.entry(dev.node).or_default();
                        if map.endpoints.contains_key(d) {
                            for a in map.device_paths_on(*d, &networks) {
                                if !paths.contains(&a) && a != dev.addr {
                                    paths.push(a);
                                }
                            }
                        }
                    }
                }
            }
            // A node with no endpoint on this node's networks is pinged at
            // its first device's address, as before networks.
            for (peer, paths) in peers.iter_mut() {
                if paths.is_empty() {
                    paths.push(addrs[peer]);
                }
            }
            let all: HashSet<SocketAddr> = peers.values().flatten().copied().collect();
            let now = std::time::Instant::now();
            // A path that left (its node down, no longer sharing a PG)
            // starts afresh when it comes back: its old silence isn't news.
            last_ok.borrow_mut().retain(|a, _| all.contains(a));
            reported.borrow_mut().retain(|p| peers.contains_key(p));
            reported_eps.retain(|a| all.contains(a));
            udp_seen.retain(|a| all.contains(a));
            watched.retain(|a, _| all.contains(a));
            tcp_only.retain(|a| all.contains(a));
            self.udp_pings
                .borrow_mut()
                .retain(|_, (_, sent, _)| now.duration_since(*sent) <= PING_WAIT);
            // Answers over UDP since the last tick. One older than the
            // path's entry (a peer that just came back, a tick counted
            // afresh) changes nothing.
            for (&path, &t) in self.udp_pongs.borrow().iter() {
                if !all.contains(&path) {
                    continue;
                }
                udp_seen.insert(path);
                let mut lo = last_ok.borrow_mut();
                let e = lo.entry(path).or_insert(now);
                if t > *e {
                    *e = t;
                }
            }
            for (peer, paths) in peers {
                let silent: Vec<(SocketAddr, Duration)> = paths
                    .iter()
                    .filter_map(|a| {
                        let first = *last_ok.borrow_mut().entry(*a).or_insert(now);
                        let quiet = now.duration_since(first);
                        (quiet > peer_timeout).then_some((*a, quiet))
                    })
                    .collect();
                if silent.len() < paths.len() {
                    reported.borrow_mut().remove(&peer);
                }
                reported_eps.retain(|a| !paths.contains(a) || silent.iter().any(|(s, _)| s == a));
                if !silent.is_empty() && !self.cut_off() {
                    if silent.len() == paths.len() {
                        if reported.borrow_mut().insert(peer) {
                            eprintln!(
                                "hyperstord: device {}: node {peer} silent for {} ms; reporting it",
                                self.me,
                                silent.iter().map(|(_, q)| *q).min().unwrap().as_millis()
                            );
                        }
                        let _ = self
                            .client
                            .call_meta(&Msg::PeerDown {
                                reporter: node,
                                peer,
                            })
                            .await;
                    } else {
                        for (addr, quiet) in &silent {
                            if reported_eps.insert(*addr) {
                                eprintln!(
                                    "hyperstord: device {}: endpoint {addr} of node {peer} silent for {} ms; reporting it",
                                    self.me,
                                    quiet.as_millis()
                                );
                            }
                            let _ = self
                                .client
                                .call_meta(&Msg::EndpointDown {
                                    reporter: node,
                                    addr: *addr,
                                })
                                .await;
                        }
                    }
                }
                for addr in paths {
                    let since = *watched.entry(addr).or_insert(now);
                    let udp = self.udp.borrow().clone();
                    if let Some(u) = &udp
                        && self.partitioned(addr).is_ok()
                    {
                        // Keyed where this node holds the keys (D379),
                        // and without a key too unless the mode is
                        // `require`: a peer from before keys answers
                        // that one. One nonce: either answer counts.
                        let nonce = hyperstor_client::random_u64();
                        self.udp_pings.borrow_mut().insert(nonce, (addr, now, peer));
                        if let Some(keys) = &keys
                            && let Some(id) = keys.current()
                            && let Some(d) = keyed_ping(keys, id, UDP_KEYED_PING, nonce, peer)
                        {
                            let _ = u.send_to(&d, addr);
                        }
                        if !keyed_only {
                            let mut d = [0u8; UDP_PLAIN_LEN];
                            d[..4].copy_from_slice(&UDP_PING);
                            d[4..].copy_from_slice(&nonce.to_le_bytes());
                            let _ = u.send_to(&d, addr);
                        }
                    }
                    if udp.is_some() && udp_seen.contains(&addr) {
                        continue;
                    }
                    if udp.is_some()
                        && now.duration_since(since) >= TCP_ONLY_AFTER
                        && tcp_only.insert(addr)
                    {
                        eprintln!(
                            "hyperstord: device {}: node {peer} answers no UDP pings at {addr}; pinging it over TCP (D185)",
                            self.me
                        );
                    }
                    if self
                        .ping_faults
                        .borrow()
                        .as_ref()
                        .is_some_and(|f| f.tcp_lost(peer))
                    {
                        continue;
                    }
                    let me = self.clone();
                    let last_ok = last_ok.clone();
                    spawn(async move {
                        // The ping gives up on its own (its pending entry
                        // with it); its connection, which carries nothing
                        // else (I187), stays.
                        let ping = async {
                            let c = me.ping_peer(addr).await.ok()?;
                            c.try_within(&Msg::Ping, &[], PING_WAIT).await.ok()
                        };
                        if let Ok(Some((Msg::Pong, _))) =
                            hyperstor_reactor::time::timeout(PING_WAIT, ping).await
                        {
                            last_ok.borrow_mut().insert(addr, std::time::Instant::now());
                        }
                    });
                }
            }
        }
    }

    /// Whether the map service is to hear of this device's failure: not
    /// yet told, or told and since put back in by a newer map (I608).
    fn failure_to_report(&self) -> bool {
        match self.failure_reported.get() {
            None => true,
            Some(at) => {
                let map = self.map();
                map.epoch > at && map.devices.get(&self.me).is_some_and(|d| d.up_in)
            }
        }
    }

    /// Heartbeats to the map service every 100 ms, once every device of
    /// the node is open (`opening` at 0, I188): the map service marks a
    /// node up on its first heartbeat, and a device still opening answers
    /// no pings, so its peers would report the node silent at once. A
    /// device with a large index takes seconds to open.
    async fn heartbeat(self: Rc<Self>, node: u32, opening: Arc<std::sync::atomic::AtomicUsize>) {
        while opening.load(std::sync::atomic::Ordering::Acquire) > 0 {
            sleep(Duration::from_millis(10)).await;
        }
        loop {
            // Slow reads, reported every second while they last (D543).
            if let Some(last) = self.slow.get()
                && !self.failed.get()
                && !self.cut_off()
                && last.is_none_or(|t| t.elapsed() >= SLOW_REPORT_EVERY)
            {
                self.slow.set(Some(Some(std::time::Instant::now())));
                let r = self
                    .client
                    .call_meta(&Msg::DeviceSlow { device: self.me })
                    .await;
                // A leader from before D543 doesn't know the report: the
                // device fails itself, as it did then.
                if let Ok((
                    Msg::Error {
                        code: Code::Invalid,
                        ..
                    },
                    _,
                )) = r
                    && self.slow.get().is_some()
                {
                    eprintln!(
                        "hyperstord: device {} failed: its reads keep taking over the read timeout, and the map service's leader can't take a slow report",
                        self.me
                    );
                    self.failed.set(true);
                }
            }
            if self.failed.get() && !self.cut_off() && self.failure_to_report() {
                let r = self
                    .client
                    .call_meta(&Msg::DeviceFailed { device: self.me })
                    .await;
                if let Ok((Msg::Noted { map_epoch }, _)) = r {
                    self.failure_reported.set(Some(map_epoch));
                }
            }
            if !self.cut_off() {
                // The lease runs from when the heartbeat was sent, which is
                // before the map service granted it.
                let sent = std::time::Instant::now();
                if let Ok((
                    Msg::HeartbeatOk {
                        map_epoch,
                        lease_ms,
                    },
                    _,
                )) = self.client.call_meta(&Msg::Heartbeat { node }).await
                {
                    if map_epoch > self.map().epoch {
                        let _ = self.client.refresh_map().await;
                    }
                    // A lease is taken only with a map at least as new as
                    // the one published when it was granted, which may
                    // blocklist a client (06-metadata.md §9): the map service
                    // counts on it. A revocation applies at once.
                    if lease_ms == 0 || self.map().epoch >= map_epoch {
                        self.lease_until
                            .set(Some(sent + Duration::from_millis(lease_ms as u64)));
                    }
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Reports this device's stuck PGs to the map service about once a
    /// second (I276): fences held over [`FENCE_STUCK`] for an epoch newer
    /// than its map, and PGs it is primary of that have failed to peer
    /// for over [`PEER_STUCK`]. The leader raises its map's epoch past
    /// such a fence and shows both in health. Nothing is sent while
    /// nothing is stuck; an older map service refuses it, harmlessly.
    async fn stuck(self: Rc<Self>) {
        loop {
            sleep(Duration::from_secs(1)).await;
            if self.cut_off() {
                continue;
            }
            let map = self.map();
            let now = std::time::Instant::now();
            let mut pgs: Vec<(u32, u32, u64)> = {
                let at = self.fenced_at.borrow();
                self.fenced
                    .borrow()
                    .iter()
                    .filter(|(k, e)| {
                        **e > map.epoch
                            && at
                                .get(k)
                                .is_some_and(|t| now.duration_since(*t) >= FENCE_STUCK)
                    })
                    .map(|((p, g), e)| (*p, *g, *e))
                    .collect()
            };
            // Only PGs it still leads, and that requests still find
            // unpeered: one no request has tried lately waits for no one.
            self.unpeered.borrow_mut().retain(|(p, g), (_, last)| {
                now.duration_since(*last) < PEER_STUCK
                    && map
                        .pg(*p, *g)
                        .is_some_and(|pg| pg.primary() == Some(self.me))
            });
            pgs.extend(
                self.unpeered
                    .borrow()
                    .iter()
                    .filter(|(_, (first, _))| now.duration_since(*first) >= PEER_STUCK)
                    .map(|((p, g), _)| (*p, *g, 0)),
            );
            if pgs.is_empty() {
                continue;
            }
            pgs.sort_unstable();
            let _ = self
                .client
                .call_meta(&Msg::Stuck {
                    device: self.me,
                    pgs,
                })
                .await;
        }
    }

    /// Reports this device's data region and free bytes to the map
    /// service every 5 s (D156), in a task of its own so that a slow
    /// answer never delays a heartbeat. A report not taken (no leader
    /// yet, a member that isn't it) is sent again after 500 ms; an older
    /// map service refuses it as invalid, and is asked again only at the
    /// next period.
    async fn space(self: Rc<Self>) {
        let block = hyperstor_engine::BLOCK as u64;
        loop {
            let mut wait = SPACE_EVERY;
            if !self.cut_off() {
                let st = self.shard.get().await.stats();
                // Its kind first (D178); a map service from before kinds
                // answers it as unknown, which changes nothing.
                let _ = self
                    .client
                    .call_meta(&Msg::DeviceKind {
                        device: self.me,
                        kind: self.kind.get().code(),
                    })
                    .await;
                // And its format (D274), likewise.
                let _ = self
                    .client
                    .call_meta(&Msg::DeviceFormat {
                        device: self.me,
                        format: self.format.get(),
                    })
                    .await;
                // What its dedup passes still have to read (D589), likewise.
                let pools = self.backlogs();
                if !pools.is_empty() {
                    let _ = self
                        .client
                        .call_meta(&Msg::DedupBacklog {
                            device: self.me,
                            pools,
                        })
                        .await;
                }
                let r = self
                    .client
                    .call_meta(&Msg::DeviceSpace {
                        device: self.me,
                        total_bytes: st.data_blocks * block,
                        free_bytes: st.free_blocks * block,
                    })
                    .await;
                if !matches!(
                    r,
                    Ok((Msg::Noted { .. }, _))
                        | Ok((
                            Msg::Error {
                                code: hyperstor_proto::Code::Invalid,
                                ..
                            },
                            _
                        ))
                ) {
                    wait = Duration::from_millis(500);
                }
            }
            sleep(wait).await;
        }
    }

    /// Reports to the map service, every `every`, the bytes this device's
    /// copy of each PG it is primary of holds (D155): the PGs whose bytes
    /// changed, or all of them when the map service holds another number
    /// of them from this device (a new leader, a PG gone to another
    /// primary) or the last report failed. The same walk counts what each
    /// branch holds, head and snapshot-only blocks apart (D335, D338),
    /// reported the same way with `PgSpace`; its answer brings the heads
    /// to lay chunk versions over when they changed.
    async fn usage(self: Rc<Self>, every: Duration) {
        let mut sent: HashMap<(u32, u32), u64> = HashMap::new();
        let mut full = true;
        let mut sent_space: HashMap<(u32, u32), Vec<hyperstor_proto::space::BranchBlocks>> =
            HashMap::new();
        let mut full_space = true;
        let mut heads: (u64, hyperstor_proto::space::Heads) = (0, HashMap::new());
        loop {
            sleep(every).await;
            if self.cut_off() {
                continue;
            }
            let mine: Vec<(u32, u32)> = self
                .map()
                .pgs
                .iter()
                .filter(|(_, i)| i.primary() == Some(self.me))
                .map(|(k, _)| *k)
                .collect();
            let mut now = HashMap::with_capacity(mine.len());
            let mut space = HashMap::with_capacity(mine.len());
            for (pool, pg) in mine {
                let (bytes, branches) = self.pg_walk(pool, pg, &heads.1).await;
                now.insert((pool, pg), bytes);
                space.insert((pool, pg), branches);
            }
            let pgs = now
                .iter()
                .filter(|(k, b)| full || sent.get(k) != Some(b))
                .map(|(&(pool, pg), &b)| (pool, pg, b))
                .collect();
            let r = self
                .client
                .call_meta(&Msg::PgUsage {
                    device: self.me,
                    full,
                    pgs,
                })
                .await;
            full = match r {
                Ok((Msg::PgUsageOk { known }, _)) => known as usize != now.len(),
                _ => true,
            };
            sent = now;
            let changed: Vec<hyperstor_proto::space::PgBranches> = space
                .iter()
                .filter(|(k, b)| full_space || sent_space.get(k) != Some(b))
                .map(|(&(pool, pg), b)| (pool, pg, b.clone()))
                .collect();
            let r = self
                .client
                .call_meta_with(
                    &Msg::PgSpace {
                        device: self.me,
                        full: full_space,
                        heads: heads.0,
                    },
                    &hyperstor_proto::space::encode_report(&changed),
                )
                .await;
            full_space = match r {
                Ok((Msg::PgSpaceOk { known, heads: v }, payload)) => {
                    if v != heads.0
                        && let Ok(h) = hyperstor_proto::space::decode_heads(&payload)
                    {
                        heads = (v, h);
                    }
                    known as usize != space.len()
                }
                _ => true,
            };
            sent_space = space;
        }
    }

    /// Reports this device's load, and its drive when there is a new
    /// reading, to the map service every `every` (D218): best effort, a
    /// lost report is a lost window.
    async fn perf(self: Rc<Self>, every: Duration) {
        let mut last = std::time::Instant::now();
        let mut sent_drive: Option<hyperstor_proto::perf::Drive> = None;
        let mut since_drive = u32::MAX;
        loop {
            sleep(every).await;
            let (pgs, service, inflight_max) = self.heat.take();
            let window_ms = last.elapsed().as_millis().min(u128::from(u32::MAX)) as u32;
            last = std::time::Instant::now();
            if self.cut_off() {
                continue;
            }
            // The drive when it changed, and at least every 30 s, so a new
            // leader has it soon.
            let now = self
                .drive
                .borrow()
                .as_ref()
                .and_then(|c| drive::latest(c, std::time::Instant::now()));
            since_drive = since_drive.saturating_add(window_ms);
            let drive = match now {
                Some(d) if sent_drive.as_ref() != Some(&d) || since_drive >= 30_000 => {
                    since_drive = 0;
                    sent_drive = Some(d.clone());
                    Some(d)
                }
                _ => None,
            };
            let report = hyperstor_proto::perf::PerfReport {
                device: self.me,
                window_ms,
                pgs,
                service,
                inflight_max,
                drive,
            };
            let _ = self.client.call_meta(&Msg::PerfReport { report }).await;
        }
    }

    /// Reports this node's network ports to the map service every `every`
    /// (26-networks.md §29.8, D203): their state, addresses and counters,
    /// and hyperstor's own bytes from their addresses. Best effort: the
    /// reconciler waits for the next.
    async fn port_report(self: Rc<Self>, node: u32, every: Duration) {
        let sys = std::path::Path::new("/sys");
        loop {
            sleep(every).await;
            if self.cut_off() {
                continue;
            }
            let found = glidex_topology::net::read(sys, &glidex_topology::net::addresses());
            let own = hyperstor_client::rpc::traffic::totals();
            let ports = ports::sample(sys, &found, &own);
            let _ = self
                .client
                .call_meta(&Msg::PortReport { node, ports })
                .await;
        }
    }

    /// Tells the map service which addresses this device served without
    /// a certificate in the last ten minutes (D373; 30-data-path-tls.md
    /// §33.4), while the cluster's mode is `allow`: the list an operator
    /// reads before `require`. Every 10 s, and within a second of a new
    /// address; once, empty, within a second of the mode leaving `allow`
    /// or the last address ageing out. Best effort: an older map service refuses
    /// it, and the count per node stays.
    async fn unauthenticated_report(self: Rc<Self>) {
        const EVERY: Duration = Duration::from_secs(10);
        const KEPT_FOR: Duration = Duration::from_secs(600);
        let mut sent = std::time::Instant::now();
        let mut last: Vec<(String, u32)> = Vec::new();
        loop {
            sleep(Duration::from_secs(1)).await;
            if self.cut_off() {
                continue;
            }
            let allow = self.map().data_tls == hyperstor_meta::DataTls::Allow;
            let mut peers: Vec<(String, u32)> = {
                let mut seen = self.unauthenticated.borrow_mut();
                seen.retain(|_, (_, at)| allow && at.elapsed() <= KEPT_FOR);
                seen.iter().map(|(a, (n, _))| (a.to_string(), *n)).collect()
            };
            peers.sort();
            let new_address = peers.iter().any(|(a, _)| !last.iter().any(|(b, _)| a == b));
            let cleared = peers.is_empty() && !last.is_empty();
            let due = sent.elapsed() >= EVERY && !peers.is_empty();
            if !new_address && !cleared && !due {
                continue;
            }
            sent = std::time::Instant::now();
            let report = Msg::Unauthenticated {
                device: self.me,
                peers: peers.clone(),
            };
            // Taken or not (no leader, an older map service): the next
            // is due in its time, not at once.
            let _ = self.client.call_meta(&report).await;
            last = peers;
        }
    }

    /// Reports the host this node runs on, by its host name, to the map
    /// service (D348): at start, again after 500 ms while no leader takes
    /// it, then every 30 s, so a new leader or a renamed host is caught
    /// up. An older map service refuses it as unknown and is asked again
    /// only at the next period.
    async fn host_report(self: Rc<Self>, node: u32) {
        loop {
            let mut wait = Duration::from_secs(30);
            let name = std::fs::read_to_string("/proc/sys/kernel/hostname")
                .map(|h| h.trim().to_string())
                .unwrap_or_default();
            if !name.is_empty() && !self.cut_off() {
                let r = self.client.call_meta(&Msg::NodeHost { node, name }).await;
                if !matches!(
                    r,
                    Ok((Msg::Noted { .. }, _))
                        | Ok((
                            Msg::Error {
                                code: hyperstor_proto::Code::Invalid,
                                ..
                            },
                            _
                        ))
                ) {
                    wait = Duration::from_millis(500);
                }
            }
            sleep(wait).await;
        }
    }

    /// The bytes this device's copy of a PG holds (D155), and what each
    /// branch holds in it (D335), walked a slice of the index at a time so
    /// that I/O waits behind none of it for long.
    async fn pg_walk(
        &self,
        pool: u32,
        pg: u32,
        heads: &hyperstor_proto::space::Heads,
    ) -> (u64, Vec<hyperstor_proto::space::BranchBlocks>) {
        let mut w = space::Walk::default();
        let mut after = None;
        loop {
            // A step at a time, without index reads in this reactor's
            // calls (D462): each attempt counts into a walk of its own,
            // merged once it needed no page, so one dropped for a miss
            // counts nothing.
            let (next, part) = self
                .off_reactor(IndexPath::Usage, |sh| {
                    let mut part = space::Walk::default();
                    part.budget = Some(space::SLICE_TIME);
                    let next = part.step(sh.index(), pool, pg, after.as_ref(), USAGE_STEP, heads);
                    (next, part)
                })
                .await;
            w.merge(&part);
            match next {
                Some(k) => after = Some(k),
                None => return (w.blocks * hyperstor_engine::BLOCK as u64, w.branches()),
            }
            hyperstor_reactor::yield_now().await;
        }
    }

    /// Starts a backfill for every PG this device is primary of that has
    /// members still to fill.
    async fn backfiller(self: Rc<Self>) {
        loop {
            sleep(Duration::from_millis(100)).await;
            let map = self.map();
            // Targets that are now acting members (or no longer wanted)
            // need no special treatment any more.
            self.required.borrow_mut().retain(|(pool, pg, d)| {
                map.pg(*pool, *pg)
                    .is_some_and(|i| i.backfilling().any(|x| x == *d))
            });
            for ((pool, pg), info) in &map.pgs {
                if info.primary() != Some(self.me) {
                    continue;
                }
                for target in map.filling(info) {
                    // Past backfillfull (D182): the PG waits for room.
                    if map.backfillfull.contains(&target) {
                        continue;
                    }
                    let k = (*pool, *pg, target);
                    if self.backfills.borrow().contains_key(&k) {
                        continue;
                    }
                    // After a failure, its back-off (I531).
                    if self
                        .backfill_retry
                        .borrow()
                        .get(&k)
                        .is_some_and(|(_, at)| std::time::Instant::now() < *at)
                    {
                        continue;
                    }
                    // A few at a time to each target (I531).
                    if self
                        .backfills
                        .borrow()
                        .keys()
                        .filter(|(_, _, t)| *t == target)
                        .count()
                        >= BACKFILLS_PER_TARGET
                    {
                        continue;
                    }
                    self.backfills.borrow_mut().insert(k, false);
                    spawn(self.clone().backfill(*pool, *pg, target, info.epoch));
                }
            }
        }
    }

    /// Waits until every queued commit is done, so the engine holds every
    /// write queued so far. A commit leaves the queue when it begins and
    /// ends later (I199), so this also waits for the one in flight; the
    /// shard may then be used until the caller's next `.await`.
    async fn drained(&self) {
        #[cfg(hs_diag)]
        let t = std::time::Instant::now();
        loop {
            while !self.queue.borrow().is_empty() {
                crate::diag!("drain {}", self.me; "device {}: waiting {:?} for {} queued commits to drain", self.me, t.elapsed(), self.queue.borrow().len());
                hyperstor_reactor::yield_now().await;
            }
            self.shard.idle().await;
            if self.queue.borrow().is_empty() {
                return;
            }
        }
    }

    /// Deletes this device's copies of PGs it no longer serves (D177):
    /// each PG [`is_stray`] says it may drop, once that has held at one
    /// PG epoch for `grace`. Object by object through the commit queue, a
    /// batch at a time, checking before each that the PG is still the
    /// same, so live work goes on meanwhile.
    async fn strays(self: Rc<Self>, grace: Duration) {
        let every = (grace / 4).clamp(Duration::from_millis(50), Duration::from_secs(10));
        // Since when each stray PG has been clean, at which PG epoch.
        let mut clean: HashMap<(u32, u32), (u64, std::time::Instant)> = HashMap::new();
        loop {
            sleep(every).await;
            if self.cut_off() || self.failed.get() {
                continue;
            }
            let map = self.map();
            let held = self
                .off_reactor(IndexPath::Strays, |sh| sh.held_pgs())
                .await;
            clean.retain(|k, _| held.contains(k));
            for (pool, pg) in held {
                let Some(epoch) = is_stray(&map, self.me, pool, pg) else {
                    clean.remove(&(pool, pg));
                    continue;
                };
                let since = clean
                    .entry((pool, pg))
                    .and_modify(|e| {
                        if e.0 != epoch {
                            *e = (epoch, std::time::Instant::now());
                        }
                    })
                    .or_insert((epoch, std::time::Instant::now()));
                if since.1.elapsed() < grace {
                    continue;
                }
                let n = self.drop_copy(pool, pg, epoch).await;
                clean.remove(&(pool, pg));
                if n > 0 {
                    eprintln!(
                        "hyperstord: device {}: deleted its copy of PG {pool}.{pg} ({n} objects), which devices {:?} serve",
                        self.me,
                        map.pg(pool, pg)
                            .map(|p| p.acting.clone())
                            .unwrap_or_default()
                    );
                }
            }
        }
    }

    /// Deletes this device's objects of PG `pool`.`pg` while it is still a
    /// stray at `epoch`; returns how many went.
    async fn drop_copy(&self, pool: u32, pg: u32, epoch: u64) -> usize {
        let keys = self
            .off_reactor(IndexPath::Strays, |sh| sh.list_pg(pool, pg))
            .await;
        let mut done = 0;
        for batch in keys.chunks(DIGEST_BATCH) {
            if is_stray(&self.map(), self.me, pool, pg) != Some(epoch) {
                break;
            }
            let commits: Vec<_> = batch
                .iter()
                .map(|key| {
                    self.enqueue(OpList {
                        key: key.clone(),
                        ops: vec![Op::Delete],
                    })
                })
                .collect();
            for c in commits {
                if c.await.is_ok() {
                    done += 1;
                }
            }
            hyperstor_reactor::yield_now().await;
        }
        done
    }

    async fn backfill(self: Rc<Self>, pool: u32, pg: u32, target: u32, pg_epoch: u64) {
        let k = (pool, pg, target);
        let mut reported = false;
        // A diagnostic build says when an attempt runs long (a hung call).
        #[cfg(hs_diag)]
        let watched = {
            let done = Rc::new(std::cell::Cell::new(false));
            let (d, t) = (done.clone(), std::time::Instant::now());
            spawn(async move {
                loop {
                    sleep(Duration::from_secs(10)).await;
                    if d.get() {
                        return;
                    }
                    crate::diag!("long {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target} still running after {:?}", t.elapsed());
                }
            });
            done
        };
        // Held until the backfill is reported: its pushes, and the writes
        // the target gets meanwhile, go over one connection, in order.
        let order = self.order(pool, pg, target).await;
        let copied = match &order {
            // Writes sent before, perhaps over another connection, have
            // landed first: they aren't waited for when answered to clients,
            // so one could still come after a push that holds a newer.
            Some(o) => {
                self.fills_answered(k).await
                    && (self.backfill_once(pool, pg, target, pg_epoch, &o.conn)).await
            }
            None => {
                crate::diag!("conn {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg}: device {target} can't be reached");
                false
            }
        };
        if copied {
            // From here on every write must reach the target. Then wait for
            // the best-effort writes already sent to it: if any failed, the
            // copy is incomplete and the backfill starts over.
            self.required.borrow_mut().insert(k);
            while self.fill_inflight.borrow().get(&k).copied().unwrap_or(0) > 0 {
                hyperstor_reactor::yield_now().await;
            }
            let clean = !self.backfills.borrow().get(&k).copied().unwrap_or(true);
            if clean {
                let r = self
                    .client
                    .call_meta(&Msg::BackfillDone {
                        pool,
                        pg,
                        pg_epoch,
                        device: target,
                    })
                    .await;
                reported = matches!(r, Ok((Msg::BackfillOk { .. }, _)));
                if !reported {
                    crate::diag!("done {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target}: BackfillDone answered {r:?}");
                } else {
                    crate::diag!("ok {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target}: done");
                }
                let _ = self.client.refresh_map().await;
            }
        }
        if reported {
            self.backfill_retry.borrow_mut().remove(&k);
        } else {
            self.required.borrow_mut().remove(&k);
            let mut retry = self.backfill_retry.borrow_mut();
            let failures = retry.get(&k).map_or(0, |(n, _)| *n);
            retry.insert(
                k,
                (
                    failures + 1,
                    std::time::Instant::now() + backfill_retry_after(failures),
                ),
            );
        }
        #[cfg(hs_diag)]
        watched.set(true);
        // Allow a new attempt (or none, once the map says it's done).
        self.backfills.borrow_mut().remove(&k);
    }

    /// One attempt at a backfill, over `conn`, which the PG's writes to
    /// `target` take too meanwhile ([`Ordered`]).
    async fn backfill_once(
        &self,
        pool: u32,
        pg: u32,
        target: u32,
        pg_epoch: u64,
        conn: &Conn,
    ) -> bool {
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch,
            lease: 0,
        };
        // Ask the target what it holds, then send what differs: objects
        // whose digests don't match, and objects it has that this copy
        // doesn't (sent as deletes). Each read and its push happen with no
        // wait in between, after every queued commit is done: writes queued
        // earlier are in the copy, and writes queued later follow it on the
        // same connection. A key that changes after the comparison is
        // carried by the live writes backfill targets get anyway.
        let mut legacy = false;
        #[cfg(hs_diag)]
        let asked = std::time::Instant::now();
        let theirs = match conn
            .start_within(&Msg::Digests { to, deep: false }, &[], CALL_TIMEOUT)
            .await
        {
            Ok((Msg::DigestsOk, p)) => match decode_digests(&p) {
                Ok(v) => {
                    crate::diag!("digests {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg}: device {target} holds {} objects ({} bytes of digests, {:?})", v.len(), p.len(), asked.elapsed());
                    v
                }
                Err(_) => {
                    crate::diag!("decode {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg}: device {target}'s digests don't decode");
                    return false;
                }
            },
            // A node from before digests (a rolling upgrade, 15-operations.md
            // §18.4): reset its copy and send everything, as backfill did.
            Ok((
                Msg::Error {
                    code: Code::Invalid,
                    ..
                },
                _,
            )) => {
                self.drained().await;
                let reset = conn.start_within(
                    &Msg::Push {
                        to,
                        key: WireKey {
                            ns: 0,
                            name: Vec::new(),
                            version: 0,
                        },
                        crcs: Vec::new(),
                    },
                    &[],
                    CALL_TIMEOUT,
                );
                if !matches!(reset.await, Ok((Msg::PushOk, _))) {
                    return false;
                }
                legacy = true;
                Vec::new()
            }
            other => {
                crate::diag!("refused {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} (pg epoch {pg_epoch}, map {}): device {target} answered Digests with {:?}", to.map_epoch, other.as_ref().map(|(m, _)| m));
                let _ = other;
                return false;
            }
        };
        let theirs: HashMap<ObjKey, u64> = theirs
            .into_iter()
            .filter_map(|(k, d)| Some((engine_key(&to, &k).ok()?, d)))
            .collect();
        self.drained().await;
        #[cfg(hs_diag)]
        let listed = std::time::Instant::now();
        // Compared paced by time, as `local_digests` digests (I183, I519). A key that changes meanwhile is compared as its
        // batch finds it; live writes reach this target anyway.
        let ours = self
            .off_reactor(IndexPath::Walk, |sh| sh.list_pg(pool, pg))
            .await;
        let mut keys: BTreeSet<ObjKey> = self
            .off_reactor(IndexPath::Walk, |sh| {
                theirs
                    .keys()
                    .filter(|k| sh.stat(k).is_none())
                    .cloned()
                    .collect()
            })
            .await;
        let deletes = keys.len();
        let mut pacer = Pacer::new();
        for k in &ours {
            let d = self.digest(k).await;
            // This copy itself half replaced: a sound member's first.
            if d == Some(DAMAGED) && self.heal(to, k).await.is_err() {
                return false;
            }
            if d == Some(DAMAGED) || theirs.get(k).copied() != d {
                keys.insert(k.clone());
            }
            pacer.pace().await;
        }
        // And those whose digests agree, but the target's refers to content
        // this copy doesn't: no sweep marks that content (#827, D601).
        match self.strays_of(conn, to).await {
            Ok(strays) => {
                for k in strays {
                    if self.content_whole(&k).await {
                        keys.insert(k);
                    }
                }
            }
            Err(_) => return false,
        }
        // And those whose digests agree, but that hold blocks of zeros on
        // one side only: zeros written over a snapshot's block while the
        // target was away are a hole in its copy, which shows the
        // snapshot's data (#833, D602). The target may lead the PG once it
        // is backfilled, so one that can't be settled fails this attempt,
        // up to [`SETTLE_TRIES`]; then it is left to scrub, as the rest of
        // the PG needs the target. So is all of it while a member is from
        // before protocol 34, which settling can't ask.
        // Only copies of a replicated pool can be settled.
        let uneven = match self.map().pools.get(&pool).map(|p| p.kind) {
            Some(hyperstor_meta::PoolKind::Replicated) => self.uneven_with(conn, to).await,
            _ => Vec::new(),
        };
        for k in uneven.iter().filter(|k| !keys.contains(k)) {
            let Some(info) = self.map().pg(pool, pg).cloned() else {
                return false;
            };
            if info.epoch != pg_epoch {
                return false;
            }
            let mut members: Vec<u32> = info.acting.clone();
            members.push(target);
            members.retain(|d| *d != self.me);
            members.sort_unstable();
            members.dedup();
            if self.settle_zeros(to, k, &members, "backfill").await {
                continue;
            }
            let failures = self
                .backfill_retry
                .borrow()
                .get(&(pool, pg, target))
                .map_or(0, |(n, _)| *n);
            if failures < SETTLE_TRIES && !self.older_member(&members).await {
                return false;
            }
            eprintln!(
                "hyperstord: backfill: pool {pool} PG {pg}: copies of object {} still hold \
                 blocks of zeros where others have holes; left to scrub",
                object_text(k)
            );
        }
        crate::diag!("keys {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target}: {} objects differ (compared in {:?})", keys.len(), listed.elapsed());
        let sent = keys.len();
        let mut inflight = Vec::new();
        // The ends of objects sent in several parts: once those are answered.
        let mut ends: Vec<(Msg, Vec<u8>)> = Vec::new();
        let held = Held {
            st: self,
            target,
            bytes: Cell::new(0),
        };
        for key in keys {
            if self.map().pg(pool, pg).map(|p| p.epoch) != Some(pg_epoch) {
                crate::diag!("epoch {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target}: the PG changed (epoch {pg_epoch} gone) mid-copy");
                return false;
            }
            // Room on the connection first (I187): this backfill's own
            // pushes are answered when its window is full or the target's
            // budget is spent, then it waits for the other backfills'.
            if inflight.len() >= BACKFILL_WINDOW
                || (!inflight.is_empty() && self.backfill_bytes(target) >= BACKFILL_BUDGET)
            {
                for f in inflight.drain(..) {
                    let r = f.await;
                    if !matches!(r, Ok((Msg::PushOk, _))) {
                        crate::diag!("push {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target}: a push answered {:?}", r.as_ref().map(|(m, _)| m));
                        return false;
                    }
                }
                held.release();
                let ends = Parts {
                    parts: std::mem::take(&mut ends),
                    end: None,
                };
                if !push_all(conn, ends).await {
                    return false;
                }
            }
            while self.backfill_bytes(target) >= BACKFILL_BUDGET {
                sleep(Duration::from_millis(1)).await;
            }
            let refs = conn.version() >= hyperstor_proto::REFS_VERSION;
            let Some(parts) = self.push_parts(to, &key, legacy, refs).await else {
                return false;
            };
            // An object's parts in order on this connection, which the
            // target handles in order, sent before the next `.await`.
            ends.extend(parts.end);
            for (m, data) in parts.parts {
                held.add(data.len());
                inflight.push(conn.start_within(&m, &data, CALL_TIMEOUT));
            }
        }
        for f in inflight {
            let r = f.await;
            if !matches!(r, Ok((Msg::PushOk, _))) {
                crate::diag!("push {}.{} {}", pool, pg, target; "backfill of PG {pool}.{pg} to device {target}: a push answered {:?}", r.as_ref().map(|(m, _)| m));
                return false;
            }
        }
        let ends = Parts {
            parts: ends,
            end: None,
        };
        if !push_all(conn, ends).await {
            return false;
        }
        // One line per pass that changed the target's copy (#546): a
        // backfill may send millions of objects, too many to log each.
        if sent > 0 || legacy {
            eprintln!(
                "hyperstord: backfill: pool {pool} PG {pg} (PG epoch {pg_epoch}): sent device \
                 {target} {} object(s) whose copies differed and {deletes} delete(s){}",
                sent - deletes,
                if legacy {
                    " after resetting its copy (a node from before digests)"
                } else {
                    ""
                }
            );
        }
        true
    }

    /// `key`'s data for a push or a fetch, read on the ring with
    /// recovery's share of reads (I257), so that the reactor serves
    /// clients and pings meanwhile. It returns with every write queued
    /// before the call committed, none to `key` queued since its data was
    /// planned, and no commit in flight: the caller takes the rest of the
    /// object from the shard and sends it before its next `.await`, so
    /// that writes queued later follow it on the connection. A write to
    /// `key` queued while the read waited plans it again; after
    /// [`PUSH_READ_TRIES`], the key is held as a repair holds it (writes
    /// to it are refused and retried, operation lists wait) for one more
    /// read on the ring (I285). None if a read fails its checksums or
    /// times out, or the key stays held by another.
    async fn read_for_push(&self, key: &ObjKey, refs: bool) -> Option<PushRead> {
        for _ in 0..PUSH_READ_TRIES {
            let watch = Watch::new(&self.watched, key);
            let r = self.push_read(key, refs).await;
            if watch.written() {
                metrics::ShardMetrics::add(&self.metrics.push_rereads, 1);
                continue;
            }
            return r;
        }
        // Released when this returns: the caller sends before its next
        // `.await`, so no write to the key comes between.
        let _held = self.hold_key(key).await?;
        metrics::ShardMetrics::add(&self.metrics.push_holds, 1);
        self.push_read(key, refs).await
    }

    /// One read of `key` for [`Self::read_for_push`], on the ring. Its
    /// blocks in content objects (dedup) come as references with `refs`
    /// (a member of [`hyperstor_proto::REFS_VERSION`]), so its copy refers
    /// to the same content; otherwise as data, read from the content
    /// objects, so an older member or a fetch gets every block it holds.
    async fn push_read(&self, key: &ObjKey, refs: bool) -> Option<PushRead> {
        self.drained().await;
        let mut held = None;
        let r = async {
            let (mut plan, buf) = self
                .device_read_planned(ReadKind::Background, &Spans::off(), |sh| {
                    let size = sh.stat(key).ok_or(EngineError::NotFound)?.size;
                    held = Some((size, sh.held_runs(key).ok_or(EngineError::NotFound)?));
                    sh.read_begin(key, 0, size.div_ceil(4096) * 4096)
                })
                .await?;
            let found = plan.take_references();
            let pool = plan.pool();
            Ok::<_, EngineError>((plan.finish(buf)?, found, pool))
        }
        .await;
        self.shard.idle().await;
        // Half replaced: not a copy to give anyone (D595).
        if self.half_replaced(key, IndexPath::Background) {
            return None;
        }
        match (r, held) {
            (Ok((buf, found, _)), Some((size, runs))) if refs || found.is_empty() => {
                let wire = found
                    .into_iter()
                    .map(|(lb, r)| WireRef {
                        at: lb as u32,
                        domain: r.domain,
                        content: r.content,
                        offset: r.offset,
                        crcs: r.crcs.to_vec(),
                    })
                    .collect();
                Some(PushRead::Held(size, cut_runs(&buf, size, runs), wire))
            }
            (Ok((mut buf, found, pool)), Some((size, mut runs))) => {
                // Every block the object holds, as data.
                self.fill_references(pool, 0, &found, &mut buf).await.ok()?;
                // A commit may have begun while that read went over the
                // network, and a replacement in parts with it: waited for
                // again, as the caller uses the shard before its next
                // `.await` (#827).
                self.shard.idle().await;
                if self.half_replaced(key, IndexPath::Background) {
                    return None;
                }
                runs.extend(found.iter().map(|(lb, r)| (*lb, r.crcs.len() as u64)));
                runs.sort_unstable();
                let mut merged: Vec<(u64, u64)> = Vec::with_capacity(runs.len());
                for (lb, n) in runs {
                    match merged.last_mut() {
                        Some((l, c)) if *l + *c == lb => *c += n,
                        _ => merged.push((lb, n)),
                    }
                }
                Some(PushRead::Held(
                    size,
                    cut_runs(&buf, size, merged),
                    Vec::new(),
                ))
            }
            (Err(EngineError::NotFound), None) => Some(PushRead::Absent),
            _ => None,
        }
    }

    /// Waits, at most [`REPL_TIMEOUT`], until every write this primary
    /// accepted for `pool`.`pg` has been answered, so its members have
    /// them all.
    async fn writes_answered(&self, pool: u32, pg: u32) {
        let t = std::time::Instant::now();
        while self
            .pg_inflight
            .borrow()
            .get(&(pool, pg))
            .is_some_and(|n| *n > 0)
            && t.elapsed() <= REPL_TIMEOUT
        {
            sleep(Duration::from_millis(1)).await;
        }
    }

    /// Waits, at most [`REPL_TIMEOUT`], until every best-effort write sent
    /// to backfill target `k` has been answered; whether they all were.
    async fn fills_answered(&self, k: (u32, u32, u32)) -> bool {
        let t = std::time::Instant::now();
        while self.fill_inflight.borrow().get(&k).is_some_and(|n| *n > 0) {
            if t.elapsed() > REPL_TIMEOUT {
                return false;
            }
            sleep(Duration::from_millis(1)).await;
        }
        true
    }

    /// Holds `key` against writes from this primary, as a repair does
    /// (`exec_locks`): once a list on it already deciding or a repair is
    /// done, or None after [`REPL_TIMEOUT`]. Released when dropped.
    async fn hold_key<'a>(&'a self, key: &ObjKey) -> Option<KeyHold<'a>> {
        let t = std::time::Instant::now();
        while self.exec_locks.borrow().contains(key) {
            if t.elapsed() > REPL_TIMEOUT {
                return None;
            }
            sleep(Duration::from_millis(1)).await;
        }
        self.exec_locks.borrow_mut().insert(key.clone());
        Some(KeyHold {
            locks: &self.exec_locks,
            key: key.clone(),
        })
    }

    /// The pushes of this node's copy of `key`, to send in order on one
    /// connection, before the next `.await`: a [`Msg::PushObject`], and
    /// for an object whose key–value table is larger than a part
    /// (`push_part_bytes`), the rest of the table as [`Msg::PushKv`]
    /// parts, so that no frame exceeds the limit. Its data is read as
    /// [`Self::read_for_push`] reads, the rest from the shard after.
    async fn push_parts(
        &self,
        to: Target,
        key: &ObjKey,
        legacy: bool,
        refs: bool,
    ) -> Option<Parts> {
        let whole = |push| Parts {
            parts: vec![push],
            end: None,
        };
        let read = self.read_for_push(key, refs && !legacy).await?;
        let PushRead::Held(size, (data, runs), wire) = read else {
            return self.push_from(to, key, legacy, read).map(whole);
        };
        if legacy {
            let read = PushRead::Held(size, (data, runs), wire);
            return self.push_from(to, key, legacy, read).map(whole);
        }
        let limit = self.push_part_bytes.get();
        let sh = self.look(IndexPath::Background);
        let mut attrs: Vec<(Vec<u8>, Vec<u8>)> = sh
            .attrs(key)
            .map(|a| a.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        // The table in parts of about `limit` bytes, read in batches.
        const BATCH: usize = 4096;
        let mut parts: Vec<Vec<(Vec<u8>, Vec<u8>)>> = vec![Vec::new()];
        let (mut bytes, mut start) = (0, Vec::new());
        loop {
            let batch = sh.kv_scan(key, &start, None, BATCH);
            let n = batch.len();
            if let Some((last, _)) = batch.last() {
                start = last.clone();
                start.push(0);
            }
            for (k, v) in batch {
                let b = hyperstor_proto::pair_bytes(&k, &v);
                if bytes + b > limit && parts.last().is_some_and(|p| !p.is_empty()) {
                    parts.push(Vec::new());
                    bytes = 0;
                }
                bytes += b;
                parts.last_mut().expect("a part").push((k, v));
            }
            if n < BATCH {
                break;
            }
        }
        // In several: marked from the first until all have landed (D595).
        let end = (parts.len() > 1).then(|| {
            let token = replacing_token();
            attrs.push((REPLACING.to_vec(), token.clone()));
            (
                Msg::ReplExec {
                    to,
                    seq: 0,
                    key: wire_key(key),
                },
                encode_ops(&replaced_ops(token)),
            )
        });
        let mut rest = parts.into_iter();
        let obj = WireObject {
            size,
            data,
            attrs,
            kv: rest.next().unwrap_or_default(),
            runs,
            refs: wire,
        };
        let mut out = vec![(
            Msg::PushObject {
                to,
                key: wire_key(key),
            },
            encode_object(&obj),
        )];
        out.extend(rest.map(|kv| {
            (
                Msg::PushKv {
                    to,
                    key: wire_key(key),
                },
                hyperstor_proto::encode_pairs(&kv),
            )
        }));
        Some(Parts { parts: out, end })
    }

    /// The push of this node's copy of `key` (a delete if it has none), in
    /// one frame: for [`Msg::Fetch`]'s answer; members get
    /// [`Self::push_parts`].
    /// Read it and send it with no wait in between, once every queued
    /// commit is done ([`Self::drained`]): writes queued later then follow
    /// the push on the same connection.
    async fn push_of(&self, to: Target, key: &ObjKey, legacy: bool) -> Option<(Msg, Vec<u8>)> {
        let read = self.read_for_push(key, false).await?;
        self.push_from(to, key, legacy, read)
    }

    /// [`Self::push_of`] once its data is read: the rest from the shard,
    /// with no `.await`.
    fn push_from(
        &self,
        to: Target,
        key: &ObjKey,
        legacy: bool,
        read: PushRead,
    ) -> Option<(Msg, Vec<u8>)> {
        let PushRead::Held(size, (data, runs), wire) = read else {
            // Absent: a delete, which every version understands.
            let m = Msg::Push {
                to,
                key: wire_key(key),
                crcs: Vec::new(),
            };
            return Some((m, Vec::new()));
        };
        let sh = self.look(IndexPath::Background);
        if legacy {
            // A node from before whole objects (a rolling upgrade): data
            // only, as before. It would fill holes with zeros, so an
            // object with holes waits until it is upgraded (issue #158).
            if runs.is_some() {
                return None;
            }
            let m = Msg::Push {
                to,
                key: wire_key(key),
                crcs: block_crcs(&data),
            };
            return Some((m, data));
        }
        let obj = WireObject {
            size,
            data,
            attrs: sh
                .attrs(key)
                .map(|a| a.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default(),
            kv: sh.kv_scan(key, b"", None, usize::MAX),
            runs,
            refs: wire,
        };
        let m = Msg::PushObject {
            to,
            key: wire_key(key),
        };
        Some((m, encode_object(&obj)))
    }

    /// Starts a scrubber for each pool in the map, and for pools added
    /// later. `every`: the test hook of `NodeConfig::scrub_interval`.
    async fn scrubbers(self: Rc<Self>, every: Duration) {
        loop {
            let pools: Vec<u32> = self.map().pools.keys().copied().collect();
            for pool in pools {
                if self.scrubbing.borrow_mut().insert(pool) {
                    spawn(self.clone().scrubber(pool, every));
                }
            }
            sleep(SCRUB_RECHECK).await;
        }
    }

    /// Scrubs every PG of `pool` this device is primary of, once per the
    /// pool's interval (09-replication.md §8.5; D224), spread evenly over
    /// it rather than back to back, unless scrubs run late: each is due by
    /// the clock ([`ScrubPace`]). The settings are read again before
    /// each PG, so a change applies from the next one. Only clean PGs are
    /// scrubbed: backfill already compares a filling member's copy. Ends
    /// when the pool leaves the map.
    ///
    /// A pass starts at the PG scrubbed longest ago, and a PG is scrubbed
    /// deep once its last deep scrub is `deep_every` intervals old, both
    /// from the map service's records (D227), so a restart neither leaves
    /// the last PGs unscrubbed nor scrubs everything deep. A map service
    /// from before them doesn't answer: then every `deep_every`th pass is
    /// deep, from PG 0, as before.
    async fn scrubber(self: Rc<Self>, pool: u32, every: Duration) {
        let settings = || self.map().pools.get(&pool).map(|p| p.scrub);
        let interval = |s: ScrubSettings| {
            if s.hours == 0 {
                Duration::ZERO
            } else if every.is_zero() {
                Duration::from_secs(s.hours as u64 * 3600)
            } else {
                every
            }
        };
        let mut pass = 0u64;
        let mut pace = ScrubPace::new(std::time::Instant::now());
        'passes: while let Some(s) = settings() {
            if interval(s).is_zero() {
                sleep(SCRUB_RECHECK).await;
                pace = ScrubPace::new(std::time::Instant::now());
                continue;
            }
            let pass_deep = pass.is_multiple_of(s.deep_every.max(1) as u64);
            pass += 1;
            let mut pgs: Vec<u32> = self
                .map()
                .pgs
                .keys()
                .filter(|k| k.0 == pool && self.scrubs(**k).is_some())
                .map(|k| k.1)
                .collect();
            if pgs.is_empty() {
                sleep(interval(s)).await;
                pace = ScrubPace::new(std::time::Instant::now());
                continue;
            }
            let ages = self.scrub_ages(pool).await;
            if let Some(a) = &ages {
                // Stable: PGs never scrubbed keep PG order.
                pgs.sort_by_key(|g| a.get(g).map_or(0, |x| x.0));
            }
            for pg in &pgs {
                let Some(s) = settings() else { break 'passes };
                let every = interval(s);
                if every.is_zero() {
                    continue 'passes;
                }
                let step = every / pgs.len() as u32;
                sleep(pace.wait(std::time::Instant::now(), step, every)).await;
                let deep = match &ages {
                    Some(a) => deep_due(
                        a.get(pg).map_or(0, |x| x.1),
                        unix_secs(),
                        every,
                        s.deep_every,
                    ),
                    None => pass_deep,
                };
                // The map may have changed while waiting.
                if let Some(info) = self.scrubs((pool, *pg)) {
                    self.scrub_pg(pool, *pg, &info, deep).await;
                }
            }
        }
        self.scrubbing.borrow_mut().remove(&pool);
    }

    /// Discards this device's freed blocks (D275): what the engine has
    /// ready after each checkpoint, at most [`DISCARD_BATCH`] at a time, on
    /// a thread of its own, so neither the reactor nor commits wait for a
    /// drive that discards slowly. The blocks stay out of the allocator
    /// until their discard ends. A device that takes no discards is told
    /// once and left alone. Once nothing freed before the last checkpoint
    /// waits, the superblock is written again and marked clean (D545), so
    /// a start after a stop or crash discards only what the log freed
    /// since.
    async fn discarder(self: Rc<Self>) {
        let (jobs, todo) = std::sync::mpsc::channel::<Vec<(u64, u64)>>();
        let (done_tx, mut done) = channel::<(Vec<(u64, u64)>, std::io::Result<()>)>();
        let dev = self.dev.clone();
        let block = hyperstor_engine::BLOCK as u64;
        let worker = std::thread::Builder::new()
            .name(format!("hs-discard-{}", self.me))
            .spawn(move || {
                for runs in todo {
                    let r = runs
                        .iter()
                        .try_for_each(|&(s, n)| dev.discard(s * block, n * block));
                    if done_tx.send((runs, r)).is_err() {
                        break;
                    }
                }
            });
        if worker.is_err() {
            self.shard.get_mut().await.set_discard(false);
            return;
        }
        let mut named: Option<std::time::Instant> = None;
        loop {
            let runs = self.shard.get_mut().await.take_discards(DISCARD_BATCH);
            if runs.is_empty() {
                let dup = named.is_none_or(|t| t.elapsed() >= DISCARD_SEAL_EVERY);
                let r = self.shard.get_mut().await.seal_discards(dup);
                match r {
                    Ok(hyperstor_engine::DiscardSeal::Named) => {
                        named = Some(std::time::Instant::now());
                    }
                    Ok(_) => {}
                    // The shard is failed: its next commit says so.
                    Err(e) => eprintln!(
                        "hyperstord: device {}: writing its superblock for discards failed: {e}",
                        self.me
                    ),
                }
                sleep(DISCARD_EVERY).await;
                continue;
            }
            if jobs.send(runs.clone()).is_err() {
                self.shard.get_mut().await.discards_done(&runs, false);
                return;
            }
            let Some((runs, r)) = done.recv().await else {
                return;
            };
            {
                let mut sh = self.shard.get_mut().await;
                sh.discards_done(&runs, r.is_ok());
                if r.as_ref().is_err_and(discards_unsupported) {
                    sh.set_discard(false);
                }
            }
            match r {
                // The rest after a breath: the device serves clients.
                Ok(()) => sleep(DISCARD_PAUSE).await,
                Err(e) if discards_unsupported(&e) => {
                    eprintln!(
                        "hyperstord: device {}: takes no discards ({e}); freed blocks are not \
                         discarded",
                        self.me
                    );
                    return;
                }
                Err(e) => {
                    eprintln!(
                        "hyperstord: device {}: a discard failed ({e}); trying again later",
                        self.me
                    );
                    sleep(DISCARD_RETRY).await;
                }
            }
        }
    }

    /// Reads this device's checkpoint pages, its index's pages, then its
    /// checkpoint directory, once per the shortest deep scrub period of
    /// the pools (D269, D452): one page at a time, spread over the period,
    /// so a pass costs about one read of the index. A damaged checkpoint
    /// page is rewritten at once by a checkpoint, so a restart never meets
    /// it; a damaged index page, or one that isn't the page its parent
    /// names, is written over from the cache where the cache holds it
    /// (D453), and otherwise fails the shard (D268). `every`: the test hook
    /// of `NodeConfig::scrub_interval`.
    async fn checkpoint_scrub(self: Rc<Self>, every: Duration) {
        let mut i = 0usize;
        // The index's pages in this pass, listed as it starts, and the
        // checkpoint pages before them, counted then, so a checkpoint
        // mid-pass doesn't move where the index's pages start.
        let mut index = 0usize;
        let mut pages = 0usize;
        loop {
            let Some(period) = checkpoint_scrub_period(&self.map(), every) else {
                sleep(SCRUB_RECHECK).await;
                continue;
            };
            if i == 0 {
                pages = self.shard.get().await.stats().checkpoint_pages as usize;
                let r = {
                    let mut sh = self.shard.get_mut().await;
                    let before = sh.index_reads();
                    let r = sh.index_scrub_start();
                    self.index_note(IndexPath::Background, before, sh.index_reads());
                    r
                };
                match r {
                    Ok(n) => index = n,
                    Err(e) => {
                        self.scrub_stopped(&e).await;
                        return;
                    }
                }
            }
            // The list grows as scrub reads leaves that name value chains.
            index = index.max(self.shard.get().await.index_scrub_list().len());
            sleep(period / ((pages + index) as u32).saturating_add(1)).await;
            let r = {
                let mut sh = self.shard.get_mut().await;
                let before = sh.index_reads();
                let r = if i < pages {
                    sh.scrub_checkpoint_page(i).map(|d| {
                        d.then(|| format!("checkpoint page {i} was damaged; rewrote it (D269)"))
                    })
                } else if i < pages + index {
                    let j = i - pages;
                    let pno = sh.index_scrub_list().get(j).map_or(0, |l| l.pno);
                    sh.scrub_index_page(j).map(|r| {
                        r.map(|r| match r {
                            hyperstor_engine::IndexRepair::Rewritten => format!(
                                "index page {pno} was damaged; rewrote it from the cache (D453)"
                            ),
                            hyperstor_engine::IndexRepair::Checkpointed => format!(
                                "index page {pno}, which only the last checkpoint named, was \
                                 damaged; a checkpoint made it unneeded (D453)"
                            ),
                        })
                    })
                } else {
                    sh.scrub_checkpoint_directory().map(|d| {
                        d.then(|| "checkpoint directory was damaged; rewrote it (D269)".to_string())
                    })
                };
                self.index_note(IndexPath::Background, before, sh.index_reads());
                r
            };
            match r {
                Ok(Some(what)) => eprintln!("hyperstord: device {}: {what}", self.me),
                Ok(None) => {}
                Err(e) => {
                    self.scrub_stopped(&e).await;
                    return;
                }
            }
            i = if i < pages + index { i + 1 } else { 0 };
        }
    }

    /// Checkpoint and index scrub stopped on `e`. Where it failed the shard
    /// (damage it couldn't repair, D268, D453), the device is marked
    /// failed, so its heartbeat reports it and its PGs' other copies
    /// rebuild its data now, not when a client's I/O meets it; otherwise
    /// (a full device) the shard's own calls report what they meet.
    async fn scrub_stopped(&self, e: &EngineError) {
        eprintln!(
            "hyperstord: device {}: checkpoint scrub stopped: {e}",
            self.me
        );
        if self.shard.get().await.is_failed() && !self.failed.get() {
            eprintln!("hyperstord: device {} failed: {e} ({e:?})", self.me);
            self.failed.set(true);
        }
    }

    /// Scrubs the PGs the map service asked for (`ScrubNow`; D229, D230),
    /// one at a time, the oldest asked first, outside the pass: a deep one
    /// reads at the pool's deep rate, and the pass goes on around them.
    async fn asked_scrubs(self: Rc<Self>) {
        loop {
            let next = self.scrub_asked.borrow_mut().pop_first();
            let Some((k, deep)) = next else {
                sleep(Duration::from_secs(1)).await;
                continue;
            };
            if let Some(info) = self.scrubs(k) {
                self.scrub_pg(k.0, k.1, &info, deep).await;
            }
            // A breath between PGs: a recovery may ask for hundreds.
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// When each of `pool`'s PGs was last scrubbed, light and deep, in Unix
    /// seconds (0: never), as the map service records them (D227); `None`
    /// if it doesn't answer, or is from before the records.
    async fn scrub_ages(&self, pool: u32) -> Option<HashMap<u32, (u64, u64)>> {
        match self.client.call_meta(&Msg::ScrubAges { pool }).await {
            Ok((Msg::ScrubAgesOk { pgs }, _)) => {
                Some(pgs.into_iter().map(|(g, l, d)| (g, (l, d))).collect())
            }
            _ => None,
        }
    }

    /// The PG's info if this device scrubs it now: its primary, clean,
    /// with more than one copy, and not a cache pool's.
    fn scrubs(&self, (pool, pg): (u32, u32)) -> Option<PgInfo> {
        let map = self.map();
        let i = map.pg(pool, pg)?;
        (i.primary() == Some(self.me)
            && i.acting == i.up
            && i.acting.len() > 1
            && map.pools.get(&pool).map(|p| p.kind) != Some(hyperstor_meta::PoolKind::Cache))
        .then(|| i.clone())
    }

    /// Every acting member's digests of a PG, this device's first; `None`
    /// if a member can't answer for this PG epoch.
    async fn member_digests(
        &self,
        pool: u32,
        pg: u32,
        info: &PgInfo,
        deep: bool,
    ) -> Option<Vec<HashMap<ObjKey, u64>>> {
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        // `None`: a member from before digests (a rolling upgrade), which
        // can't be compared and is taken to agree, as before digests.
        let mut theirs: Vec<Option<HashMap<ObjKey, u64>>> = Vec::new();
        for d in &info.acting {
            if *d == self.me {
                continue;
            }
            let conn = self.peer(self.addr_of(&map, *d)?).await.ok()?;
            // A deep scrub reads every block: it may take minutes, and
            // keepalive catches a peer that's gone. A light one answers
            // from the index.
            let asked = if deep {
                conn.call(&Msg::Digests { to, deep }, &[]).await
            } else {
                conn.call_within(&Msg::Digests { to, deep }, &[], CALL_TIMEOUT)
                    .await
            };
            match asked {
                Ok((Msg::DigestsOk, p)) => theirs.push(Some(
                    decode_digests(&p)
                        .ok()?
                        .into_iter()
                        .filter_map(|(k, d)| Some((engine_key(&to, &k).ok()?, d)))
                        .collect(),
                )),
                Ok((
                    Msg::Error {
                        code: Code::Invalid,
                        ..
                    },
                    _,
                )) => theirs.push(None),
                _ => return None,
            }
        }
        if deep {
            self.verify_pg(pool, pg).await;
        }
        self.drained().await;
        let mine: HashMap<ObjKey, u64> = self.local_digests(pool, pg).await.into_iter().collect();
        // What a split moved meanwhile isn't missing (#849).
        self.unsplit(&to).ok()?;
        let mut out = vec![mine.clone()];
        out.extend(
            theirs
                .into_iter()
                .map(|t| t.unwrap_or_else(|| mine.clone())),
        );
        Some(out)
    }

    /// Every acting member's [`Self::holds`] of a PG, this device's first;
    /// why not if a member can't answer, or is from before `Holds`: the
    /// check is skipped until every member has it.
    async fn member_holds(
        &self,
        pool: u32,
        pg: u32,
        info: &PgInfo,
    ) -> Result<Vec<HashMap<ObjKey, HeldBlocks>>, String> {
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        let mut theirs = Vec::new();
        for d in &info.acting {
            if *d == self.me {
                continue;
            }
            let addr = self
                .addr_of(&map, *d)
                .ok_or_else(|| format!("device {d} has no address in the map"))?;
            let conn = self
                .peer(addr)
                .await
                .map_err(|e| format!("device {d} can't be reached: {e}"))?;
            // Before then, its answer leaves out blocks held as references
            // (dedup), and it can't be asked for its copy either.
            if conn.version() < hyperstor_proto::REFERRING_VERSION {
                return Err(format!("device {d}'s node must be upgraded first"));
            }
            match conn
                .call_within(&Msg::Holds { to }, &[], CALL_TIMEOUT)
                .await
            {
                Ok((Msg::HoldsOk, p)) => theirs.push(
                    decode_holds(&p)
                        .map_err(|e| format!("device {d}'s answer is malformed: {e}"))?
                        .into_iter()
                        .filter_map(|(k, h)| Some((engine_key(&to, &k).ok()?, h)))
                        .collect::<HashMap<_, _>>(),
                ),
                // Refused: its reason (no map lease while the map
                // service has no leader, a map change), not a guess.
                Ok((Msg::Error { code, detail, .. }, _)) => {
                    return Err(format!("device {d} refused: {code:?}: {detail}"));
                }
                Ok((m, _)) => {
                    return Err(format!(
                        "device {d} answered kind {}, not HoldsOk",
                        m.kind()
                    ));
                }
                Err(e) => return Err(format!("device {d} didn't answer: {e}")),
            }
        }
        self.drained().await;
        let mine = self.local_holds(pool, pg).await.into_iter().collect();
        if self.unsplit(&to).is_err() {
            return Err("the PG began to split".into());
        }
        let mut out = vec![mine];
        out.extend(theirs);
        Ok(out)
    }

    /// Light scrub of one PG: compares every member's digests. Keys that
    /// differ are checked again after a pause, since a write in flight can
    /// make copies differ for a moment. A difference that persists is
    /// repaired from this copy when a majority of the copies agree with
    /// it, and otherwise reported, not guessed at.
    async fn scrub_pg(&self, pool: u32, pg: u32, info: &PgInfo, deep: bool) {
        // Once at a time: the pass and the asked-for scrubs both get here.
        if !self.scrubbing_pgs.borrow_mut().insert((pool, pg)) {
            return;
        }
        self.scrub_pg_once(pool, pg, info, deep).await;
        self.scrubbing_pgs.borrow_mut().remove(&(pool, pg));
    }

    async fn scrub_pg_once(&self, pool: u32, pg: u32, info: &PgInfo, deep: bool) {
        let began = std::time::Instant::now();
        let mut d = ScrubDetail {
            started: unix_secs(),
            deep,
            ..Default::default()
        };
        let Some(first) = self.member_digests(pool, pg, info, deep).await else {
            return;
        };
        let differing = |t: &[HashMap<ObjKey, u64>], keys: &mut dyn Iterator<Item = ObjKey>| {
            keys.filter(|k| verdict(&row(t, k)) != Verdict::Agree)
                .collect::<BTreeSet<ObjKey>>()
        };
        let all: BTreeSet<ObjKey> = first.iter().flat_map(|m| m.keys().cloned()).collect();
        metrics::ShardMetrics::add(&self.metrics.scrub_objects, all.len() as u64);
        d.compared = all.len() as u32;
        let suspects = differing(&first, &mut all.iter().cloned());
        let agreeing: BTreeSet<ObjKey> = all.difference(&suspects).cloned().collect();
        let holes = self.scrub_holes(pool, pg, info, &agreeing).await;
        d.holes = holes.found;
        d.holes_repaired = holes.repaired;
        d.holes_skipped = holes.skipped;
        if suspects.is_empty() {
            self.report_scrub(pool, pg, holes.undecided, d, began).await;
            return;
        }
        sleep(Duration::from_millis(200)).await;
        if self.map().pg(pool, pg).map(|p| p.epoch) != Some(info.epoch) {
            return;
        }
        // The second look at copies that still have the same writes
        // (I506): each member's digests are taken at a moment of its own,
        // so an object being written can differ between them though
        // nothing is wrong. The suspects are held against writes, as a
        // repair holds one, and the PG's writes in flight are let finish,
        // so every member has the same writes of them; released before any
        // repair, which holds its object itself.
        let mut holds = Vec::new();
        for k in suspects.iter().take(SCRUB_HOLD_MAX) {
            if let Some(h) = self.hold_key(k).await {
                holds.push(h);
            }
        }
        self.writes_answered(pool, pg).await;
        // Damage found by a deep read stays marked, so a light look will do.
        let second = self.member_digests(pool, pg, info, false).await;
        drop(holds);
        let Some(second) = second else {
            return;
        };
        let bad = differing(&second, &mut suspects.into_iter());
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        let others: Vec<u32> = info
            .acting
            .iter()
            .copied()
            .filter(|d| *d != self.me)
            .collect();
        let mut unresolved = holes.undecided;
        for key in bad {
            metrics::ShardMetrics::add(&self.metrics.scrub_inconsistent, 1);
            d.inconsistent += 1;
            let v = match scrub_verdict(&second, &key) {
                // Pull the majority's copy first; then it is this copy.
                Verdict::Pull { from, fix } => {
                    if self
                        .repair_own(to, &key, others[from - 1], "scrub: majority")
                        .await
                    {
                        Verdict::Repair(fix)
                    } else {
                        Verdict::Unresolved
                    }
                }
                v => v,
            };
            match v {
                Verdict::Agree | Verdict::Pull { .. } => {}
                Verdict::Repair(members) => {
                    let devices: Vec<u32> = members.iter().map(|m| others[m - 1]).collect();
                    if self.push_to(to, &key, &devices, "scrub: majority").await {
                        metrics::ShardMetrics::add(&self.metrics.scrub_repaired, 1);
                        d.repaired += 1;
                    }
                }
                Verdict::Unresolved => {
                    unresolved += 1;
                    metrics::ShardMetrics::add(&self.metrics.scrub_unresolved, 1);
                    let copies: Vec<String> = second
                        .iter()
                        .enumerate()
                        .map(|(i, m)| {
                            let device = if i == 0 { self.me } else { others[i - 1] };
                            match m.get(&key) {
                                None => format!("device {device}: missing"),
                                Some(&DAMAGED) => format!("device {device}: damaged"),
                                Some(d) => format!("device {device}: digest {d:016x}"),
                            }
                        })
                        .collect();
                    eprintln!(
                        "hyperstord: scrub: pool {pool} PG {pg}: copies of object {} disagree \
                         and no majority decides; left as is (namespace {:?}, version {}{}; {})",
                        hex(&key.name),
                        key.ns,
                        key.version,
                        chunk_of(&key),
                        copies.join(", ")
                    );
                }
            }
        }
        self.report_scrub(pool, pg, unresolved, d, began).await;
    }

    /// Pushes this device's copy of `key` to each of `devices`; whether
    /// every push landed. Each is logged with `why` (#546).
    ///
    /// Not pushed at all if content this copy refers to is gone: another's
    /// may be the last that can be read, and the digests don't show it
    /// (#827, D601).
    async fn push_to(&self, to: Target, key: &ObjKey, devices: &[u32], why: &str) -> bool {
        if devices.is_empty() {
            return true;
        }
        if !self.content_whole(key).await {
            eprintln!(
                "hyperstord: {why}: pool {} PG {}: this primary's copy of object {} replaces no \
                 other: content it refers to is gone, or can't be asked for now",
                to.pool,
                to.pg,
                object_text(key)
            );
            return false;
        }
        let mut ok = true;
        for d in devices {
            // Held until the push has landed: writes to the device go over
            // the same connection, after it.
            let Some(order) = self.order(to.pool, to.pg, *d).await else {
                ok = false;
                continue;
            };
            let conn = &order.conn;
            let refs = conn.version() >= hyperstor_proto::REFS_VERSION;
            let Some(parts) = self.push_parts(to, key, false, refs).await else {
                ok = false;
                continue;
            };
            if self.unsplit(&to).is_err() {
                return false;
            }
            let landed = push_all(conn, parts).await;
            eprintln!(
                "hyperstord: {why}: pool {} PG {}: {} device {d}'s copy of object {} with this primary's",
                to.pool,
                to.pg,
                if landed {
                    "replaced"
                } else {
                    "failed to replace"
                },
                object_text(key)
            );
            ok &= landed;
        }
        ok
    }

    /// Makes the copies of `key` here and on `members`, whose digests
    /// agree, hold the same blocks of zeros (#833, D602). A digest counts a
    /// block of zeros as a hole, but a volume's version reads through a
    /// hole. Each block that some copies hold as zeros and others don't
    /// becomes zeros in every copy where another
    /// version or branch of the chunk holds it, as the hole would show that
    /// one's older data; else a hole in every copy, which reads the same.
    /// So no zeros a guest wrote are lost, however many copies missed them.
    ///
    /// This copy is changed, with the key held against writes, and then
    /// replaces each member's that differs. One whose content is gone is
    /// first replaced by a member's that can be read, and a member's copy
    /// that can't be read decides nothing. Whether every copy is now the
    /// same; false changes no copy but this one.
    async fn settle_zeros(&self, to: Target, key: &ObjKey, members: &[u32], why: &str) -> bool {
        if self.map().pools.get(&to.pool).map(|p| p.kind)
            != Some(hyperstor_meta::PoolKind::Replicated)
        {
            return false;
        }
        let mut conns = Vec::new();
        for d in members {
            let Some(addr) = self.addr_of(&self.map(), *d) else {
                return false;
            };
            match self.peer(addr).await {
                // An older node can crash when asked for a copy with
                // references while it commits (I684).
                Ok(c) if c.version() >= hyperstor_proto::REFERRING_VERSION => conns.push((*d, c)),
                _ => return false,
            }
        }
        if !self.content_whole(key).await {
            let mut healed = false;
            for d in members {
                if self.repair_own(to, key, *d, why).await {
                    healed = true;
                    break;
                }
            }
            if !healed {
                return false;
            }
        }
        let Some(held) = self.hold_key(key).await else {
            return false;
        };
        // Every write accepted before is in every copy, and none comes
        // while the key is held.
        self.writes_answered(to.pool, to.pg).await;
        if self
            .pg_inflight
            .borrow()
            .get(&(to.pool, to.pg))
            .is_some_and(|n| *n > 0)
        {
            return false;
        }
        self.drained().await;
        let mine = match self.push_of(to, key, false).await {
            Some((Msg::PushObject { .. }, p)) => match decode_object(&p) {
                Ok(o) => o,
                Err(_) => return false,
            },
            _ => return false,
        };
        let size = mine.size;
        let mine = held_zeros(&mine);
        let mut theirs: Vec<(u32, Option<BTreeMap<u64, bool>>)> = Vec::new();
        for (d, conn) in &conns {
            let m = Msg::FetchPart {
                to,
                key: wire_key(key),
                first: true,
                kv_from: Vec::new(),
            };
            match conn.call_within(&m, &[], CALL_TIMEOUT).await {
                Ok((Msg::FetchPartOk { found: true, .. }, p)) => match decode_object(&p) {
                    Ok(o) => theirs.push((*d, Some(held_zeros(&o)))),
                    Err(_) => return false,
                },
                // It can't be read: replaced, and asked nothing.
                Ok((
                    Msg::Error {
                        code: Code::Checksum,
                        ..
                    },
                    _,
                )) => theirs.push((*d, None)),
                _ => return false,
            }
        }
        let sound: Vec<&BTreeMap<u64, bool>> =
            theirs.iter().filter_map(|(_, h)| h.as_ref()).collect();
        let Some(uneven) = uneven_zeros(&mine, &sound) else {
            // They differ in more than zeros: a write since, or scrub's.
            return false;
        };
        // Blocks that show through a hole: another version's or branch's
        // of the volume chunk. What lies under any other object isn't known
        // here, so its zeros stay, which read right whatever it is.
        let under: BTreeSet<u64> = if key.ns == Namespace::Vol && key.name.len() >= CHUNK_NAME_LEN {
            match (uneven.first(), uneven.last()) {
                (Some(a), Some(b)) => {
                    let (a, n) = (*a, *b - *a + 1);
                    self.off_reactor(IndexPath::Background, |sh| {
                        sh.held_elsewhere(key, CHUNK_NAME_LEN, a, n)
                    })
                    .await
                    .into_iter()
                    .flat_map(|(lb, n)| lb..lb + n)
                    .collect()
                }
                _ => BTreeSet::new(),
            }
        } else {
            uneven.clone()
        };
        let mut want = mine.clone();
        let mut ops = Vec::new();
        for lb in &uneven {
            match (under.contains(lb), mine.contains_key(lb)) {
                (true, false) => {
                    want.insert(*lb, true);
                    ops.push(Op::Write {
                        off: lb * 4096,
                        data: vec![0; 4096].into(),
                        crcs: None,
                    });
                }
                (false, true) => {
                    want.remove(lb);
                    ops.push(Op::Zero {
                        off: lb * 4096,
                        len: 4096,
                    });
                }
                _ => {}
            }
        }
        if !ops.is_empty() {
            // The size stays as it was, should it end within a block.
            ops.push(Op::Truncate(size));
            self.shard.idle().await;
            let done = self.enqueue(OpList {
                key: key.clone(),
                ops,
            });
            if done.await.is_err() {
                return false;
            }
        }
        drop(held);
        let push: Vec<u32> = theirs
            .iter()
            .filter(|(_, h)| h.as_ref() != Some(&want))
            .map(|(d, _)| *d)
            .collect();
        eprintln!(
            "hyperstord: {why}: pool {} PG {}: object {}: of {} block(s) of zeros some copies \
             lacked, {} hide another version's and are in every copy, {} are holes; replacing \
             the copies on {push:?}",
            to.pool,
            to.pg,
            object_text(key),
            uneven.len(),
            uneven.iter().filter(|lb| under.contains(lb)).count(),
            uneven.iter().filter(|lb| !under.contains(lb)).count(),
        );
        self.push_to(to, key, &push, why).await
    }

    /// Whether any of `members` runs a build from before protocol 34.
    async fn older_member(&self, members: &[u32]) -> bool {
        let map = self.map();
        for d in members {
            if let Some(addr) = self.addr_of(&map, *d)
                && let Ok(c) = self.peer(addr).await
                && c.version() < hyperstor_proto::REFERRING_VERSION
            {
                return true;
            }
        }
        false
    }

    /// The objects of a PG that `conn`'s device, a backfill's target, and
    /// this one hold different blocks of ([`Msg::Holds`]); of those whose
    /// digests agree, one holds zeros where the other has a hole (#833).
    /// None are named if it can't say: scrub looks later.
    async fn uneven_with(&self, conn: &Conn, to: Target) -> Vec<ObjKey> {
        if conn.version() < hyperstor_proto::REFERRING_VERSION {
            return Vec::new();
        }
        let theirs: HashMap<ObjKey, HeldBlocks> = match conn
            .call_within(&Msg::Holds { to }, &[], CALL_TIMEOUT)
            .await
        {
            Ok((Msg::HoldsOk, p)) => match decode_holds(&p) {
                Ok(v) => v
                    .into_iter()
                    .filter_map(|(k, h)| Some((engine_key(&to, &k).ok()?, h)))
                    .collect(),
                Err(_) => return Vec::new(),
            },
            _ => return Vec::new(),
        };
        self.drained().await;
        self.local_holds(to.pool, to.pg)
            .await
            .into_iter()
            .filter(|(k, h)| theirs.get(k).is_some_and(|t| t.digest != h.digest))
            .map(|(k, _)| k)
            .collect()
    }

    /// Scrub's check of holes (D223), on the objects whose copies' digests
    /// agree: they hold the same data, but a copy may hold blocks of zeros
    /// where another has holes, which a volume's version reads through to
    /// its older versions and its parent (issue #158). A node was away
    /// while the others dropped the zeros (I658), or while they wrote them
    /// over a block another version holds (#833). Evened out block by
    /// block, whichever copies hold them ([`Self::settle_zeros`], D602).
    /// Checked again after a pause, as [`Self::scrub_pg`] does. Reported,
    /// and repaired only with the pool's hole repair (D225).
    async fn scrub_holes(
        &self,
        pool: u32,
        pg: u32,
        info: &PgInfo,
        agreeing: &BTreeSet<ObjKey>,
    ) -> HoleCheck {
        let differing = |h: &[HashMap<ObjKey, HeldBlocks>],
                         keys: &mut dyn Iterator<Item = &ObjKey>| {
            keys.filter(|k| {
                let row: Option<Vec<&HeldBlocks>> = h.iter().map(|m| m.get(*k)).collect();
                row.is_some_and(|r| r.iter().any(|x| x.digest != r[0].digest))
            })
            .cloned()
            .collect::<BTreeSet<ObjKey>>()
        };
        // A skipped check is logged, so a pass that found nothing can be
        // told from one that didn't look.
        let skip = |why: &str| {
            metrics::ShardMetrics::add(&self.metrics.scrub_holes_unchecked, 1);
            eprintln!("hyperstord: scrub: pool {pool} PG {pg}: holes not checked: {why}");
            HoleCheck {
                skipped: why.to_string(),
                ..Default::default()
            }
        };
        let first = match self.member_holds(pool, pg, info).await {
            Ok(h) => h,
            Err(e) => return skip(&e),
        };
        let suspects = differing(&first, &mut agreeing.iter());
        let mut out = HoleCheck::default();
        if suspects.is_empty() {
            return out;
        }
        sleep(Duration::from_millis(200)).await;
        if self.map().pg(pool, pg).map(|p| p.epoch) != Some(info.epoch) {
            return skip("the PG changed while checking");
        }
        let Some(digests) = self.member_digests(pool, pg, info, false).await else {
            return skip("a member didn't answer for digests on the second look");
        };
        let second = match self.member_holds(pool, pg, info).await {
            Ok(h) => h,
            Err(e) => return skip(&e),
        };
        let still: BTreeSet<ObjKey> = suspects
            .into_iter()
            .filter(|k| verdict(&row(&digests, k)) == Verdict::Agree)
            .collect();
        let bad = differing(&second, &mut still.iter());
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        let others: Vec<u32> = info
            .acting
            .iter()
            .copied()
            .filter(|d| *d != self.me)
            .collect();
        let repair = self
            .map()
            .pools
            .get(&pool)
            .is_none_or(|p| p.scrub.hole_repair);
        for key in bad {
            metrics::ShardMetrics::add(&self.metrics.scrub_holes, 1);
            out.found += 1;
            let held: Vec<HeldBlocks> = second.iter().map(|m| m[&key]).collect();
            let blocks: Vec<(u32, u64)> = std::iter::once(&self.me)
                .chain(&others)
                .copied()
                .zip(held.iter().map(|h| h.blocks))
                .collect();
            eprintln!(
                "hyperstord: scrub: pool {pool} PG {pg}: copies of object {} version {} \
                 hold blocks of zeros where others have holes (device, blocks held: \
                 {blocks:?}); {}",
                hex(&key.name),
                key.version,
                if repair {
                    "evening them out"
                } else {
                    "report only (the pool's hole repair is off)"
                }
            );
            if !repair {
                continue;
            }
            if self
                .settle_zeros(to, &key, &others, "scrub: hole repair")
                .await
            {
                metrics::ShardMetrics::add(&self.metrics.scrub_holes_repaired, 1);
                out.repaired += 1;
            } else {
                // Not settled now (a member away or older, a copy written
                // meanwhile): the next scrub tries again.
                metrics::ShardMetrics::add(&self.metrics.scrub_unresolved, 1);
                out.undecided += 1;
            }
        }
        out
    }

    /// Tells the map service what a scrub of a PG found (28-scrub.md
    /// §31.4, D227): how many objects it left unresolved, for health, and
    /// the rest in the payload, kept with the PG. Objects of the PG this
    /// copy still holds damaged count as damaged: no good copy replaced
    /// them.
    async fn report_scrub(
        &self,
        pool: u32,
        pg: u32,
        unresolved: u32,
        mut d: ScrubDetail,
        began: std::time::Instant,
    ) {
        d.took_ms = began.elapsed().as_millis().min(u32::MAX as u128) as u32;
        d.damaged = self
            .damaged
            .borrow()
            .iter()
            .filter(|k| k.pool == pool && k.pg == pg)
            .count() as u32;
        let r = self
            .client
            .call_meta_with(
                &Msg::ScrubReport {
                    pool,
                    pg,
                    unresolved,
                },
                &hyperstor_proto::encode_scrub_detail(&d),
            )
            .await;
        if matches!(r, Ok((Msg::Noted { .. }, _))) {
            let mut inc = self.inconsistent.borrow_mut();
            if unresolved == 0 {
                inc.remove(&(pool, pg));
            } else {
                inc.insert((pool, pg), unresolved);
            }
        }
    }

    /// Replaces this primary's copy of `key` with member `from`'s (a
    /// copy that failed its checksums, or that scrub's majority outvoted;
    /// 09-replication.md §8.2, §8.5). Holds the key, so no write or operation
    /// list reaches it meanwhile, and first waits until every write
    /// accepted for the PG has been answered, so `from` has them all.
    /// Whether it was replaced.
    ///
    /// Where this copy is bad because content it refers to is gone, only a
    /// member of protocol 34 is asked: an older one can crash when asked
    /// for a copy with references while it commits (I684), and a sweep or
    /// scrub heals this copy once it is upgraded. For any other damage
    /// every member is, as before.
    async fn repair_own(&self, to: Target, key: &ObjKey, from: u32, why: &str) -> bool {
        // An EC member holds another shard, not a copy.
        if self.map().pools.get(&to.pool).map(|p| p.kind)
            != Some(hyperstor_meta::PoolKind::Replicated)
        {
            return false;
        }
        let old = match self.map().device_addr(from) {
            Some(a) => self
                .peer(a)
                .await
                .is_ok_and(|c| c.version() < hyperstor_proto::REFERRING_VERSION),
            None => false,
        };
        if old && !self.content_whole(key).await {
            eprintln!(
                "hyperstord: {why}: pool {} PG {}: this primary's copy of object {} is not \
                 replaced with device {from}'s, whose node must be upgraded first",
                to.pool,
                to.pg,
                object_text(key)
            );
            return false;
        }
        let t = std::time::Instant::now();
        while self.exec_locks.borrow().contains(key) {
            if t.elapsed() > REPL_TIMEOUT {
                return false;
            }
            sleep(Duration::from_millis(1)).await;
        }
        self.exec_locks.borrow_mut().insert(key.clone());
        let r = self.fetch_into(to, key, from).await;
        self.exec_locks.borrow_mut().remove(key);
        // Logged either way (#546): a copy replaced, or one that should
        // have been and wasn't.
        eprintln!(
            "hyperstord: {}: pool {} PG {}: {} this primary's copy of object {} with device {from}'s",
            why,
            to.pool,
            to.pg,
            if r { "replaced" } else { "failed to replace" },
            object_text(key)
        );
        r
    }

    async fn fetch_into(&self, to: Target, key: &ObjKey, from: u32) -> bool {
        let t = std::time::Instant::now();
        while self
            .pg_inflight
            .borrow()
            .get(&(to.pool, to.pg))
            .is_some_and(|n| *n > 0)
        {
            if t.elapsed() > REPL_TIMEOUT {
                return false;
            }
            sleep(Duration::from_millis(1)).await;
        }
        self.drained().await;
        let Some(addr) = self.map().device_addr(from) else {
            return false;
        };
        let Ok(conn) = self.peer(addr).await else {
            return false;
        };
        // In parts (I182); a member from before parts answers that it
        // doesn't know the request, and gets a whole-object Fetch.
        let part = |first: bool, kv_from: Vec<u8>| {
            let (conn, m) = (
                &conn,
                Msg::FetchPart {
                    to,
                    key: wire_key(key),
                    first,
                    kv_from,
                },
            );
            async move { conn.call_within(&m, &[], CALL_TIMEOUT).await }
        };
        match part(true, Vec::new()).await {
            Ok((
                Msg::Error {
                    code: Code::Invalid,
                    ..
                },
                _,
            )) => {}
            Ok((Msg::FetchPartOk { found: false, .. }, _)) => {
                return self
                    .apply_fetched(
                        key,
                        vec![OpList {
                            key: key.clone(),
                            ops: vec![Op::Delete],
                        }],
                        None,
                    )
                    .await;
            }
            Ok((Msg::FetchPartOk { found: true, next }, payload)) => {
                let Ok(obj) = decode_object(&payload) else {
                    return false;
                };
                self.shard.idle().await;
                let token = next.is_some().then(replacing_token);
                let (lists, token) = self.object_lists(key, obj, token);
                let mut done: Vec<_> = lists.into_iter().map(|l| self.enqueue(l)).collect();
                let mut next = next;
                let mut ok = true;
                while let Some(from) = next.take() {
                    match part(false, from).await {
                        Ok((
                            Msg::FetchPartOk {
                                found: true,
                                next: n,
                            },
                            payload,
                        )) => {
                            let Ok(kv) = hyperstor_proto::decode_pairs(&payload) else {
                                ok = false;
                                break;
                            };
                            self.shard.idle().await;
                            done.extend(
                                self.kv_lists(key, kv).into_iter().map(|l| self.enqueue(l)),
                            );
                            next = n;
                        }
                        _ => {
                            ok = false;
                            break;
                        }
                    }
                }
                for d in done {
                    ok &= d.await.is_ok();
                }
                if let Some(token) = token.filter(|_| ok) {
                    ok = self.replaced(key, &token).await;
                }
                if ok {
                    self.damaged.borrow_mut().remove(key);
                } else {
                    // Half replaced: reads go to repair, not to this copy.
                    self.damaged.borrow_mut().insert(key.clone());
                }
                return ok;
            }
            _ => return false,
        }
        let (lists, token) = match conn
            .call_within(
                &Msg::Fetch {
                    to,
                    key: wire_key(key),
                },
                &[],
                CALL_TIMEOUT,
            )
            .await
        {
            Ok((Msg::FetchOk { found: true }, payload)) => match decode_object(&payload) {
                Ok(obj) => {
                    self.shard.idle().await;
                    self.object_lists(key, obj, None)
                }
                Err(_) => return false,
            },
            Ok((Msg::FetchOk { found: false }, _)) => (
                vec![OpList {
                    key: key.clone(),
                    ops: vec![Op::Delete],
                }],
                None,
            ),
            _ => return false,
        };
        self.apply_fetched(key, lists, token).await
    }

    /// Applies a fetched copy's lists, ending replacement `token` if they
    /// are one's; the key is no longer damaged once they all are.
    async fn apply_fetched(
        &self,
        key: &ObjKey,
        lists: Vec<OpList>,
        token: Option<Vec<u8>>,
    ) -> bool {
        let done: Vec<_> = lists.into_iter().map(|l| self.enqueue(l)).collect();
        let mut ok = true;
        for d in done {
            ok &= d.await.is_ok();
        }
        if let Some(token) = token.filter(|_| ok) {
            ok = self.replaced(key, &token).await;
        }
        if ok {
            self.damaged.borrow_mut().remove(key);
        }
        ok
    }

    /// A member's answer to [`Msg::Fetch`]: its copy, once every write
    /// queued before the request is applied.
    async fn fetch(&self, to: Target, key: WireKey) -> (Msg, Vec<u8>) {
        if let Err(m) = self.check(&to, false).await {
            return (m, Vec::new());
        }
        let Ok(okey) = engine_key(&to, &key) else {
            return (err(Code::Invalid, &self.map(), "bad namespace"), Vec::new());
        };
        self.drained().await;
        if self.damaged.borrow().contains(&okey) {
            return (
                err(Code::Checksum, &self.map(), "this copy is damaged too"),
                Vec::new(),
            );
        }
        let copy = self.push_of(to, &okey, false).await;
        if let Err(m) = self.unsplit(&to) {
            return (m, Vec::new());
        }
        match copy {
            Some((Msg::Push { .. }, _)) => (Msg::FetchOk { found: false }, Vec::new()),
            Some((_, payload)) => (Msg::FetchOk { found: true }, payload),
            None => (
                err(
                    Code::Checksum,
                    &self.map(),
                    "this copy fails its checksums too",
                ),
                Vec::new(),
            ),
        }
    }

    /// A member's answer to [`Msg::FetchPart`]: a part of its copy, about
    /// `push_part_bytes` of key–value table each (I182). The primary
    /// fetching holds the key's exec lock, so no write changes the copy
    /// between parts.
    async fn fetch_part(
        &self,
        to: Target,
        key: WireKey,
        first: bool,
        kv_from: Vec<u8>,
    ) -> (Msg, Vec<u8>) {
        let answer = self.fetch_part_held(to, key, first, kv_from).await;
        if let Err(m) = self.unsplit(&to) {
            return (m, Vec::new());
        }
        answer
    }

    /// [`Self::fetch_part`], not looking whether the PG split meanwhile.
    async fn fetch_part_held(
        &self,
        to: Target,
        key: WireKey,
        first: bool,
        kv_from: Vec<u8>,
    ) -> (Msg, Vec<u8>) {
        if let Err(m) = self.check(&to, false).await {
            return (m, Vec::new());
        }
        let Ok(okey) = engine_key(&to, &key) else {
            return (err(Code::Invalid, &self.map(), "bad namespace"), Vec::new());
        };
        self.drained().await;
        if self.damaged.borrow().contains(&okey) {
            return (
                err(Code::Checksum, &self.map(), "this copy is damaged too"),
                Vec::new(),
            );
        }
        let absent = (
            Msg::FetchPartOk {
                found: false,
                next: None,
            },
            Vec::new(),
        );
        if !first {
            let sh = self.look_idle(IndexPath::Background).await;
            if sh.stat(&okey).is_none() {
                return absent;
            }
            if replacing(&sh, &okey).is_some() {
                return (
                    err(Code::Checksum, &self.map(), "this copy is half replaced"),
                    Vec::new(),
                );
            }
            let (kv, next) = kv_part(&sh, &okey, &kv_from, self.push_part_bytes.get());
            return (
                Msg::FetchPartOk { found: true, next },
                hyperstor_proto::encode_pairs(&kv),
            );
        }
        // The first part has the data, read on the ring (I257).
        let (size, (data, runs)) = match self.read_for_push(&okey, false).await {
            Some(PushRead::Held(size, held, _)) => (size, held),
            Some(PushRead::Absent) => return absent,
            None => {
                return (
                    err(
                        Code::Checksum,
                        &self.map(),
                        "this copy fails its checksums too",
                    ),
                    Vec::new(),
                );
            }
        };
        let sh = self.look(IndexPath::Background);
        let (kv, next) = kv_part(&sh, &okey, &kv_from, self.push_part_bytes.get());
        let obj = WireObject {
            size,
            data,
            attrs: sh
                .attrs(&okey)
                .map(|a| a.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default(),
            kv,
            runs,
            refs: Vec::new(),
        };
        (Msg::FetchPartOk { found: true, next }, encode_object(&obj))
    }

    /// What was read is the engine's buffer as it is: the frame that
    /// answers shares it. `spans` adds up the read's stages
    /// ([`read_timed`]).
    async fn read(
        &self,
        to: Target,
        key: WireKey,
        off: u64,
        len: u64,
        refs: bool,
        spans: &Spans,
    ) -> (Msg, IoBuf) {
        self.read_as(to, key, off, len, true, refs, spans).await
    }

    /// [`Self::read`] by the primary, or by a member for the primary
    /// ([`Msg::ReadCopy`], D190).
    #[allow(clippy::too_many_arguments)]
    async fn read_as(
        &self,
        to: Target,
        key: WireKey,
        off: u64,
        len: u64,
        primary: bool,
        refs: bool,
        spans: &Spans,
    ) -> (Msg, IoBuf) {
        if let Err(m) = self.read_len(len) {
            return (m, IoBuf::default());
        }
        let pg = match self.read_check(&to, primary).await {
            Ok(p) => p,
            Err(m) => return (m, IoBuf::default()),
        };
        let Ok(okey) = engine_key(&to, &key) else {
            return (
                err(Code::Invalid, &self.map(), "bad namespace"),
                IoBuf::default(),
            );
        };
        let mut r = self
            .client_read(refs, spans, |sh| sh.read_payload_begin(&okey, off, len))
            .await;
        // A block that fails its checksum (09-replication.md §8.2): this copy
        // is replaced by a member's, and the read served from it.
        if primary && matches!(r, Err(EngineError::Checksum { .. })) {
            self.damaged.borrow_mut().insert(okey.clone());
            let members: Vec<u32> = pg
                .acting
                .iter()
                .copied()
                .filter(|d| *d != self.me && *d != NO_DEVICE)
                .collect();
            for m in members {
                if self
                    .repair_own(to, &okey, m, "read: a block failed its checksum")
                    .await
                {
                    // The repair is in the whole, not in the read's parts.
                    spans.mark();
                    r = self
                        .client_read(refs, spans, |sh| sh.read_payload_begin(&okey, off, len))
                        .await;
                    break;
                }
            }
        }
        // Found missing, it may have moved with a split (#849).
        if let Err(m) = self.unsplit(&to) {
            return (m, IoBuf::default());
        }
        let (data, crcs, wrefs) = match r {
            // The engine's buffer as it is, and the CRCs its blocks were
            // checked against.
            Ok((b, crcs, r)) => (IoBuf::from(b), crcs, r),
            // A cache pool's miss is a miss: the caller recomputes (D45).
            Err(EngineError::NotFound)
                if self.map().pools.get(&to.pool).map(|p| p.kind)
                    == Some(hyperstor_meta::PoolKind::Cache) =>
            {
                return (
                    err(Code::NotFound, &self.map(), "not in the cache"),
                    IoBuf::default(),
                );
            }
            // A content object missing is gone (a sweep freed it), never
            // zeros (D505).
            Err(EngineError::NotFound) if key.ns == hyperstor_proto::NS_CAS => {
                return (
                    err(Code::NotFound, &self.map(), "no such content object"),
                    IoBuf::default(),
                );
            }
            // Never written: reads as zeros.
            Err(EngineError::NotFound) => {
                let zeros = vec![0; len as usize];
                let crcs = block_crcs(&zeros);
                spans.lap(Stage::NodeFinish);
                (zeros.into(), crcs, Vec::new())
            }
            Err(EngineError::Checksum { lblock }) => {
                return (
                    err(Code::Checksum, &self.map(), format!("block {lblock}")),
                    IoBuf::default(),
                );
            }
            Err(e) if primary && timed_out(&e) => {
                let m = Msg::ReadCopy {
                    to,
                    key,
                    layers: None,
                    off,
                    len,
                };
                // A member's read answers: it counts its own stages, this
                // read none.
                spans.abandon();
                let (m, p) = self.read_elsewhere(&pg, m, &e).await;
                return (m, p.into());
            }
            Err(e) => {
                if matches!(e, EngineError::Io(_) | EngineError::Poisoned) && !timed_out(&e) {
                    self.failed.set(true);
                }
                return (err(Code::Io, &self.map(), e.to_string()), IoBuf::default());
            }
        };
        if !wrefs.is_empty() {
            return (
                Msg::ReadRefsOk {
                    crcs,
                    sources: Vec::new(),
                    refs: wrefs,
                },
                data,
            );
        }
        (Msg::ReadOk { crcs }, data)
    }

    /// A read's answer carries its data in one frame, so a read is at
    /// most a frame's payload; checked before any buffer is allocated.
    fn read_len(&self, len: u64) -> Result<(), Msg> {
        if len > hyperstor_proto::MAX_PAYLOAD as u64 {
            return Err(err(
                Code::Invalid,
                &self.map(),
                format!(
                    "a read of {len} bytes is longer than one answer holds ({} bytes)",
                    hyperstor_proto::MAX_PAYLOAD
                ),
            ));
        }
        Ok(())
    }

    /// The PG check of a read: the primary's own, or, for a member asked by
    /// the primary ([`Msg::ReadCopy`], D190), that this device holds a copy
    /// in the PG's acting set of a replicated pool, with every write queued
    /// before the request applied.
    async fn read_check(&self, to: &Target, primary: bool) -> Result<PgInfo, Msg> {
        if primary {
            return self.check(to, true).await;
        }
        let pg = self.check(to, false).await?;
        let replicated = self.map().pools.get(&to.pool).map(|p| p.kind)
            == Some(hyperstor_meta::PoolKind::Replicated);
        if !replicated || !pg.acting.contains(&self.me) {
            return Err(err(Code::Unavailable, &self.map(), "no copy to read here"));
        }
        self.drained().await;
        Ok(pg)
    }

    /// A read this device didn't answer within the read timeout (`e`),
    /// served from another acting member's copy (D190); `Unavailable`,
    /// which clients retry, when none answers in time either.
    async fn read_elsewhere(&self, pg: &PgInfo, m: Msg, e: &EngineError) -> (Msg, Vec<u8>) {
        let replicated = m
            .target()
            .and_then(|t| self.map().pools.get(&t.pool).map(|p| p.kind))
            == Some(hyperstor_meta::PoolKind::Replicated);
        let members: Vec<u32> = pg
            .acting
            .iter()
            .copied()
            .filter(|d| replicated && *d != self.me && *d != NO_DEVICE)
            .collect();
        for d in members {
            let Some(addr) = self.map().device_addr(d) else {
                continue;
            };
            let Ok(conn) = self.peer(addr).await else {
                continue;
            };
            if let Ok((r @ (Msg::ReadOk { .. } | Msg::ReadAtOk { .. }), p)) =
                conn.call_within(&m, &[], self.read_timeout.get()).await
            {
                metrics::ShardMetrics::add(&self.metrics.reads_elsewhere, 1);
                return (r, p);
            }
        }
        (
            err(
                Code::Unavailable,
                &self.map(),
                format!("{e}, and no member answered"),
            ),
            Vec::new(),
        )
    }

    /// Makes a read planned with the shard by `plan` (D190): its device
    /// reads go on the reactor's ring when the device has a descriptor, so
    /// the reactor goes on meanwhile, and commits may begin and end; the
    /// shard holds the extents the read uses until it ends. At most
    /// [`shard_cell::MAX_READS`] are in flight, the rest wait in turn;
    /// recovery's, backfill's and scrub's have their own share,
    /// [`shard_cell::MAX_BACKGROUND_READS`] (`kind`, I257). A
    /// read that waits for the device past the read timeout is abandoned
    /// ([`timed_out`]), and [`READ_TIMEOUTS_TO_FAIL`] in a row fail the
    /// device. Memory and test devices read in their own calls, holding the
    /// reactor as before.
    async fn device_read(
        &self,
        kind: ReadKind,
        plan: impl FnMut(&mut hyperstor_engine::Shard) -> Result<ReadPlan, EngineError>,
    ) -> Result<AlignedBuf, EngineError> {
        self.device_read_as(kind, &Spans::off(), plan, ReadPlan::finish)
            .await
    }

    /// [`Self::device_read`], with the CRC of each block of what was read
    /// ([`ReadPlan::finish_crcs`]): a client's read, whose stages `spans`
    /// adds up. Its plans are made into payload buffers
    /// (`read_payload_begin`), as what is read goes to the wire as it is.
    async fn device_read_crcs(
        &self,
        kind: ReadKind,
        spans: &Spans,
        plan: impl FnMut(&mut hyperstor_engine::Shard) -> Result<ReadPlan, EngineError>,
    ) -> Result<(AlignedBuf, Vec<u32>), EngineError> {
        self.device_read_as(kind, spans, plan, ReadPlan::finish_crcs)
            .await
    }

    /// [`Self::device_read`], with `finish` making the result of the plan
    /// and the buffer its reads landed in. `spans` gets the read's
    /// stages as far as it comes: everything up to the plan, the
    /// device's reads if there are any, and `finish`.
    async fn device_read_as<T>(
        &self,
        kind: ReadKind,
        spans: &Spans,
        plan: impl FnMut(&mut hyperstor_engine::Shard) -> Result<ReadPlan, EngineError>,
        finish: impl FnOnce(ReadPlan, AlignedBuf) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        let (mut plan, mut buf) = self.device_read_planned(kind, spans, plan).await?;
        // Blocks in content objects (dedup, 34-dedup.md §37.10.4): read
        // from there by this node, for every reader but a client's read
        // that takes the references itself.
        let refs = plan.take_references();
        if !refs.is_empty() {
            self.fill_references(plan.pool(), plan.first_block(), &refs, &mut buf)
                .await?;
        }
        let done = finish(plan, buf);
        spans.lap(Stage::NodeFinish);
        done
    }

    /// A client's read ([`Self::device_read_crcs`]) that leaves blocks in
    /// content objects to the client (D505): the data, every block's CRC
    /// (a referenced block's from its reference), and the references, by
    /// their first block's place in the read.
    async fn device_read_keeping(
        &self,
        kind: ReadKind,
        spans: &Spans,
        plan: impl FnMut(&mut hyperstor_engine::Shard) -> Result<ReadPlan, EngineError>,
    ) -> Result<
        (
            AlignedBuf,
            Vec<u32>,
            Vec<(u64, hyperstor_engine::Reference)>,
        ),
        EngineError,
    > {
        let (mut plan, mut buf) = self.device_read_planned(kind, spans, plan).await?;
        let lb0 = plan.first_block();
        let refs: Vec<_> = plan
            .take_references()
            .into_iter()
            .map(|(lb, r)| (lb - lb0, r))
            .collect();
        // A payload buffer isn't zeroed: what the client doesn't get here
        // reads as zeros, never as another read's bytes.
        for (at, r) in &refs {
            let a = *at as usize * 4096;
            buf[a..a + r.crcs.len() * 4096].fill(0);
        }
        let (buf, mut crcs) = plan.finish_crcs(buf)?;
        for (at, r) in &refs {
            for (i, c) in r.crcs.iter().enumerate() {
                crcs[*at as usize + i] = *c;
            }
        }
        spans.lap(Stage::NodeFinish);
        Ok((buf, crcs, refs))
    }

    /// Reads the blocks `refs` name from their content objects in `pool`
    /// into `buf`, whose first block is logical block `lb0`, each checked
    /// against its reference's CRC. Through this node's client, as any
    /// client reads: the content's PG may be anywhere.
    async fn fill_references(
        &self,
        pool: u32,
        lb0: u64,
        refs: &[(u64, hyperstor_engine::Reference)],
        buf: &mut AlignedBuf,
    ) -> Result<(), EngineError> {
        for (lb, r) in refs {
            let name = hyperstor_engine::cas_name(r.domain, &r.content);
            let n = r.crcs.len();
            let data = self
                .client
                .read_object(
                    pool,
                    Namespace::Cas as u8,
                    &name,
                    r.offset as u64 * 4096,
                    n as u64 * 4096,
                )
                .await
                .map_err(|e| content_unread(*lb, e))?;
            for i in 0..n {
                let blk = &data[i * 4096..(i + 1) * 4096];
                if hyperstor_proto::block_crcs(blk)[0] != r.crcs[i] {
                    return Err(EngineError::Checksum {
                        lblock: lb + i as u64,
                    });
                }
                let at = (lb - lb0) as usize * 4096 + i * 4096;
                buf[at..at + 4096].copy_from_slice(blk);
            }
        }
        Ok(())
    }

    /// The device's part of a read: planned, and its blocks read from the
    /// device, the shard's read slot held only meanwhile. The plan comes
    /// back with the buffer, its references not yet taken.
    async fn device_read_planned(
        &self,
        kind: ReadKind,
        spans: &Spans,
        mut plan: impl FnMut(&mut hyperstor_engine::Shard) -> Result<ReadPlan, EngineError>,
    ) -> Result<(ReadPlan, AlignedBuf), EngineError> {
        let _slot = self.shard.read_slot(kind).await;
        // Planned without index reads (D462, #571 R3): the pages a plan
        // misses are read through the ring and it is planned again; a
        // plan that missed is never tracked, so nothing is left to end.
        let mut planned = None;
        for _ in 0..INDEX_ROUNDS {
            let tried = self.shard.get_mut().await.without_index_reads(|s| plan(s));
            match tried {
                Ok(p) => {
                    planned = Some(p);
                    break;
                }
                Err(misses) => {
                    if !self.read_missed_pages(&misses).await {
                        break;
                    }
                }
            }
        }
        let plan = match planned {
            Some(p) => p,
            None => {
                let mut sh = self.shard.get_mut().await;
                let before = sh.index_reads();
                let plan = plan(&mut sh);
                let path = match kind {
                    ReadKind::Client => IndexPath::Client,
                    ReadKind::Background => IndexPath::Background,
                };
                self.index_note(path, before, sh.index_reads());
                plan
            }
        };
        spans.lap(Stage::NodePlan);
        let mut plan = plan?;
        let buf = plan.take_buf();
        if plan.ios().is_empty() {
            // Holes and blocks still in memory: nothing is read from
            // the device.
            return Ok((plan, buf));
        }
        let ios = plan.ios().to_vec();
        let delay = self
            .commit_delays
            .borrow()
            .as_ref()
            .map_or(Duration::ZERO, |d| d.reads(self.me));
        let io = async {
            if !delay.is_zero() {
                sleep(delay).await;
            }
            match self.dev.raw_fd() {
                // SAFETY: as for a commit's writes (`write_round`): the
                // descriptor is the device's, open while this reactor runs,
                // and the kernel holds its own reference to the file once a
                // read starts, so a read abandoned on the timeout below never
                // reaches another file.
                Some(fd) => unsafe { hyperstor_reactor::file::read_into(fd, buf, &ios) }.await,
                None => {
                    let mut buf = buf;
                    for &(off, at, n) in &ios {
                        self.dev.read(off, &mut buf[at..at + n])?;
                    }
                    Ok(buf)
                }
            }
        };
        let limit = self.read_timeout.get();
        let read_bytes: u64 = ios.iter().map(|&(_, _, n)| n as u64).sum();
        self.heat.begin();
        let began = std::time::Instant::now();
        let r = hyperstor_reactor::time::timeout(limit, io).await;
        spans.lap(Stage::NodeDevice);
        let took = began.elapsed();
        self.heat
            .end(hyperstor_proto::perf::Service::READ, took, read_bytes);
        self.governor
            .note(hyperstor_proto::perf::Service::READ, took, read_bytes);
        // Abandoned or not, what the read gets no longer matters.
        self.shard.end_read(&plan);
        match r {
            Ok(r) => {
                self.read_timeouts.set(0);
                if self.slow.take().is_some() {
                    eprintln!("hyperstord: device {}: reads in time again", self.me);
                }
                Ok((plan, r?))
            }
            Err(_) => {
                metrics::ShardMetrics::add(&self.metrics.read_timeouts, 1);
                let n = self.read_timeouts.get() + 1;
                self.read_timeouts.set(n);
                // Slow, not failed: the map service fails it if it stays
                // slow alone, and none while most devices are (D543, #701).
                if n >= READ_TIMEOUTS_TO_FAIL && !self.failed.get() && self.slow.get().is_none() {
                    eprintln!(
                        "hyperstord: device {}: {n} reads in a row took over {} ms; reporting it slow",
                        self.me,
                        limit.as_millis()
                    );
                    self.slow.set(Some(None));
                }
                Err(EngineError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("the device took over {} ms to read", limit.as_millis()),
                )))
            }
        }
    }
}

/// This thread's time on a CPU and waiting for one, from
/// `/proc/thread-self/schedstat` (nanoseconds, then the count of slices).
fn thread_sched(f: &std::fs::File) -> Option<(Duration, Duration)> {
    use std::os::unix::fs::FileExt;
    let mut buf = [0u8; 64];
    let n = f.read_at(&mut buf, 0).ok()?;
    parse_sched(std::str::from_utf8(&buf[..n]).ok()?)
}

fn parse_sched(s: &str) -> Option<(Duration, Duration)> {
    let mut it = s.split_whitespace().map(|v| v.parse::<u64>().ok());
    Some((
        Duration::from_nanos(it.next()??),
        Duration::from_nanos(it.next()??),
    ))
}

/// Where a reactor's time went in a `window` it was held: on a CPU,
/// waiting for one (the host ran something else) or off one (asleep, a
/// page fault or a call into the kernel that blocked), then its longest
/// task poll, by where the task was spawned, and its longest kernel call.
fn held_by(
    window: Duration,
    sched: Option<(Duration, Duration)>,
    slowest: &hyperstor_reactor::Slowest,
) -> String {
    let ms = |d: Duration| d.as_millis();
    let mut out = match sched {
        Some((run, wait)) => format!(
            "on a CPU {} ms, waiting for one {} ms, off one {} ms; ",
            ms(run),
            ms(wait),
            ms(window.saturating_sub(run + wait))
        ),
        None => String::new(),
    };
    if let Some((d, site)) = slowest.poll {
        out += &format!(
            "longest poll {} ms, of a task spawned at {}:{}; ",
            ms(d),
            site.file(),
            site.line()
        );
    }
    out + &format!("longest io_uring_enter {} ms", ms(slowest.enter))
}

/// What a reactor did while it was held (#793), for the end of the line:
/// its CPU time in the program and in the kernel, page faults, and the
/// engine's work on the index, each part only if there was any.
fn held_doing(
    usage: &hyperstor_reactor::ThreadUsage,
    work: &hyperstor_engine::work::Work,
) -> String {
    let mut out = format!(
        "; CPU {} ms in the program, {} ms in the kernel",
        usage.user.as_millis(),
        usage.kernel.as_millis()
    );
    if usage.faults + usage.read_faults > 0 {
        out += &format!(
            "; {} page fault(s), {} read from a device",
            usage.faults + usage.read_faults,
            usage.read_faults
        );
    }
    if work.lookups + work.taken + work.passed > 0 {
        out += &format!(
            "; index pages: {} found in the cache, {} taken in, {} evicted after passing {}",
            work.lookups, work.taken, work.evicted, work.passed
        );
    }
    if !work.staging.is_zero() {
        out += &format!(
            "; checkpoints started in {} ms with {} page(s)",
            work.staging.as_millis(),
            work.staged
        );
    }
    out
}

/// Why the content object of block `lb` couldn't be read, as this device's
/// read fails for it (#827, D601). Content that is gone, or isn't what the
/// reference names, makes this copy a damaged one, which a member's
/// replaces. Anything else is the content's PG or the way to it, and says
/// nothing of this device: as a read that timed out, which alone doesn't
/// fail it. Taken for an I/O error of the device's, either failed it.
fn content_unread(lb: u64, e: ClientError) -> EngineError {
    match e {
        ClientError::Checksum
        | ClientError::Server {
            code: Code::NotFound | Code::Checksum,
            ..
        } => EngineError::Checksum { lblock: lb },
        e => EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("content object of block {lb}: {e}"),
        )),
    }
}

/// Whether a read was abandoned on the read timeout (D190), which alone
/// doesn't fail the device.
fn timed_out(e: &EngineError) -> bool {
    matches!(e, EngineError::Io(io) if io.kind() == std::io::ErrorKind::TimedOut)
}

/// A client's read is answered: its stages are counted together if the
/// answer is a read's and carries what was asked for ([`Spans`]); a read
/// that failed counts nothing, nor one a member answered
/// ([`Spans::abandon`]).
fn read_timed(spans: Spans, m: &Msg, len: u64, payload: &IoBuf) {
    if matches!(m, Msg::ReadOk { .. } | Msg::ReadAtOk { .. }) && payload.len() as u64 == len {
        spans.end(
            Stage::NodeRead,
            &[Stage::NodePlan, Stage::NodeDevice, Stage::NodeFinish],
        );
    }
}

/// Decrements a PG's count of unanswered writes when dropped.
struct InflightGuard(Rc<ShardState>, (u32, u32));

/// A file fence's data version and whether its cut is done (D483): an
/// absent fence is version 0, done.
fn fence_state(sh: &hyperstor_engine::Shard, key: &ObjKey) -> (u64, bool) {
    let Some(a) = sh.attrs(key) else {
        return (0, true);
    };
    let version = a
        .get(FENCE_VERSION)
        .and_then(|v| v.as_slice().try_into().ok())
        .map_or(0, u64::from_be_bytes);
    let done = a.get(FENCE_DONE).is_none_or(|d| d.first() == Some(&1));
    (version, done)
}

/// A fence's attributes: its data version (8 bytes, big-endian), and 1
/// once its cut is done, 0 while it cuts.
const FENCE_VERSION: &[u8] = b"v";

/// The most fences a primary keeps in memory: past it, it forgets them
/// all and reads each again at its next write.
const FENCES_KEPT: usize = 1 << 16;

/// A block, as file chunks are written and cut (D365).
const FS_BLOCK: u64 = hyperstor_engine::BLOCK as u64;

/// What a punched hole over `[lo, hi)` of a file chunk (bytes of the
/// chunk) does to `okey`, `size` bytes now (D483): its whole blocks
/// there dropped, and the block at each partial edge written again with
/// zeros over the hole. Past the chunk's end, nothing.
async fn punch_effects(
    me: &ShardState,
    okey: &ObjKey,
    size: u64,
    lo: u64,
    hi: u64,
) -> Result<Vec<WireOp>, Msg> {
    // Bytes past the end read as zeros already; the last block is whole
    // to the engine.
    let hi = match hi >= size {
        true => size.next_multiple_of(FS_BLOCK),
        false => hi,
    };
    if lo >= hi {
        return Ok(Vec::new());
    }
    let (first, last) = (lo.next_multiple_of(FS_BLOCK), hi / FS_BLOCK * FS_BLOCK);
    let mut effects = Vec::new();
    if first < last {
        effects.push(WireOp::Zero {
            off: first,
            len: last - first,
        });
    }
    // The partial blocks at the edges: one when both are in one block.
    let mut edges = Vec::new();
    if !lo.is_multiple_of(FS_BLOCK) {
        edges.push(lo / FS_BLOCK * FS_BLOCK);
    }
    if !hi.is_multiple_of(FS_BLOCK) && !edges.contains(&last) {
        edges.push(last);
    }
    for block in edges {
        let mut kept = match me
            .device_read(ReadKind::Background, |sh| {
                sh.read_begin(okey, block, FS_BLOCK)
            })
            .await
        {
            Ok(b) => b.to_vec(),
            Err(EngineError::NotFound) => return Ok(effects),
            Err(e) => return Err(err(Code::Io, &me.map(), e.to_string())),
        };
        let from = lo.max(block) - block;
        let to = hi.min(block + FS_BLOCK) - block;
        kept.resize(FS_BLOCK as usize, 0);
        kept[from as usize..to as usize].fill(0);
        effects.push(WireOp::Write {
            off: block,
            data: kept,
        });
    }
    Ok(effects)
}
const FENCE_DONE: &[u8] = b"done";

/// The data version a file chunk's write is made under, checked against
/// its fence (D483): the fence's key and the version; and its lineage and
/// branch, whose write floor its epoch is checked against (D508).
struct FileWrite {
    fence: ObjKey,
    version: u64,
    floor: (u128, u32),
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Some(n) = self.0.pg_inflight.borrow_mut().get_mut(&self.1) {
            *n = n.saturating_sub(1);
        }
    }
}

/// `b` in lowercase hex, for logs.
/// A volume chunk's lineage and chunk index, for a log line: a volume's
/// lineage is its id, or the id of the volume it was cloned from.
fn chunk_of(key: &ObjKey) -> String {
    if key.ns != Namespace::Vol || key.name.len() < CHUNK_NAME_LEN {
        return String::new();
    }
    let lineage = u128::from_be_bytes(key.name[..16].try_into().unwrap_or_default());
    let chunk = u64::from_be_bytes(key.name[16..24].try_into().unwrap_or_default());
    format!(", lineage {lineage:032x} chunk {chunk}")
}

/// The most a device's index cache is sized to from its data (D454): an
/// eighth of the host's memory, shared among the node's `devices`; 1 GiB
/// each if the host's memory can't be read.
fn index_cache_cap(devices: u64) -> u64 {
    let total = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|m| {
            m.lines()
                .find_map(|l| l.strip_prefix("MemTotal:"))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        })
        .map(|kib| kib << 10);
    match total {
        Some(t) => t / 8 / devices.max(1),
        None => 1 << 30,
    }
}

/// An object as the logs name it: its name in hex, namespace, version
/// and, for a volume chunk, its lineage and chunk number.
fn object_text(key: &ObjKey) -> String {
    format!(
        "{} (namespace {:?}, version {}{})",
        hex(&key.name),
        key.ns,
        key.version,
        chunk_of(key)
    )
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The attribute of a copy that is being replaced in parts (D595): set by
/// the list that starts the replacement, to a token of its own, and taken
/// off once every part is committed. Until then its key–value table may be
/// short, also after a crash, so the copy counts as damaged. A build from
/// before it sees one more attribute, so a digest that differs.
const REPLACING: &[u8] = b"\0hyperstor.replacing";

/// The token of `key`'s replacement in parts, if one is unfinished here.
fn replacing<'a>(sh: &'a hyperstor_engine::Shard, key: &ObjKey) -> Option<&'a Vec<u8>> {
    sh.attrs(key)?.get(REPLACING)
}

/// A new replacement's token.
fn replacing_token() -> Vec<u8> {
    hyperstor_client::random_u64().to_be_bytes().to_vec()
}

/// The effects that end a replacement in parts at a member. One from
/// before [`REPLACING`] skips the assertion, as it does every one that
/// reaches a replica.
fn replaced_ops(token: Vec<u8>) -> [WireOp; 2] {
    [
        WireOp::AssertAttr {
            name: REPLACING.to_vec(),
            value: Some(token),
        },
        WireOp::RmAttr(REPLACING.to_vec()),
    ]
}

/// The token of [`replaced_ops`], if `ops` are those.
fn replaced_token(ops: &[WireOp]) -> Option<Vec<u8>> {
    match ops {
        [
            WireOp::AssertAttr {
                name,
                value: Some(token),
            },
            WireOp::RmAttr(gone),
        ] if name == REPLACING && gone == REPLACING => Some(token.clone()),
        _ => None,
    }
}

/// The pushes of one object ([`ShardState::push_parts`]).
struct Parts {
    /// In order on one connection.
    parts: Vec<(Msg, Vec<u8>)>,
    /// For an object in several parts: ends its replacement ([`REPLACING`]),
    /// sent once every part is answered.
    end: Option<(Msg, Vec<u8>)>,
}

/// An object's data to send and, if it has holes, the runs it holds.
type HeldData = (Vec<u8>, Option<Vec<(u64, u64)>>);

/// An object's data read for a push ([`ShardState::read_for_push`]).
enum PushRead {
    /// It has none here: pushed as a delete.
    Absent,
    /// Its size, what it holds, and its blocks in content objects (dedup)
    /// where the push carries them as references: then not in the data.
    Held(u64, HeldData, Vec<WireRef>),
}

/// The data of an object of `size` bytes to send whole, from `buf`, a
/// read of all its blocks (holes read as zeros), given the runs it holds:
/// every block from the start if it has no holes, as before; otherwise the
/// blocks it holds alone, with their runs ([`WireObject::runs`]). Sent
/// dense, a version's holes would arrive as zeros and hide what its older
/// versions and its parent hold (issue #158).
fn cut_runs(buf: &[u8], size: u64, runs: Vec<(u64, u64)>) -> HeldData {
    let blocks = size.div_ceil(4096);
    if runs.is_empty() && blocks == 0 || runs == [(0, blocks)] {
        return (buf.to_vec(), None);
    }
    let mut data = Vec::with_capacity(runs.iter().map(|(_, n)| *n as usize * 4096).sum());
    for (lb, n) in &runs {
        data.extend_from_slice(&buf[(lb * 4096) as usize..((lb + n) * 4096) as usize]);
    }
    (data, Some(runs))
}

/// A push's watch on the writes queued to its object while its read waits
/// for the device (I257); counted by `enqueue`.
/// A key held by [`ShardState::hold_key`], released when dropped (also
/// when the future holding it is).
struct KeyHold<'a> {
    locks: &'a RefCell<HashSet<ObjKey>>,
    key: ObjKey,
}

impl Drop for KeyHold<'_> {
    fn drop(&mut self) {
        self.locks.borrow_mut().remove(&self.key);
    }
}

struct Watch<'a> {
    watched: &'a RefCell<HashMap<ObjKey, (u32, u64)>>,
    key: ObjKey,
    at: u64,
}

impl<'a> Watch<'a> {
    fn new(watched: &'a RefCell<HashMap<ObjKey, (u32, u64)>>, key: &ObjKey) -> Self {
        let mut w = watched.borrow_mut();
        let e = w.entry(key.clone()).or_default();
        e.0 += 1;
        Self {
            watched,
            key: key.clone(),
            at: e.1,
        }
    }

    /// Whether a write to the object was queued since the watch began.
    fn written(&self) -> bool {
        self.watched.borrow().get(&self.key).map(|e| e.1) != Some(self.at)
    }
}

impl Drop for Watch<'_> {
    fn drop(&mut self) {
        let mut w = self.watched.borrow_mut();
        if let Some(e) = w.get_mut(&self.key) {
            e.0 -= 1;
            if e.0 == 0 {
                w.remove(&self.key);
            }
        }
    }
}

/// Entries of `key`'s table from `from` on, up to about `limit` bytes (at
/// least one), and where the rest starts if any is left.
fn kv_part(
    sh: &hyperstor_engine::Shard,
    key: &ObjKey,
    from: &[u8],
    limit: usize,
) -> (hyperstor_proto::Pairs, Option<Vec<u8>>) {
    const BATCH: usize = 4096;
    let (mut out, mut bytes, mut start) = (Vec::new(), 0, from.to_vec());
    loop {
        let batch = sh.kv_scan(key, &start, None, BATCH);
        let n = batch.len();
        for (k, v) in batch {
            let b = hyperstor_proto::pair_bytes(&k, &v);
            if bytes + b > limit && !out.is_empty() {
                return (out, Some(k));
            }
            bytes += b;
            start = k.clone();
            out.push((k, v));
        }
        if n < BATCH {
            return (out, None);
        }
        start.push(0);
    }
}

/// Sends an object's pushes ([`ShardState::push_parts`]) in order on
/// `conn`, each answered before the next.
async fn push_all(conn: &Conn, p: Parts) -> bool {
    for (m, data) in p.parts.into_iter().chain(p.end) {
        if !matches!(
            conn.call_within(&m, &data, CALL_TIMEOUT).await,
            Ok((Msg::PushOk | Msg::ReplOk { .. }, _))
        ) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    /// Which blocks of zeros copies hold unevenly (D602), whichever copy
    /// holds them; none of it where the copies differ in data.
    #[test]
    fn uneven_zeros_are_found_whichever_copy_holds_them() {
        use std::collections::{BTreeMap, BTreeSet};
        let held = |b: &[(u64, bool)]| b.iter().copied().collect::<BTreeMap<u64, bool>>();
        // Tied: as many blocks each, but others.
        let a = held(&[(0, false), (3, true)]);
        let b = held(&[(0, false), (4, true)]);
        let c = held(&[(0, false)]);
        let of = |m, t: &[&BTreeMap<u64, bool>]| super::uneven_zeros(m, t);
        assert_eq!(of(&a, &[&b]), Some(BTreeSet::from([3, 4])));
        assert_eq!(of(&c, &[&a, &b]), Some(BTreeSet::from([3, 4])));
        assert_eq!(of(&a, &[&a]), Some(BTreeSet::new()));
        assert_eq!(of(&a, &[]), Some(BTreeSet::new()));
        // Data on one side only, or over zeros: not for this.
        assert_eq!(of(&a, &[&held(&[(3, true)])]), None);
        assert_eq!(of(&c, &[&held(&[(0, false), (5, false)])]), None);
        assert_eq!(of(&a, &[&held(&[(0, true), (3, true)])]), None);
    }

    /// An object's held blocks, where its runs put them.
    #[test]
    fn held_zeros_follow_the_runs() {
        let mut data = vec![0u8; 3 * 4096];
        data[4096 + 7] = 1;
        let mut o = hyperstor_proto::WireObject {
            size: 12 * 4096,
            data,
            attrs: Vec::new(),
            kv: Vec::new(),
            runs: Some(vec![(2, 1), (9, 2)]),
            refs: Vec::new(),
        };
        let got: Vec<_> = super::held_zeros(&o).into_iter().collect();
        assert_eq!(got, [(2, true), (9, false), (10, true)]);
        o.runs = None;
        let got: Vec<_> = super::held_zeros(&o).into_iter().collect();
        assert_eq!(got, [(0, true), (1, false), (2, true)]);
    }

    /// A write's blocks of zeros are those whose CRC is the zero block's
    /// and whose bytes are zeros; a short last block never is.
    #[test]
    fn zero_blocks_are_found_by_crc_then_bytes() {
        let mut data = vec![0u8; 4 * 4096];
        data[4096] = 1;
        let crcs = hyperstor_proto::block_crcs(&data);
        assert_eq!(
            crate::zero_blocks(&data, &crcs),
            Some(vec![true, false, true, true])
        );
        // A block that claims the zero CRC but isn't zeros (checked
        // CRCs make this impossible, but bytes decide).
        let mut lying = crcs.clone();
        lying[1] = crate::zero_block_crc();
        assert_eq!(
            crate::zero_blocks(&data, &lying),
            Some(vec![true, false, true, true])
        );
        assert_eq!(
            crate::zero_blocks(&[1u8; 4096], &hyperstor_proto::block_crcs(&[1u8; 4096])),
            None
        );
        let short = vec![0u8; 100];
        assert_eq!(
            crate::zero_blocks(&short, &hyperstor_proto::block_crcs(&short)),
            None
        );
    }
    #[test]
    fn failed_handshakes_are_logged_once_a_minute() {
        use std::time::{Duration, Instant};
        let mut q = super::Quieted::new(Duration::from_secs(60));
        let t = Instant::now();
        assert_eq!(q.note(t), Some(0), "the first is logged");
        for i in 1..=5 {
            assert_eq!(q.note(t + Duration::from_secs(i)), None);
        }
        assert_eq!(
            q.note(t + Duration::from_secs(60)),
            Some(5),
            "a minute on, one line says how many were left out"
        );
        assert_eq!(q.note(t + Duration::from_secs(61)), None);
        assert_eq!(q.note(t + Duration::from_secs(200)), Some(1));
        assert_eq!(q.note(t + Duration::from_secs(400)), Some(0));
    }

    use super::{Verdict, verdict};

    /// In a pool that requires capabilities, the cluster's own services
    /// reach objects that are no dataset's chunk, as their tables, and
    /// nothing gets a chunk without its capability (D371, D479).
    #[test]
    fn services_reach_their_tables_and_chunks_need_capabilities() {
        use super::{Access, Capability, allowed};
        use hyperstor_pki::Role;
        use hyperstor_proto::WireKey;
        let key = |name: Vec<u8>| WireKey {
            ns: 0,
            name,
            version: 0,
        };
        let chunk = key([7u128.to_be_bytes().as_slice(), &[0; 8]].concat());
        let table = key(b"kv/3/range/1".to_vec());
        let cap = Capability {
            tenant: 0,
            lineage: 7,
            branch: 0,
            access: Access::ReadWrite,
            instance: 1,
            host: "h1".into(),
            expires_unix: 100,
        };
        let held = std::slice::from_ref(&cap);
        for role in [Role::Node, Role::Meta, Role::Fsmeta] {
            assert_eq!(allowed(&[], Some(role), &table, true, 50), Ok(()));
            // A chunk is no service's by its role.
            assert!(allowed(&[], Some(role), &chunk, false, 50).is_err());
        }
        // A file's chunk is its lineage's (D482).
        let file = WireKey {
            ns: hyperstor_placement::NS_FS,
            name: hyperstor_placement::FileChunk {
                lineage: 7,
                inode: 3,
                chunk: 9,
                stripe: 16,
                shift: 22,
            }
            .name(0),
            version: 0,
        };
        let other = WireKey {
            name: hyperstor_placement::FileChunk {
                lineage: 8,
                inode: 3,
                chunk: 9,
                stripe: 16,
                shift: 22,
            }
            .name(0),
            ..file.clone()
        };
        for role in [None, Some(Role::Host), Some(Role::S3), Some(Role::Admin)] {
            assert_eq!(allowed(held, role, &file, true, 50), Ok(()));
            assert!(allowed(held, role, &other, false, 50).is_err());
            assert!(allowed(&[], role, &table, false, 50).is_err());
            assert!(allowed(held, role, &table, false, 50).is_err());
            assert_eq!(allowed(held, role, &chunk, true, 50), Ok(()));
            assert!(allowed(held, role, &chunk, false, 100).is_err());
        }
        // A dedup content object: read by its id alone, written by the
        // services alone (D505).
        let content = WireKey {
            ns: hyperstor_proto::NS_CAS,
            name: hyperstor_engine::cas_name(1, &[2; 32]),
            version: 0,
        };
        for role in [None, Some(Role::Host), Some(Role::S3), Some(Role::Admin)] {
            assert_eq!(allowed(&[], role, &content, false, 50), Ok(()));
            assert!(allowed(held, role, &content, true, 50).is_err());
        }
        for role in [Role::Node, Role::Meta, Role::Fsmeta] {
            assert_eq!(allowed(&[], Some(role), &content, true, 50), Ok(()));
        }
    }

    /// A failed backfill waits longer each time, up to half a minute, and
    /// a device answers a few index questions at once (I531).
    #[test]
    fn backfills_back_off_and_index_answers_take_turns() {
        use super::{AnswerTurn, BACKFILL_RETRY_MAX, backfill_retry_after};
        use std::cell::Cell;
        use std::time::Duration;
        assert_eq!(backfill_retry_after(0), Duration::from_millis(200));
        assert_eq!(backfill_retry_after(1), Duration::from_millis(400));
        assert!(backfill_retry_after(4) > backfill_retry_after(3));
        assert_eq!(backfill_retry_after(20), BACKFILL_RETRY_MAX);
        assert_eq!(backfill_retry_after(u32::MAX), BACKFILL_RETRY_MAX);
        let n = Cell::new(3);
        {
            let _t = AnswerTurn(&n);
        }
        assert_eq!(n.get(), 2, "a turn is given back when dropped");
    }

    /// Formats 3 to 5 warn at open that they are deprecated (D461); the
    /// formats without the on-device index, and format 6, don't.
    #[test]
    fn earlier_index_formats_are_deprecated() {
        use super::legacy_index_note;
        for f in [1, 2, 6] {
            assert_eq!(legacy_index_note(f), None, "format {f}");
        }
        for f in [3, 4, 5] {
            let n = legacy_index_note(f).unwrap();
            assert!(n.contains(&format!("format {f} is deprecated")), "{n}");
            assert!(n.contains("--index tree"), "{n}");
        }
    }

    /// Leaf sizing pauses a second after [`LEAF_SLICE`] cheap objects,
    /// and briefly once a slice of slow ones has held the reactor for a
    /// slice's time (I530).
    #[test]
    fn leaf_sizing_pauses_by_count_and_by_time() {
        use super::{LEAF_PAUSE, LEAF_SLICE, LeafSlice, space};
        use std::time::Duration;
        let mut s = LeafSlice::new();
        let mut n = 0;
        while s.after(16).is_none() {
            n += 16;
            assert!(n < 10 * LEAF_SLICE);
        }
        assert!(n + 16 >= LEAF_SLICE, "cheap objects: a whole slice, {n}");
        let mut s = LeafSlice::new();
        std::thread::sleep(space::SLICE_TIME + Duration::from_millis(1));
        assert_eq!(s.after(16), Some(LEAF_PAUSE), "slow objects: cut by time");
        assert_eq!(s.after(16), None, "the pause is the slice's own");
    }

    /// I519: a loop paced by [`Pacer`] lets other tasks run once it has
    /// held the reactor for a slice's time, and after [`DIGEST_BATCH`]
    /// cheap objects regardless.
    #[test]
    fn the_pacer_yields_by_time_and_by_count() {
        use super::{DIGEST_BATCH, Pacer, space, spawn};
        use std::cell::Cell;
        use std::rc::Rc;
        use std::time::Duration;
        hyperstor_reactor::block_on(async {
            let ticks = Rc::new(Cell::new(0u32));
            let t = ticks.clone();
            let stop = Rc::new(Cell::new(false));
            let s = stop.clone();
            spawn(async move {
                while !s.get() {
                    t.set(t.get() + 1);
                    hyperstor_reactor::yield_now().await;
                }
            });
            hyperstor_reactor::yield_now().await;
            // Slow objects: a yield after each.
            let mut p = Pacer::new();
            for _ in 0..3 {
                let before = ticks.get();
                std::thread::sleep(space::SLICE_TIME + Duration::from_millis(1));
                p.pace().await;
                assert!(ticks.get() > before, "the other task ran");
            }
            // Cheap objects: one yield in DIGEST_BATCH.
            let mut p = Pacer::new();
            let before = ticks.get();
            for _ in 0..DIGEST_BATCH - 1 {
                p.pace().await;
            }
            assert!(ticks.get() <= before + 1, "{} {before}", ticks.get());
            p.pace().await;
            assert!(ticks.get() > before);
            stop.set(true);
            hyperstor_reactor::yield_now().await;
        });
    }

    /// Checksummed writes are checked whole (D279), and a node of the
    /// protocol before reads a list with one as malformed.
    /// D353: a block device path that is gone is looked up by its
    /// drive's label; an existing path, a file's path or a missing label
    /// is left as it is.
    #[test]
    fn a_drive_whose_path_is_gone_is_found_by_its_label() {
        let dir = tempfile::tempdir().unwrap();
        let labels = dir.path().join("by-label");
        std::fs::create_dir(&labels).unwrap();
        let drive = dir.path().join("sdz");
        std::fs::write(&drive, b"").unwrap();
        std::os::unix::fs::symlink(&drive, labels.join("device-1002")).unwrap();
        let gone = std::path::Path::new("/dev/disk/by-id/hyperstor-test-no-such-drive");
        let found = super::find_moved(gone, 1002, &labels);
        assert_eq!(found, Some(std::fs::canonicalize(&drive).unwrap()));
        assert_eq!(
            super::find_moved(gone, 1003, &labels),
            None,
            "no such label"
        );
        assert_eq!(
            super::find_moved(std::path::Path::new("/dev/null"), 1002, &labels),
            None,
            "the path is there"
        );
        let file = dir.path().join("gone.img");
        assert_eq!(
            super::find_moved(&file, 1002, &labels),
            None,
            "a file is never looked for"
        );
    }

    #[test]
    fn checksummed_writes_are_checked_and_unknown_to_older_nodes() {
        use super::{check_write_crcs, decode_ops_as};
        use hyperstor_proto::{Code, WireOp, block_crcs, encode_ops};
        let data = vec![5u8; 8192];
        let good = WireOp::WriteCrcs {
            off: 4096,
            data: data.clone(),
            crcs: block_crcs(&data),
        };
        assert!(check_write_crcs(&[WireOp::Touch, good.clone()]).is_ok());
        let wrong = WireOp::WriteCrcs {
            off: 0,
            data: data.clone(),
            crcs: vec![1, 2],
        };
        assert_eq!(check_write_crcs(&[wrong]).unwrap_err().0, Code::Checksum);
        let short = WireOp::WriteCrcs {
            off: 0,
            data: data.clone(),
            crcs: block_crcs(&data)[..1].to_vec(),
        };
        assert_eq!(check_write_crcs(&[short]).unwrap_err().0, Code::Checksum);
        let unaligned = WireOp::WriteCrcs {
            off: 100,
            data: data.clone(),
            crcs: block_crcs(&data),
        };
        assert_eq!(check_write_crcs(&[unaligned]).unwrap_err().0, Code::Invalid);
        let list = encode_ops(&[WireOp::Touch, good]);
        assert_eq!(decode_ops_as(4, &list).map(|o| o.len()), Some(2));
        assert_eq!(decode_ops_as(3, &list), None);
        let plain = encode_ops(&[WireOp::Write { off: 0, data }]);
        assert!(decode_ops_as(3, &plain).is_some());
    }

    /// A device that takes no discards at all is told apart from one
    /// discard that failed (D275).
    #[test]
    fn a_device_without_discards_is_told_apart_from_a_failed_one() {
        use super::discards_unsupported;
        use std::io::{Error, ErrorKind};
        assert!(discards_unsupported(&Error::from(ErrorKind::Unsupported)));
        assert!(discards_unsupported(&Error::from_raw_os_error(95)));
        assert!(discards_unsupported(&Error::from_raw_os_error(25)));
        assert!(!discards_unsupported(&Error::from_raw_os_error(5)));
        assert!(!discards_unsupported(&Error::from(ErrorKind::TimedOut)));
    }

    /// A device reads its checkpoint pages once per the shortest deep
    /// scrub period of the pools that scrub (D269), and not while none
    /// does; the test hook replaces each pool's interval.
    #[test]
    fn checkpoint_pages_are_read_once_per_shortest_deep_period() {
        use super::checkpoint_scrub_period;
        use hyperstor_meta::{ClusterMap, replicated_pool};
        use std::time::Duration;
        let mut m = ClusterMap::new(1);
        assert_eq!(checkpoint_scrub_period(&m, Duration::ZERO), None);
        let mut a = replicated_pool(1, "a", 3, 8);
        a.scrub.hours = 24;
        a.scrub.deep_every = 7;
        let mut b = replicated_pool(2, "b", 3, 8);
        b.scrub.hours = 12;
        b.scrub.deep_every = 4;
        let mut off = replicated_pool(3, "off", 3, 8);
        off.scrub.hours = 0;
        m.add_pool(a);
        m.add_pool(b);
        m.add_pool(off);
        let h = |n: u64| Duration::from_secs(n * 3600);
        assert_eq!(checkpoint_scrub_period(&m, Duration::ZERO), Some(h(48)));
        let every = Duration::from_millis(100);
        assert_eq!(
            checkpoint_scrub_period(&m, every),
            Some(Duration::from_millis(400))
        );
        m.pools.retain(|id, _| *id == 3);
        assert_eq!(checkpoint_scrub_period(&m, Duration::ZERO), None);
    }

    /// I232: a held reactor's log tells a busy thread from one the host
    /// didn't run, from this thread's own schedstat.
    /// D227: a PG is scrubbed deep once its last deep scrub is
    /// `deep_every` intervals old (half an interval early), and at once
    /// when it never was.
    #[test]
    fn deep_scrub_is_due_by_the_records() {
        use super::deep_due;
        let day = std::time::Duration::from_secs(86_400);
        let now = 100 * 86_400;
        assert!(deep_due(0, now, day, 7));
        assert!(!deep_due(now - 6 * 86_400, now, day, 7));
        assert!(deep_due(now - 6 * 86_400 - 43_200, now, day, 7));
        assert!(deep_due(now - 7 * 86_400, now, day, 7));
        assert!(
            deep_due(now - 86_400 + 600, now, day, 1),
            "every scrub deep"
        );
        assert!(!deep_due(now, now, day, 7));
    }

    /// #804: a pass takes the interval, not the interval and every scrub's
    /// time, as long as the scrubs fit in it; and a device that fell
    /// behind catches up, on one interval at most.
    #[test]
    fn scrubs_keep_to_the_interval_whatever_they_take() {
        use super::ScrubPace;
        use std::time::{Duration, Instant};
        let hour = Duration::from_secs(3600);
        let (every, pgs) = (24 * hour, 104u32);
        let start = Instant::now() + 100 * hour;
        let pass = |pace: &mut ScrubPace, now: &mut Instant, scrub: Duration| {
            let mut most = Duration::ZERO;
            for _ in 0..pgs {
                let wait = pace.wait(*now, every / pgs, every);
                most = most.max(wait);
                *now += wait + scrub;
            }
            most
        };
        let near = |a: Instant, b: Instant| {
            a.saturating_duration_since(b)
                .max(b.saturating_duration_since(a))
                < Duration::from_secs(1)
        };
        // 104 PGs of 10 minutes each: 17 hours of scrubs in 24.
        let ten = Duration::from_secs(600);
        let (mut pace, mut now) = (ScrubPace::new(start), start);
        for n in 1..=3 {
            let most = pass(&mut pace, &mut now, ten);
            assert!(near(now, start + n * every + ten), "pass {n}");
            assert!(most <= every / pgs, "spread out: {most:?}");
        }
        // Scrubs of 40 minutes don't fit: back to back, 69 hours.
        let began = now;
        assert!(pass(&mut pace, &mut now, 4 * ten) <= every / pgs);
        assert!(now - began > 69 * hour);
        // Short again: a day's worth is caught up on, not two.
        let late = now;
        assert_eq!(
            pass(&mut pace, &mut now, Duration::from_secs(1)),
            Duration::ZERO
        );
        assert!(now - late < hour, "one pass back to back");
        assert!(pass(&mut pace, &mut now, Duration::from_secs(1)) > Duration::ZERO);
        assert!(now - late > 23 * hour, "then spread out again");
    }

    /// #793: after where the time went, what it went on.
    #[test]
    fn a_hold_says_what_the_thread_did() {
        use super::held_doing;
        use hyperstor_engine::work::Work;
        use hyperstor_reactor::ThreadUsage;
        let ms = std::time::Duration::from_millis;
        assert_eq!(
            held_doing(&ThreadUsage::default(), &Work::default()),
            "; CPU 0 ms in the program, 0 ms in the kernel"
        );
        let usage = ThreadUsage {
            user: ms(210),
            kernel: ms(40),
            faults: 9,
            read_faults: 1,
        };
        let work = Work {
            lookups: 5,
            taken: 4,
            evicted: 3,
            passed: 70_000,
            staged: 9000,
            staging: ms(90),
        };
        assert_eq!(
            held_doing(&usage, &work),
            "; CPU 210 ms in the program, 40 ms in the kernel; \
             10 page fault(s), 1 read from a device; \
             index pages: 5 found in the cache, 4 taken in, 3 evicted after passing 70000; \
             checkpoints started in 90 ms with 9000 page(s)"
        );
    }

    #[test]
    fn a_hold_says_where_the_time_went() {
        use super::{held_by, parse_sched, thread_sched};
        use std::time::{Duration, Instant};
        let ms = Duration::from_millis;
        assert_eq!(
            parse_sched("3424870 1000000 7\n"),
            Some((Duration::from_nanos(3424870), ms(1)))
        );
        assert_eq!(parse_sched(""), None);
        let site = std::panic::Location::caller();
        let slowest = hyperstor_reactor::Slowest {
            poll: Some((ms(2), site)),
            enter: ms(1),
        };
        assert_eq!(
            held_by(ms(180), Some((ms(5), ms(160))), &slowest),
            format!(
                "on a CPU 5 ms, waiting for one 160 ms, off one 15 ms; \
                 longest poll 2 ms, of a task spawned at {}:{}; longest io_uring_enter 1 ms",
                site.file(),
                site.line()
            )
        );
        assert_eq!(
            held_by(ms(180), None, &Default::default()),
            "longest io_uring_enter 0 ms"
        );
        // Asleep, then busy: the thread's own times tell them apart.
        let f = std::fs::File::open("/proc/thread-self/schedstat").unwrap();
        let a = thread_sched(&f).unwrap();
        std::thread::sleep(ms(50));
        let b = thread_sched(&f).unwrap();
        let t = Instant::now();
        while t.elapsed() < ms(50) {
            std::hint::spin_loop();
        }
        let c = thread_sched(&f).unwrap();
        assert!(b.0 - a.0 < ms(10), "asleep: {a:?} {b:?}");
        assert!(c.0 - b.0 + (c.1 - b.1) >= ms(45), "busy: {b:?} {c:?}");
    }

    /// D177: a copy is a stray only off both sets of a PG that is clean
    /// with every member live; a PG the map lacks is left alone.
    #[test]
    fn a_copy_is_dropped_only_when_its_pg_is_clean_elsewhere() {
        use super::is_stray;
        use hyperstor_meta::{ClusterMap, replicated_pool};
        let mut m = ClusterMap::new(1);
        for n in 0..5 {
            m.add_node(n, &[format!("127.0.0.1:{}", 7000 + n).parse().unwrap()], 0);
        }
        m.add_pool(replicated_pool(1, "vol", 3, 8));
        m.recompute();
        let (pg, members) = m
            .pgs
            .iter()
            .find(|(k, _)| k.0 == 1)
            .map(|(k, p)| (k.1, p.acting.clone()))
            .unwrap();
        let others: Vec<u32> = (0..5)
            .map(|n| n * 1000)
            .filter(|d| !members.contains(d))
            .collect();
        let (a, b) = (others[0], others[1]);
        let epoch = m.pg(1, pg).unwrap().epoch;
        assert_eq!(is_stray(&m, a, 1, pg), Some(epoch), "off the PG, clean");
        assert_eq!(is_stray(&m, members[0], 1, pg), None, "a member");
        assert_eq!(is_stray(&m, a, 1, 999), None, "a PG the map lacks");
        let mut gone = m.clone();
        gone.delete_pool(1);
        assert_eq!(
            is_stray(&gone, members[0], 1, pg),
            Some(0),
            "a deleted pool's"
        );
        // A removed device keeps what it holds (D186).
        let mut removed = m.clone();
        removed.remove_device(a);
        assert_eq!(is_stray(&removed, a, 1, pg), None, "a removed device's");
        // Backfilling to `a` (up isn't acting): `b` keeps its copy, as does
        // the member leaving up but still acting.
        m.pgs.get_mut(&(1, pg)).unwrap().up[0] = a;
        assert_eq!(is_stray(&m, b, 1, pg), None, "not clean");
        assert_eq!(is_stray(&m, members[0], 1, pg), None, "still acting");
        let p = m.pgs.get_mut(&(1, pg)).unwrap();
        p.up = p.acting.clone();
        // A member down: a copy elsewhere may be needed back.
        m.nodes.get_mut(&(members[1] / 1000)).unwrap().up = false;
        assert_eq!(is_stray(&m, b, 1, pg), None, "a member down");
    }

    /// §27.5, D173: splitting a PG moves each object that belongs to its
    /// new sibling (by `key_pg`, as clients route) to the sibling's key,
    /// data, attributes and key–value table with it; the others stay;
    /// asking again finds nothing to do.
    #[test]
    fn a_pg_splits_into_itself_and_its_sibling() {
        use super::{BlockDev, DeviceConfig, MemDev, Namespace, ObjKey, Op, OpList, split_lists};
        use hyperstor_placement::key_pg;
        use std::sync::Arc;
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(64 << 20));
        hyperstor_engine::format(
            &dev,
            &DeviceConfig {
                device_id: 1,
                shards: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let mut sh = hyperstor_engine::open(&dev).unwrap().1.pop().unwrap();
        let (pool, old, new) = (1, 8, 16);
        // Volume chunks (lineage, chunk, branch) and named objects, all of
        // PG 3 under 8 PGs.
        let mut keys = Vec::new();
        for i in 0u64..4000 {
            let (ns, name) = if i % 3 == 0 {
                (Namespace::Meta, format!("header-{i}").into_bytes())
            } else {
                let mut n = (i as u128 * 7919).to_be_bytes().to_vec();
                n.extend_from_slice(&(i * 13).to_be_bytes());
                if i % 3 == 2 {
                    n.extend_from_slice(&2u32.to_be_bytes());
                }
                (Namespace::Vol, n)
            };
            if key_pg(ns as u8, &name, old) == 3 {
                keys.push(ObjKey::new(pool, 3, ns, name, i % 2));
            }
        }
        for k in &keys {
            let ops = vec![
                Op::Write {
                    off: 0,
                    data: vec![k.name[0]; 4096].into(),
                    crcs: None,
                },
                Op::SetAttr(b"a".to_vec(), k.name.clone()),
                Op::KvPut(b"k".to_vec(), k.name.clone()),
            ];
            sh.commit(vec![OpList {
                key: k.clone(),
                ops,
            }])
            .unwrap();
        }
        // A newer copy at one new key already (backfill to a device that
        // missed the split): the old one is dropped, not moved over it.
        let newer = keys
            .iter()
            .find(|k| key_pg(k.ns as u8, &k.name, new) != 3)
            .unwrap()
            .clone();
        let at = ObjKey {
            pg: 3 + old,
            ..newer.clone()
        };
        let ops = vec![
            Op::Write {
                off: 0,
                data: vec![7; 4096].into(),
                crcs: None,
            },
            Op::SetAttr(b"a".to_vec(), newer.name.clone()),
            Op::KvPut(b"k".to_vec(), newer.name.clone()),
        ];
        sh.commit(vec![OpList { key: at, ops }]).unwrap();
        let lists = split_lists(&sh, pool, 3, new);
        let moved = lists.len();
        assert!(
            moved > keys.len() / 4 && moved < keys.len() * 3 / 4,
            "{moved} of {}",
            keys.len()
        );
        // Each a move to the sibling, but the one dropped in PG 3.
        assert!(
            lists
                .iter()
                .all(|l| l.key.pg == 3 + old || (l.key == newer && l.ops == [Op::Delete]))
        );
        for r in sh.commit(lists).unwrap() {
            r.unwrap();
        }
        assert!(split_lists(&sh, pool, 3, new).is_empty(), "split already");
        for k in &keys {
            let to = key_pg(k.ns as u8, &k.name, new);
            assert!(to == 3 || to == 3 + old);
            let at = ObjKey {
                pg: to,
                ..k.clone()
            };
            let other = ObjKey {
                pg: 3 + old - to + 3,
                ..k.clone()
            };
            assert!(sh.stat(&other).is_none(), "{k:?} in one PG only");
            let fill = if *k == newer { 7 } else { k.name[0] };
            assert_eq!(sh.read(&at, 0, 4096).unwrap()[0], fill);
            assert_eq!(sh.attrs(&at).unwrap()[&b"a"[..]], k.name);
            assert_eq!(sh.kv_get(&at, b"k"), Some(&k.name[..]));
        }
        assert_eq!(sh.list_pg(pool, 3 + old).len(), moved);
    }

    /// D168: hyperstord formats a blank file, never a blank block device;
    /// and a block device is what DeviceSpec says it is.
    #[test]
    fn only_files_are_formatted_by_the_node() {
        use super::{BlockDev, DeviceSpec, EngineError, MemDev, format_blank};
        use std::sync::Arc;
        let blank = || -> Arc<dyn BlockDev> { Arc::new(MemDev::new(64 << 20)) };
        let d = blank();
        let e = format_blank(&d, 1002, 7, false).unwrap_err();
        assert!(e.contains("hyperstor-install format-device"), "{e}");
        assert!(
            matches!(
                hyperstor_engine::device_info(&d),
                Err(EngineError::NotFormatted)
            ),
            "nothing written"
        );
        let d = blank();
        format_blank(&d, 1002, 7, true).unwrap();
        let i = hyperstor_engine::device_info(&d).unwrap();
        assert_eq!((i.device_id, i.cluster_id), (1002, 7));
        let file = DeviceSpec::File {
            path: std::env::temp_dir().join("hs-no-such-file"),
            bytes: 0,
            direct: false,
            uring: false,
        };
        assert!(file.formats_itself(), "a file not made yet is a file");
        assert_eq!(file.kind(), hyperstor_meta::DeviceKind::File);
        let nvme = std::fs::read_dir("/sys/class/block").ok().and_then(|d| {
            d.filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .find(|n| {
                    // A namespace with a /dev node (not a hidden path of
                    // one controller, nvmeXcYnZ).
                    n.starts_with("nvme")
                        && !n.contains(['p', 'c'])
                        && std::path::Path::new(&format!("/dev/{n}")).exists()
                })
        });
        if let Some(n) = nvme {
            let dev = DeviceSpec::File {
                path: format!("/dev/{n}").into(),
                bytes: 0,
                direct: false,
                uring: false,
            };
            assert_eq!(dev.kind(), hyperstor_meta::DeviceKind::Nvme, "{n}");
        }
        if std::path::Path::new("/dev/loop0").exists() {
            let block = DeviceSpec::File {
                path: "/dev/loop0".into(),
                bytes: 0,
                direct: false,
                uring: false,
            };
            assert!(!block.formats_itself());
        }
    }

    #[test]
    fn a_full_shard_is_answered_no_space() {
        use super::{Code, OpError, commit_code};
        assert_eq!(commit_code(&OpError::NoSpace.to_string()), Code::NoSpace);
        assert_eq!(commit_code("I/O error: boom"), Code::Io);
    }

    #[test]
    fn a_damaged_copy_is_repaired_from_the_sound_ones_without_a_majority() {
        use super::DAMAGED;
        use hyperstor_engine::{Namespace, ObjKey};
        use std::collections::HashMap;
        let k = ObjKey::new(3, 188, Namespace::Vol, b"chunk".to_vec(), 1);
        let t = |ds: &[Option<u64>]| -> Vec<HashMap<ObjKey, u64>> {
            ds.iter()
                .map(|d| {
                    d.map(|d| HashMap::from([(k.clone(), d)]))
                        .unwrap_or_default()
                })
                .collect()
        };
        let v = |ds: &[Option<u64>]| super::scrub_verdict(&t(ds), &k);
        // Two copies: the replica's damaged, or this one's.
        assert_eq!(v(&[Some(7), Some(DAMAGED)]), Verdict::Repair(vec![1]));
        assert_eq!(
            v(&[Some(DAMAGED), Some(7)]),
            Verdict::Pull {
                from: 1,
                fix: vec![]
            }
        );
        // Three: two damaged, one sound.
        assert_eq!(
            v(&[Some(DAMAGED), Some(DAMAGED), Some(7)]),
            Verdict::Pull {
                from: 2,
                fix: vec![1]
            }
        );
        // Sound copies that differ, every copy damaged, or one missing:
        // nothing to go by.
        assert_eq!(v(&[Some(7), Some(8)]), Verdict::Unresolved);
        assert_eq!(v(&[Some(7), Some(8), Some(DAMAGED)]), Verdict::Unresolved);
        assert_eq!(v(&[Some(DAMAGED), Some(DAMAGED)]), Verdict::Unresolved);
        assert_eq!(v(&[None, Some(DAMAGED)]), Verdict::Unresolved);
        // A majority still decides as before.
        assert_eq!(
            v(&[Some(7), Some(7), Some(DAMAGED)]),
            Verdict::Repair(vec![2])
        );
    }

    #[test]
    fn an_unresolved_volume_chunk_is_named_by_lineage_and_chunk() {
        use hyperstor_engine::{Namespace, ObjKey};
        let name = hyperstor_client::chunk_name(0xab << 64 | 0xcd, 37);
        let k = ObjKey::new(3, 188, Namespace::Vol, name, 1);
        assert_eq!(
            super::chunk_of(&k),
            ", lineage 00000000000000ab00000000000000cd chunk 37"
        );
        let other = ObjKey::new(3, 188, Namespace::Internal, b"x".to_vec(), 0);
        assert_eq!(super::chunk_of(&other), "");
    }

    #[test]
    fn scrub_repairs_only_from_a_majority() {
        assert_eq!(verdict(&[Some(1), Some(1), Some(1)]), Verdict::Agree);
        assert_eq!(verdict(&[None, None]), Verdict::Agree);
        // The primary and one other outvote the third, missing or not.
        assert_eq!(
            verdict(&[Some(1), Some(2), Some(1)]),
            Verdict::Repair(vec![1])
        );
        assert_eq!(verdict(&[Some(1), Some(1), None]), Verdict::Repair(vec![2]));
        // An object only the primary lacks is deleted only if a majority
        // lacks it too.
        assert_eq!(verdict(&[None, None, Some(3)]), Verdict::Repair(vec![2]));
        // The primary outvoted: it pulls the majority's copy.
        assert_eq!(
            verdict(&[Some(1), Some(2), Some(2)]),
            Verdict::Pull {
                from: 1,
                fix: vec![]
            }
        );
        assert_eq!(
            verdict(&[Some(1), None, Some(2), Some(2), Some(2)]),
            Verdict::Pull {
                from: 2,
                fix: vec![1]
            }
        );
        assert_eq!(
            verdict(&[Some(5), None, None]),
            Verdict::Pull {
                from: 1,
                fix: vec![]
            }
        );
        // No majority: report, don't guess.
        assert_eq!(verdict(&[Some(1), Some(2)]), Verdict::Unresolved);
        assert_eq!(verdict(&[Some(1), Some(2), Some(3)]), Verdict::Unresolved);
    }
}
