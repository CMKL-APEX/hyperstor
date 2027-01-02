//! The client library (spec/10-volumes.md §10.1).
//!
//! A [`Client`] holds the cluster map and connections to storage reactors.
//! Volume I/O is split at chunk boundaries; each piece goes to its PG's
//! primary, all pieces in parallel. A `StaleMap` or `NotPrimary` answer, or
//! a broken connection, refreshes the map and retries.

pub use hyperstor_rpc as rpc;

pub mod cache;
pub mod copy;
pub mod snapshot;
pub mod trash;
pub mod volume;

use hyperstor_map::ClusterMap;
use hyperstor_proto::{Code, Msg, Target, VERSION, WireKey, WireRef, block_crcs, verify_crcs};
use hyperstor_reactor::spawn;
use hyperstor_reactor::time::sleep;
use rpc::stage::{self, Stage};
use rpc::{Conn, RpcError};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;
use thiserror::Error;

/// Namespace of volume chunks (matches `hyperstor_engine::Namespace::Vol`).
pub const NS_VOL: u8 = hyperstor_placement::NS_VOL;
/// `.meta` objects: headers, lineages, directories, groups (06-metadata.md §4.2).
pub const NS_META: u8 = 3;
pub(crate) const BLOCK: u64 = 4096;

/// What an empty device answers to a read, for a cache PG waiting for its
/// down member (D189): a miss for a plain read, zeros from no version for
/// a volume's, nothing found. None: not a read.
fn empty_answer(msg: &Msg) -> Option<Result<rpc::Reply, ClientError>> {
    let none = |len: u64| vec![(u32::MAX, 0u64); len.div_ceil(BLOCK) as usize];
    Some(match msg {
        Msg::Read { to, .. } => Err(ClientError::Server {
            code: Code::NotFound,
            detail: format!(
                "not in the cache: PG {}.{} waits for its device",
                to.pool, to.pg
            ),
        }),
        Msg::ReadAt { len, .. } => {
            let data = vec![0; *len as usize];
            Ok((
                Msg::ReadAtOk {
                    crcs: block_crcs(&data),
                    sources: none(*len),
                },
                data,
            ))
        }
        Msg::Sources { len, .. } => Ok((
            Msg::ReadAtOk {
                crcs: Vec::new(),
                sources: none(*len),
            },
            Vec::new(),
        )),
        Msg::Lookup { .. } => Ok((Msg::LookupOk { found: false }, Vec::new())),
        Msg::Versions { .. } => Ok((
            Msg::VersionsOk {
                versions: Vec::new(),
            },
            Vec::new(),
        )),
        _ => return None,
    })
}
/// Tries of a request to a PG's primary that fail other than by the
/// primary answering it can't serve the PG yet (no primary in the map,
/// no connection): at 10 ms more each time, about 1.9 s in all.
const RETRIES: usize = 20;

/// How long a request is tried again while the PG's primary answers it
/// can't serve it yet (`Unavailable`, `StaleMap`, `NotPrimary`): a PG
/// splitting, fenced for a map change, or a map the client hasn't got.
/// Each lasts a few commits, which a slow or busy device can stretch past
/// RETRIES's 1.9 s; a guest then sees a pause rather than an I/O error
/// (D296).
const BUSY_WAIT: Duration = Duration::from_secs(30);

/// How long a connect to a map service member may take: well under the
/// leader's liveness timeout (0.8 s, D48), so a storage node whose
/// heartbeat tries a member whose host is gone still reaches another in
/// time (#421). A member's connect is answered in a round trip.
pub const MEMBER_CONNECT_TIMEOUT: Duration = Duration::from_millis(300);

/// A member that didn't answer is skipped for this long, doubled for each
/// failure in a row up to [`MEMBER_BACKOFF_MAX`] (#421).
const MEMBER_BACKOFF: Duration = Duration::from_secs(1);
const MEMBER_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// What a client knows of one map service member's answers.
#[derive(Debug, Clone, Copy, Default)]
struct MemberHealth {
    /// Failures in a row since it last answered.
    failures: u32,
    /// Skipped until then, unless no member is left to try.
    skip_until: Option<std::time::Instant>,
    /// When it last answered.
    answered: Option<std::time::Instant>,
}

/// How long a member is skipped after `failures` (at least 1) in a row.
fn member_backoff(failures: u32) -> Duration {
    MEMBER_BACKOFF
        .saturating_mul(1 << failures.saturating_sub(1).min(5))
        .min(MEMBER_BACKOFF_MAX)
}

/// Which of `members` to try, starting at `from`: the first not backing
/// off; if every one is, the one that answered last (a member whose host
/// is gone never has), else `from`.
fn pick_member(
    members: &[SocketAddr],
    from: usize,
    health: &HashMap<SocketAddr, MemberHealth>,
    now: std::time::Instant,
) -> usize {
    let n = members.len();
    let skipped = |a: &SocketAddr| {
        health
            .get(a)
            .and_then(|h| h.skip_until)
            .is_some_and(|t| t > now)
    };
    if let Some(i) = (0..n)
        .map(|k| (from + k) % n)
        .find(|&i| !skipped(&members[i]))
    {
        return i;
    }
    (0..n)
        .filter_map(|i| health.get(&members[i])?.answered.map(|t| (t, i)))
        .max()
        .map_or(from % n, |(_, i)| i)
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ClientError {
    #[error("rpc: {0}")]
    Rpc(#[from] RpcError),
    #[error("server error {code:?}: {detail}")]
    Server { code: Code, detail: String },
    #[error(
        "the storage node at {addr} speaks protocol {has}, and this needs {needs}: upgrade it first"
    )]
    OldPeer {
        addr: std::net::SocketAddr,
        has: u16,
        needs: u16,
    },
    #[error("unknown pool {0}")]
    NoPool(u32),
    #[error("offset or length not a multiple of 4096")]
    Unaligned,
    #[error("PG {0}.{1} has no primary")]
    NoPrimary(u32, u32),
    #[error("data checksum mismatch")]
    Checksum,
    #[error("gave up after {0} attempts: {1}")]
    Exhausted(usize, String),
    #[error("no volume {0:032x}")]
    NoVolume(u128),
    #[error("volume {0:032x} exists")]
    VolumeExists(u128),
    #[error("volumes don't shrink: {have} bytes, asked for {want}")]
    Shrink { have: u64, want: u64 },
    #[error("bad volume request: {0}")]
    BadVolume(String),
    #[error(
        "the volume is attached by {label:?} under lease {holder:016x} for {remaining_ms} ms more"
    )]
    LeaseHeld {
        holder: u64,
        delegates: Vec<u64>,
        remaining_ms: u32,
        /// The holder's label (D153).
        label: String,
    },
    #[error("the lease on volume {0:032x} is lost")]
    LeaseLost(u128),
    #[error("volume {0:032x} is attached")]
    VolumeAttached(u128),
    #[error("no snapshot at epoch {0}")]
    NoSnapshot(u64),
    #[error("the snapshot at epoch {0} has clones (or a rollback) that depend on it")]
    SnapshotInUse(u64),
    #[error("{0}")]
    Refused(String),
}

impl ClientError {
    /// Whether the cluster can't serve the request now, though it may
    /// again (D354): no primary for its PG, the client's tries used up,
    /// nodes or the map service unreachable, the PG busy past the client's
    /// own wait (D296). Front ends hold such requests (`--hold-outage`); a
    /// lost lease, a fence, a blocklist, a bad checksum or a bad request
    /// are not this.
    pub fn is_outage(&self) -> bool {
        matches!(
            self,
            ClientError::Server {
                code: Code::Unavailable | Code::StaleMap | Code::NotPrimary,
                ..
            } | ClientError::Rpc(_)
                | ClientError::Exhausted(..)
                | ClientError::NoPrimary(..)
        )
    }
}

/// The name of a volume chunk object: lineage then chunk index.
pub fn chunk_name(lineage: u128, chunk: u64) -> Vec<u8> {
    let mut n = lineage.to_be_bytes().to_vec();
    n.extend_from_slice(&chunk.to_be_bytes());
    n
}

/// The name of a chunk's versions in `branch` (08-engine.md §7.2): the chunk
/// name, then the branch (big-endian), except for branch 0, which keeps
/// the chunk name alone, as volumes had before branches.
pub fn branch_name(chunk: &[u8], branch: u32) -> Vec<u8> {
    let mut n = chunk.to_vec();
    if branch != 0 {
        n.extend_from_slice(&branch.to_be_bytes());
    }
    n
}

/// Where a request goes: a volume's chunk, or a named object (`.meta`).
#[derive(Clone, Copy)]
pub(crate) enum Route<'a> {
    /// A volume chunk's version: the chunk's name in `branch`, at `epoch`.
    Chunk {
        lineage: u128,
        chunk: u64,
        branch: u32,
        epoch: u64,
    },
    Object {
        ns: u8,
        name: &'a [u8],
    },
    /// A file chunk's version (D508): its name, at `epoch`.
    File {
        name: &'a [u8],
        epoch: u64,
    },
}

/// A request's payload: copied into its frame, or `buf[range]` sent as it
/// is when large ([`rpc::Frame::part`]).
enum Payload<'a> {
    Copy(&'a [u8]),
    Part(&'a hyperstor_codec::IoBuf, std::ops::Range<usize>),
}

/// The PG of a named object: by a hash of its name.
pub use hyperstor_placement::object_pg;

/// A connection to the cluster.
pub struct Client {
    /// The map service's members (04-decisions.md D72).
    members: RefCell<Vec<SocketAddr>>,
    /// The member believed to lead, an index into `members`.
    leader: std::cell::Cell<usize>,
    /// Transactions waiting for timestamps (D428).
    stamps: Rc<RefCell<Stamps>>,
    /// Each member's recent answers: one that doesn't answer is skipped
    /// for a while (#421).
    member_health: RefCell<HashMap<SocketAddr, MemberHealth>>,
    map: RefCell<Rc<ClusterMap>>,
    conns: rpc::Pool,
    /// Volumes attached through this client, whose leases it renews
    /// (`volume`), and whether the renewing task runs.
    attached: RefCell<HashMap<u128, std::rc::Weak<volume::Attached>>>,
    renewing: std::cell::Cell<bool>,
    /// Blocks of versions that can't change, for every volume this client
    /// serves (D102).
    pub(crate) cache: RefCell<cache::ReadCache>,
    /// Reads a leased volume served from cached references alone, with
    /// no trip to a primary (D505).
    pub(crate) ref_hits: Cell<u64>,
    /// Content objects read from a member other than the primary (D505).
    member_reads: Cell<u64>,
    pub id: u64,
    pub instance: u64,
    /// Recorded with every lease this client takes, for whoever finds the
    /// volume held (D153): `hyperstor-vhost` names its node, tools
    /// themselves.
    lease_label: RefCell<String>,
    /// The host it runs on, as it names itself (`--host`, D261), told to
    /// each peer that knows [`Msg::Host`]; empty: none.
    host: RefCell<String>,
    /// Its identity on the data path (D25, D373); None: it never asks
    /// for TLS.
    identity: RefCell<Option<rpc::TlsIdentity>>,
    /// The generation of the process's identity ([`process_identity`])
    /// `identity` is, while it follows it: renewed certificates reach new
    /// connections without a restart. 0: it doesn't follow it.
    follows: std::cell::Cell<u64>,
    /// The sealed capabilities it shows each storage node it connects to
    /// (D363), by lineage and branch.
    capabilities: RefCell<HashMap<(u128, u32), Vec<u8>>>,
    /// The data networks this client is on, in order (26-networks.md
    /// §29.5, D207): a device is reached at its endpoint on the first it
    /// has one on, else at its address.
    networks: RefCell<Vec<String>>,
    /// For choosing among a device's endpoints.
    rng: RefCell<rand::rngs::SmallRng>,
}

/// The identity every client made in this process starts with
/// ([`set_process_identity`]), the certificate it came from (PEM, empty
/// when given directly) and its generation, which each renewal taken in
/// ([`reload_process_identity`]) adds one to.
static PROCESS_IDENTITY: std::sync::RwLock<Option<(rpc::TlsIdentity, String, u64)>> =
    std::sync::RwLock::new(None);

/// Where [`load_process_identity`] read it: the directory and the names.
static IDENTITY_SOURCE: std::sync::OnceLock<(std::path::PathBuf, Vec<String>)> =
    std::sync::OnceLock::new();

/// How often [`follow_process_identity`] looks for a renewed certificate:
/// renewals come with a third of a certificate's life left (days), so
/// this only has to be well under that.
pub const IDENTITY_EVERY: Duration = Duration::from_secs(600);

/// Whether `map` has revoked the certificate a handshake showed (D384;
/// 30-data-path-tls.md §33.5).
pub fn cert_revoked(map: &ClusterMap, peer: &rpc::tls::Peer) -> bool {
    !map.revoked.is_empty()
        && map.cert_revoked(&peer.serial, &peer.who.uri(), peer.issued_unix, wall_unix())
}

/// Whether `c`'s peer authenticated with a certificate `map` has revoked
/// (D384). False for a peer that didn't authenticate.
pub fn peer_revoked(map: &ClusterMap, c: &Conn) -> bool {
    !map.revoked.is_empty()
        && c.peer_revoked(|serial, uri, issued| map.cert_revoked(serial, uri, issued, wall_unix()))
}

/// Whether `c`, a connection to `addr`, authenticated in plaintext from
/// before `map` encrypted sessions to that address (D405): a peer that
/// can keep one is called again. One whose peer can't (an older build)
/// stays as it is, in mode `allow`.
pub fn plaintext_from_before(map: &ClusterMap, addr: std::net::SocketAddr, c: &Conn) -> bool {
    !c.encrypted()
        && c.peer().is_some()
        && c.version() >= hyperstor_proto::ENCRYPT_VERSION
        && map.encrypts(addr.ip())
}

/// How long after a peer refused TLS, in mode `allow`, an idle bare
/// connection to it is made again (D562): a peer that is still in `off`
/// by its own map, or has no certificate, is asked at most this often.
pub const TLS_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether `c`, kept by a caller that can authenticate (`calling`), is
/// bare though it could now be authenticated, and is made again (D377,
/// D562). In `require` every bare one is: it is refused everything but
/// `Hello`, `Ping` and `StartTls`. In `allow`, an idle one to a peer that
/// speaks TLS, made while the caller's map said `off`, made without asking
/// (the caller had no identity yet), or refused at least [`TLS_RETRY`]
/// ago: a pool that requires capabilities serves the cluster's services
/// only what a certificate's role allows (D479). Never in `off`.
pub fn bare_from_before(map: &ClusterMap, c: &Conn, calling: bool) -> bool {
    if !calling || c.peer().is_some() {
        return false;
    }
    match map.data_tls {
        hyperstor_map::DataTls::Off => false,
        hyperstor_map::DataTls::Require => true,
        hyperstor_map::DataTls::Allow => {
            // One that said no `Hello` (made in `off`) learns what its
            // peer speaks by being made again.
            (c.version() == 0 || c.version() >= hyperstor_proto::TLS_VERSION)
                && c.pending() == 0
                && (c.opened_off() || !c.tls_asked() || c.age() >= TLS_RETRY)
        }
    }
}

/// The class of a session to or from `ip` where `map` lets it move to
/// RDMA (13-protocol.md §13.2; [`ClusterMap::rdma`]): its network's
/// fabric, and its traffic class there (D31): on InfiniBand its
/// service level, on RoCE its DSCP value and priority. None where it
/// stays on TCP.
pub fn rdma_class(map: &ClusterMap, ip: std::net::IpAddr) -> Option<rpc::verbs::Class> {
    map.rdma(ip).map(|to| match to {
        hyperstor_map::Rdma::Ib { service_level } => rpc::verbs::Class::Ib { service_level },
        hyperstor_map::Rdma::Roce {
            dscp,
            priority,
            subnet,
        } => rpc::verbs::Class::Roce {
            dscp,
            priority,
            subnet,
        },
    })
}

/// Whether `c`, a connection to `addr`, was opened under another say of
/// the map for that address than `map`'s ([`rdma_class`]): its network
/// began or stopped listing `ib` or `roce`, or its service level changed. It is
/// made again, once for each change: a session that can't move (an end
/// without a port there, an encrypted one) is then on TCP again, opened
/// under the new say.
pub fn rdma_from_before(map: &ClusterMap, addr: std::net::SocketAddr, c: &Conn) -> bool {
    c.opened_for() != rdma_class(map, addr.ip())
}

/// What a caller gets instead of a connection to a peer whose certificate
/// is revoked; the connection is dropped.
pub fn refuse_revoked(c: &Conn, addr: std::net::SocketAddr) -> RpcError {
    c.kill();
    RpcError::Protocol(format!("{addr} shows a revoked certificate"))
}

/// Whether `peer` may send `msg` (D377; 30-data-path-tls.md §33.5), or
/// why not. `peer` is who the connection's caller proved to be, None if
/// it didn't; `require` is the cluster's mode.
///
/// - Before the handshake: `Hello`, `Ping` and `StartTls`, and in mode
///   `allow` everything, as before authentication (a migration state).
/// - `host`, `s3`, `fsmeta`, `admin` and `mgmt` certificates send
///   clients' messages only: a metadata server is a client of the
///   key–value store and blocklists clients (D476). `mgmt` because a
///   management client moves volume data with its own certificate today
///   (`hsctl write-volume`, glidex's image import); see I451.
/// - A `node` certificate sends those and nodes' messages, its reports
///   only as its own node: a report's node, or its device's node by
///   `map`, must be the certificate's.
/// - A `meta` certificate sends everything: the map service's messages,
///   and a node's, for a member's storage node that still shows the
///   member's certificate (D378).
/// - The host a `host` certificate names (`Host`, D261) must be its own.
/// - `metrics` and `orchestrator` certificates have no business on the
///   data path.
pub fn may_send(
    require: bool,
    peer: Option<&rpc::Identity>,
    msg: &Msg,
    map: &ClusterMap,
) -> Result<(), String> {
    use hyperstor_proto::{Claim, Sender};
    use rpc::Role;
    let sender = msg.sender();
    if sender == Sender::Any {
        return Ok(());
    }
    let Some(who) = peer else {
        return if require {
            Err("the cluster requires authenticated connections (data-tls require): this one showed no certificate".into())
        } else {
            Ok(())
        };
    };
    let allowed = match sender {
        Sender::Any => true,
        Sender::Client => matches!(
            who.role,
            Role::Host
                | Role::S3
                | Role::Fsmeta
                | Role::Admin
                | Role::Mgmt
                | Role::Node
                | Role::Meta
        ),
        Sender::Node | Sender::NodeOrMeta => matches!(who.role, Role::Node | Role::Meta),
        Sender::Meta => who.role == Role::Meta,
        Sender::Fsmeta => who.role == Role::Fsmeta,
        Sender::FsmetaOrMeta => matches!(who.role, Role::Fsmeta | Role::Meta),
    };
    if !allowed {
        return Err(format!(
            "a {} certificate ({}) may not send this",
            who.role.as_str(),
            who.uri()
        ));
    }
    if who.role == Role::Node
        && let Some(claim) = msg.claim()
    {
        let node = match claim {
            Claim::Node(n) => Some(n),
            // A device the map doesn't know belongs to no node yet:
            // whatever is said of it changes nothing.
            Claim::Device(d) => match map.devices.get(&d) {
                Some(d) => Some(d.node),
                None => return Ok(()),
            },
        };
        if node.map(|n| n.to_string()).as_deref() != Some(who.id.as_str()) {
            return Err(format!(
                "{} may not report as node {}",
                who.uri(),
                node.map_or("?".into(), |n| n.to_string())
            ));
        }
    }
    // A metadata server heartbeats as its certificate's id (D475).
    if let Msg::FsHeartbeat { id, .. } = msg
        && *id != who.id
    {
        return Err(format!(
            "{} may not heartbeat as metadata server {id:?}",
            who.uri()
        ));
    }
    if who.role == Role::Host
        && let Msg::Host { name } = msg
        && *name != who.id
    {
        return Err(format!(
            "{} may not name itself host {name:?}: a host's name is its certificate's",
            who.uri()
        ));
    }
    Ok(())
}

/// Whether the peer a caller reached at `addr` is who the map says is
/// there (D377), or why not: at a device's address its node, elsewhere
/// the map service. A member's certificate is accepted at a device's
/// address too, for a member's storage node that still shows it (D378).
/// A peer that didn't authenticate passes: the mode decides whether it
/// is used.
pub fn expected_peer(
    map: &ClusterMap,
    addr: std::net::SocketAddr,
    c: &Conn,
) -> Result<(), RpcError> {
    use rpc::Role;
    let Some(who) = c.peer() else {
        return Ok(());
    };
    let device = map
        .devices
        .values()
        .find(|d| d.addr == addr)
        .map(|d| d.node)
        .or_else(|| {
            map.endpoints.iter().find_map(|(dev, nets)| {
                nets.iter()
                    .any(|(_, a)| *a == addr)
                    .then(|| map.devices.get(dev).map(|d| d.node))
                    .flatten()
            })
        });
    // A metadata server the map lists there (D475): its own certificate.
    let fsmeta = map
        .fsmeta
        .iter()
        .find(|(_, a)| **a == addr)
        .map(|(id, _)| id);
    let ok = match (device, fsmeta) {
        (Some(node), _) => {
            who.role == Role::Meta || (who.role == Role::Node && who.id == node.to_string())
        }
        (None, Some(id)) => who.role == Role::Fsmeta && who.id == *id,
        (None, None) => who.role == Role::Meta,
    };
    if ok {
        return Ok(());
    }
    c.kill();
    Err(RpcError::Protocol(format!(
        "{addr} is {}, not {}",
        who.uri(),
        match (device, fsmeta) {
            (Some(node), _) => format!("storage node {node}"),
            (None, Some(id)) => format!("metadata server {id}"),
            (None, None) => "the map service".into(),
        }
    )))
}

fn wall_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Gives this process its identity on the data path (D25, D373): every
/// [`Client`] made afterwards starts TLS with it where the peer does,
/// from its first connection. Set once, at start, by a service that was
/// given one (`--identity DIR`); a second call changes nothing (renewals
/// come through [`reload_process_identity`]).
pub fn set_process_identity(identity: rpc::TlsIdentity) {
    set_process_identity_from(identity, String::new());
}

fn set_process_identity_from(identity: rpc::TlsIdentity, chain: String) {
    let mut held = PROCESS_IDENTITY.write().unwrap_or_else(|e| e.into_inner());
    if held.is_none() {
        *held = Some((identity, chain, 1));
    }
}

/// Loads this process's identity from `dir` (the first of `names` there,
/// `hyperstor_pki::identity_files`) and sets it ([`set_process_identity`]).
/// Returns who it is.
pub fn load_process_identity(
    dir: &std::path::Path,
    names: &[&str],
) -> Result<rpc::Identity, String> {
    let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    let (chain, key, root) = hyperstor_pki::identity_files(dir, &names)?;
    let identity = rpc::TlsIdentity::from_pem(&chain, &key, &root)?;
    let who = identity.who.clone();
    let _ = IDENTITY_SOURCE.set((dir.to_path_buf(), names));
    set_process_identity_from(identity, chain);
    Ok(who)
}

/// The identity this process has now ([`set_process_identity`],
/// [`reload_process_identity`]), if any.
pub fn process_identity() -> Option<rpc::TlsIdentity> {
    let held = PROCESS_IDENTITY.read().unwrap_or_else(|e| e.into_inner());
    held.as_ref().map(|h| h.0.clone())
}

/// The generation of the process's identity: 0 without one, then one
/// more for each renewal taken in.
pub fn process_identity_generation() -> u64 {
    let held = PROCESS_IDENTITY.read().unwrap_or_else(|e| e.into_inner());
    held.as_ref().map_or(0, |h| h.2)
}

/// The generation of the process's identity if `identity` is it as it
/// is now, and so may follow it (what a storage node started with when
/// nothing else was given); 0 otherwise.
pub fn process_generation_of(identity: &rpc::TlsIdentity) -> u64 {
    let held = PROCESS_IDENTITY.read().unwrap_or_else(|e| e.into_inner());
    held.as_ref()
        .filter(|h| std::sync::Arc::ptr_eq(&h.0.caller, &identity.caller))
        .map_or(0, |h| h.2)
}

/// The process's identity and its generation, read together.
pub fn process_identity_now() -> Option<(rpc::TlsIdentity, u64)> {
    let held = PROCESS_IDENTITY.read().unwrap_or_else(|e| e.into_inner());
    held.as_ref().map(|h| (h.0.clone(), h.2))
}

/// Reads the process's identity again from where
/// [`load_process_identity`] found it, and takes it in if the
/// certificate there is another: renewed by the installer (D56), which
/// restarts no storage node or VM host for it. Clients and storage nodes
/// that follow it use it for each connection they make from then on;
/// connections open stay as they are. Whether it changed; an error, and
/// the identity kept, when the files can't be read or used.
pub fn reload_process_identity() -> Result<bool, String> {
    let Some((dir, names)) = IDENTITY_SOURCE.get() else {
        return Ok(false);
    };
    let (chain, key, root) = hyperstor_pki::identity_files(dir, names)?;
    {
        let held = PROCESS_IDENTITY.read().unwrap_or_else(|e| e.into_inner());
        if held.as_ref().is_some_and(|h| h.1 == chain) {
            return Ok(false);
        }
    }
    let identity = rpc::TlsIdentity::from_pem(&chain, &key, &root)?;
    let mut held = PROCESS_IDENTITY.write().unwrap_or_else(|e| e.into_inner());
    let generation = held.as_ref().map_or(0, |h| h.2) + 1;
    *held = Some((identity, chain, generation));
    Ok(true)
}

/// Looks for a renewed certificate every `every`, from a thread of its
/// own, for the life of the process ([`reload_process_identity`]); says
/// when it takes one in and when reading it starts or stops failing,
/// prefixed `name`.
pub fn follow_process_identity(name: &str, every: Duration) {
    let name = name.to_string();
    let _ = std::thread::Builder::new()
        .name("identity".into())
        .spawn(move || {
            let mut failing = false;
            loop {
                std::thread::sleep(every);
                match reload_process_identity() {
                    Ok(changed) => {
                        if changed {
                            let until = PROCESS_IDENTITY
                                .read()
                                .unwrap_or_else(|e| e.into_inner())
                                .as_ref()
                                .and_then(|h| hyperstor_pki::not_after(&h.1).ok())
                                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                                .map_or(0, |d| d.as_secs());
                            eprintln!(
                                "{name}: took in a renewed certificate, valid until {until} (Unix seconds)"
                            );
                        } else if failing {
                            eprintln!("{name}: its certificate reads again");
                        }
                        failing = false;
                    }
                    Err(e) if !failing => {
                        eprintln!("{name}: reading its certificate again: {e}");
                        failing = true;
                    }
                    Err(_) => {}
                }
            }
        });
}

/// `label` cut to [`hyperstor_proto::LABEL_MAX`] bytes, at a character
/// boundary.
pub fn cut_label(label: &str) -> String {
    let mut end = label.len().min(hyperstor_proto::LABEL_MAX);
    while !label.is_char_boundary(end) {
        end -= 1;
    }
    label[..end].to_string()
}

/// Eight bytes from the kernel's generator: lease identities, client
/// instances, and the nonces of pings (D379), which must not repeat.
///
/// Panics if the kernel gives none: a value left at zero would be a
/// nonce every caller shares. `getrandom` without flags fails only when
/// interrupted before the pool is ready, which is tried again.
/// How long [`Client::timestamp`] waits through an election.
pub const TIMESTAMP_WAIT: Duration = Duration::from_secs(10);

/// Callers waiting for timestamps ([`Client::timestamp`]).
#[derive(Default)]
struct Stamps {
    /// Whether a caller is asking the leader now.
    asking: bool,
    waiting: Vec<hyperstor_reactor::chan::OneSender<Stamp>>,
}

/// What a caller waiting for a timestamp is told.
enum Stamp {
    Got(u64),
    Failed(ClientError),
    /// Ask the leader: the caller that was asking is done.
    Ask,
}

/// The caller asking for timestamps: when it is done, or dropped, the
/// next caller waiting asks.
struct Asking(Rc<RefCell<Stamps>>);

impl Drop for Asking {
    fn drop(&mut self) {
        let mut s = self.0.borrow_mut();
        s.asking = false;
        while !s.waiting.is_empty() {
            let next = s.waiting.remove(0);
            if next.send(Stamp::Ask).is_ok() {
                s.asking = true;
                return;
            }
        }
    }
}

pub fn random_u64() -> u64 {
    let mut b = [0u8; 8];
    let mut have = 0;
    while have < b.len() {
        // SAFETY: getrandom writes at most `b.len() - have` bytes, into
        // the part of `b` from `have` on.
        let n = unsafe {
            libc::getrandom(
                b[have..].as_mut_ptr() as *mut libc::c_void,
                b.len() - have,
                0,
            )
        };
        if n > 0 {
            have += n as usize;
        } else if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
            panic!(
                "getrandom: {}: no random numbers from the kernel",
                std::io::Error::last_os_error()
            );
        }
    }
    u64::from_ne_bytes(b)
}

impl Client {
    /// Connects to the map service at `meta` and fetches the map.
    pub async fn connect(meta: SocketAddr, id: u64) -> Result<Rc<Client>, ClientError> {
        Self::connect_members(vec![meta], id).await
    }

    /// Connects to a map service of several members and fetches the map
    /// from any of them. Requests only the leader answers follow its
    /// redirects (04-decisions.md D72).
    pub async fn connect_members(
        members: Vec<SocketAddr>,
        id: u64,
    ) -> Result<Rc<Client>, ClientError> {
        Self::connect_members_as(members, id, random_u64().max(1)).await
    }

    /// [`Self::connect_members`] as client instance `instance` (never 0):
    /// for a process with a client on each of its reactors, all one
    /// instance to the cluster (04-decisions.md D291), so a blocklist entry
    /// for it fences them all.
    pub async fn connect_members_as(
        members: Vec<SocketAddr>,
        id: u64,
        instance: u64,
    ) -> Result<Rc<Client>, ClientError> {
        Self::connect_members_with(members, id, instance, process_identity()).await
    }

    /// With a payload region in the process (`hyperstor_codec::arena`):
    /// registers it on this reactor's RDMA device now, for each address
    /// of this host that reaches a storage node whose sessions move to
    /// queue pairs, so the first such session doesn't hold the reactor
    /// for it (`rpc::verbs::warm`). Nothing without a region. Every way
    /// of connecting ends here ([`Self::connect_members_with`]).
    fn warm(&self) {
        if rpc::verbs::region_bytes().is_none() {
            return;
        }
        let map = self.map();
        let nodes = map
            .devices
            .values()
            .map(|d| d.addr)
            .chain(map.endpoints.values().flatten().map(|(_, a)| *a));
        let mut warmed = Vec::new();
        for node in nodes.filter(|a| map.rdma(a.ip()).is_some()) {
            // This host's address on the way there: a UDP socket
            // connected to the node has it, and sends nothing.
            let any: std::net::SocketAddr = match node {
                std::net::SocketAddr::V4(_) => (std::net::Ipv4Addr::UNSPECIFIED, 0).into(),
                std::net::SocketAddr::V6(_) => (std::net::Ipv6Addr::UNSPECIFIED, 0).into(),
            };
            let local = std::net::UdpSocket::bind(any).and_then(|u| {
                u.connect(node)?;
                u.local_addr()
            });
            if let Ok(local) = local
                && !warmed.contains(&local.ip())
                && let Some(class) = rdma_class(&map, node.ip())
            {
                warmed.push(local.ip());
                rpc::verbs::warm(local.ip(), class, false);
            }
        }
    }

    /// [`Self::connect_members_as`] with `identity` from its first
    /// connection, the one the map comes over, in place of the process's
    /// ([`set_process_identity`]): for a storage node, whose certificate
    /// is its own, and which a cluster in mode `require` gives no map
    /// without (D377).
    pub async fn connect_members_with(
        members: Vec<SocketAddr>,
        id: u64,
        instance: u64,
        identity: Option<rpc::TlsIdentity>,
    ) -> Result<Rc<Client>, ClientError> {
        assert!(!members.is_empty(), "no map service members");
        assert!(instance != 0, "instance 0 is a storage node's peers'");
        let c = Rc::new(Client {
            members: RefCell::new(members),
            leader: std::cell::Cell::new(0),
            stamps: Rc::default(),
            member_health: RefCell::new(HashMap::new()),
            map: RefCell::new(Rc::new(ClusterMap::default())),
            conns: Default::default(),
            attached: RefCell::new(HashMap::new()),
            renewing: std::cell::Cell::new(false),
            cache: RefCell::new(cache::ReadCache::new(cache::DEFAULT_BYTES)),
            ref_hits: Cell::new(0),
            member_reads: Cell::new(0),
            id,
            // Never 0: storage nodes take 0 for peers, which are never
            // blocklisted.
            instance,
            lease_label: RefCell::new(String::new()),
            host: RefCell::new(String::new()),
            capabilities: RefCell::new(HashMap::new()),
            follows: std::cell::Cell::new(identity.as_ref().map_or(0, process_generation_of)),
            identity: RefCell::new(identity),
            networks: RefCell::new(Vec::new()),
            rng: RefCell::new(rand::SeedableRng::seed_from_u64(random_u64())),
        });
        c.refresh_map().await?;
        // Whoever connects, a client of the process's identity or one
        // with its own: a payload region is registered now, not by the
        // first session on queue pairs (I565).
        c.warm();
        Ok(c)
    }

    pub fn map(&self) -> Rc<ClusterMap> {
        self.map.borrow().clone()
    }

    /// The data networks this client reaches storage nodes on, in order
    /// (D207); none: devices' addresses.
    pub fn set_networks(&self, networks: Vec<String>) {
        *self.networks.borrow_mut() = networks;
    }

    /// Where to reach `device` in `map` for one request: among its
    /// endpoints on this client's first network that has any, by two
    /// random choices, weighted by their ports' weights, taking the one
    /// with fewer requests outstanding (D208); else its address.
    pub fn addr_of(&self, map: &ClusterMap, device: u32) -> Option<SocketAddr> {
        let addrs = map.weighted_addrs_on(device, &self.networks.borrow());
        if addrs.len() < 2 {
            return addrs.first().map(|(a, _)| *a);
        }
        let loads: Vec<hyperstor_fabric::path::PathLoad> = addrs
            .iter()
            .map(|(a, w)| hyperstor_fabric::path::PathLoad {
                weight: *w,
                bytes_in_flight: self.conns.pending(*a) as u64,
                rtt_us: 0,
            })
            .collect();
        let i = hyperstor_fabric::path::choose(&loads, &mut *self.rng.borrow_mut())?;
        Some(addrs[i].0)
    }

    /// The label recorded with the leases this client takes from now on
    /// (D153), cut to [`hyperstor_proto::LABEL_MAX`] bytes.
    pub fn set_lease_label(&self, label: &str) {
        *self.lease_label.borrow_mut() = cut_label(label);
    }

    pub fn lease_label(&self) -> String {
        self.lease_label.borrow().clone()
    }

    /// This machine's hostname, the default host name of `hyperstor-vhost`
    /// and `hyperstor-ublk` (D261); empty if it can't be read.
    pub fn this_host() -> String {
        std::fs::read_to_string("/proc/sys/kernel/hostname")
            .map(|h| h.trim().to_string())
            .unwrap_or_default()
    }

    /// The host this client names at each connection (D261): what a
    /// capability sealed for it must name.
    pub fn host(&self) -> String {
        self.host.borrow().clone()
    }

    /// The host this client names at each connection from now on (D261),
    /// for realm bindings (D259), cut to [`hyperstor_proto::LABEL_MAX`]
    /// bytes. Connections already open keep the name they gave.
    pub fn set_host(&self, host: &str) {
        *self.host.borrow_mut() = cut_label(host);
    }

    /// Takes the process's identity in, if it follows it and a renewal
    /// has come since ([`reload_process_identity`]): for the connection
    /// about to be made.
    fn follow_identity(&self) {
        let seen = self.follows.get();
        if seen == 0 || seen == process_identity_generation() {
            return;
        }
        if let Some((id, generation)) = process_identity_now() {
            *self.identity.borrow_mut() = Some(id);
            self.follows.set(generation);
        }
    }

    /// The identity its next connection starts TLS with, if any: the
    /// process's as renewed, while it follows it.
    pub fn identity(&self) -> Option<rpc::TlsIdentity> {
        self.follow_identity();
        self.identity.borrow().clone()
    }

    /// Gives the client its identity on the data path (D25, D373;
    /// 30-data-path-tls.md §33.3): each connection made from now on
    /// starts TLS with it where the peer does. The connections open now,
    /// made without it (the one the map came over, at least), are closed,
    /// so the next request on each makes a new one: call it before any
    /// I/O is under way.
    pub fn set_identity(&self, identity: rpc::TlsIdentity) {
        self.follows.set(0);
        *self.identity.borrow_mut() = Some(identity);
        for c in self.conns.conns() {
            c.kill();
        }
    }

    /// Shows `sealed`, a capability for `branch` of `lineage` (D363;
    /// 29-hsfs.md §32.6), on every connection open now and every one made
    /// later, in place of the one shown before for that branch: how a
    /// renewed capability reaches the nodes. Pools that require
    /// capabilities (D371) serve the client that branch's chunks from
    /// then on. A node that refuses it (it holds no key yet, or the
    /// capability names another client or host) refuses the requests too,
    /// and says why there.
    pub async fn show_capability(&self, lineage: u128, branch: u32, sealed: Vec<u8>) {
        self.capabilities
            .borrow_mut()
            .insert((lineage, branch), sealed.clone());
        let msg = Msg::Capability { sealed };
        for c in self.conns.conns() {
            if c.version() >= hyperstor_proto::CAPABILITY_VERSION {
                let _ = c.call_within(&msg, &[], rpc::CALL_TIMEOUT).await;
            }
        }
    }

    /// Stops showing a capability for `branch` of `lineage` on new
    /// connections. Open ones keep it until they close or it expires.
    pub fn forget_capability(&self, lineage: u128, branch: u32) {
        self.capabilities.borrow_mut().remove(&(lineage, branch));
    }

    /// Installs `m` if it is newer than the map held (pushed or fetched).
    pub fn install_map(&self, m: ClusterMap) {
        if m.epoch > self.map.borrow().epoch {
            *self.map.borrow_mut() = Rc::new(m);
        }
    }

    /// The member requests go to first: the one believed to lead, unless
    /// it is backing off after failing to answer (#421).
    fn member(&self) -> SocketAddr {
        let m = self.members.borrow();
        let i = pick_member(
            &m,
            self.leader.get(),
            &self.member_health.borrow(),
            std::time::Instant::now(),
        );
        self.leader.set(i);
        m[i]
    }

    /// Try the next member next time (this one didn't answer).
    fn next_member(&self) {
        let n = self.members.borrow().len();
        self.leader.set((self.leader.get() + 1) % n);
    }

    /// Member `addr` answered: it is tried again at once.
    fn member_answered(&self, addr: SocketAddr) {
        let mut h = self.member_health.borrow_mut();
        let e = h.entry(addr).or_default();
        *e = MemberHealth {
            failures: 0,
            skip_until: None,
            answered: Some(std::time::Instant::now()),
        };
    }

    /// Member `addr` didn't answer (no connection, or none in time): it is
    /// skipped for a while, longer each time in a row, and the next tried.
    fn member_failed(&self, addr: SocketAddr) {
        {
            let mut h = self.member_health.borrow_mut();
            let e = h.entry(addr).or_default();
            e.failures = e.failures.saturating_add(1);
            e.skip_until = Some(std::time::Instant::now() + member_backoff(e.failures));
        }
        self.next_member();
    }

    /// A connection to map service member `addr`, whose connect gives up
    /// after [`MEMBER_CONNECT_TIMEOUT`].
    async fn member_conn(&self, addr: SocketAddr) -> Result<Conn, ClientError> {
        self.conn_within(addr, MEMBER_CONNECT_TIMEOUT).await
    }

    /// Fetches the map if the service has a newer one. Any member serves
    /// it, from its applied copy; one that can't be reached is skipped.
    pub async fn refresh_map(&self) -> Result<(), ClientError> {
        let have = self.map.borrow().epoch;
        let tries = self.members.borrow().len();
        let mut last = None;
        let mut reply = None;
        for _ in 0..tries {
            let addr = self.member();
            match self.member_conn(addr).await {
                Ok(conn) => match conn.call(&Msg::GetMap { have_epoch: have }, &[]).await {
                    Ok((m, _)) => {
                        self.member_answered(addr);
                        reply = Some(m);
                        break;
                    }
                    Err(e) => last = Some(ClientError::Rpc(e)),
                },
                Err(e) => last = Some(e),
            }
            self.member_failed(addr);
        }
        let Some(msg) = reply else {
            return Err(last.expect("at least one member"));
        };
        match msg {
            Msg::Map { epoch, map } if epoch > have => {
                let m = ClusterMap::decode(&map)
                    .map_err(|e| ClientError::Rpc(RpcError::Protocol(e.to_string())))?;
                self.install_map(m);
            }
            Msg::Map { .. } => {}
            Msg::Error { code, detail, .. } => return Err(ClientError::Server { code, detail }),
            m => {
                return Err(ClientError::Rpc(RpcError::Protocol(format!(
                    "unexpected {m:?}"
                ))));
            }
        }
        Ok(())
    }

    /// Sends a request only the map service's leader answers (heartbeats,
    /// reports, backfill completion), following its redirects: a member
    /// that isn't the leader names it, or says it doesn't know yet (an
    /// election), and one that doesn't answer is skipped.
    pub async fn call_meta(&self, msg: &Msg) -> Result<rpc::Reply, ClientError> {
        self.call_meta_with(msg, &[]).await
    }

    /// [`Self::call_meta`] with a payload.
    pub async fn call_meta_with(
        &self,
        msg: &Msg,
        payload: &[u8],
    ) -> Result<rpc::Reply, ClientError> {
        self.call_meta_as(|_| msg.clone(), payload).await
    }

    /// [`Self::call_meta_with`] with the message made for each member
    /// tried, from the protocol version its connection speaks: for a
    /// message whose newer fields an older member can't decode.
    pub async fn call_meta_as(
        &self,
        msg: impl Fn(u16) -> Msg,
        payload: &[u8],
    ) -> Result<rpc::Reply, ClientError> {
        let tries = 2 * self.members.borrow().len() + 2;
        let mut last = None;
        for _ in 0..tries {
            let addr = self.member();
            let reply = match self.member_conn(addr).await {
                // A member that doesn't answer is let go: the next is tried.
                Ok(conn) => conn
                    .call_within(&msg(conn.version()), payload, rpc::CALL_TIMEOUT)
                    .await
                    .map_err(ClientError::Rpc),
                Err(e) => Err(e),
            };
            if reply.is_ok() {
                self.member_answered(addr);
            }
            match reply {
                Ok((
                    Msg::Error {
                        code: hyperstor_proto::Code::NotLeader,
                        detail,
                        ..
                    },
                    _,
                )) => {
                    match detail.parse::<SocketAddr>() {
                        Ok(leader) if leader != addr => self.follow(leader),
                        // No leader yet: an election is on.
                        _ => {
                            self.next_member();
                            hyperstor_reactor::time::sleep(std::time::Duration::from_millis(20))
                                .await;
                        }
                    }
                    last = Some(ClientError::Server {
                        code: hyperstor_proto::Code::NotLeader,
                        detail: "no leader".into(),
                    });
                }
                Ok(r) => return Ok(r),
                Err(e) => {
                    self.member_failed(addr);
                    last = Some(e);
                }
            }
        }
        Err(last.expect("at least one try"))
    }

    /// Dedup's sweeps of `pool` (34-dedup.md §37.10.6), from the map
    /// service's leader, with the PGs this primary scanned and marked for
    /// (PG, PG epoch, the pool's PG count, sweep): `(running, complete)`.
    /// Asked once; a node retries at its next pass.
    ///
    /// With each PG, `bytes` (in the same order, or empty) gives what its
    /// scan counted, bytes referenced and bytes in its content objects,
    /// sent only to a leader of [`hyperstor_proto::ACCOUNTING_VERSION`],
    /// which answers what the pool's last sweep measured and whether it
    /// is swept with dedup off (D555); `None` from a leader before.
    ///
    /// `freed`: PGs this primary freed, each with the complete sweep it
    /// freed for, sent only to a leader of
    /// [`hyperstor_proto::FREED_VERSION`] (D588).
    pub async fn dedup_sweep(
        &self,
        pool: u32,
        pgs: Vec<(u32, u64, u32, u64)>,
        bytes: Vec<(u64, u64)>,
        freed: Vec<(u32, u64)>,
    ) -> Result<(u64, u64, Option<hyperstor_proto::SweptPool>), ClientError> {
        let ask = |v: u16| Msg::DedupSweep {
            pool,
            pgs: pgs.clone(),
            bytes: (v >= hyperstor_proto::ACCOUNTING_VERSION && bytes.len() == pgs.len())
                .then(|| bytes.clone()),
            freed: (v >= hyperstor_proto::FREED_VERSION && bytes.len() == pgs.len())
                .then(|| freed.clone()),
        };
        match self.call_meta_as(ask, &[]).await? {
            (
                Msg::DedupSweepOk {
                    running,
                    complete,
                    pool,
                },
                _,
            ) => Ok((running, complete, pool)),
            (Msg::Error { code, detail, .. }, _) => Err(ClientError::Server { code, detail }),
            (m, _) => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// The safe point of key–value transactions and the collection point,
    /// from the map service's leader (32-kv-transactions.md §35.6; D512,
    /// D516), told what this node's last sweep did: the PGs it swept whole
    /// (pool, PG, the pool's PG count), none of whose ranges has or takes
    /// a lock below `below`. A leader from before it refuses the message
    /// ([`Code::Invalid`]); a range's primary then collects nothing.
    pub async fn safe_point(
        &self,
        below: u64,
        pgs: Vec<(u32, u32, u32)>,
    ) -> Result<(u64, u64), ClientError> {
        let t = std::time::Instant::now();
        let ask = Msg::SafePoint { below, pgs };
        loop {
            let r = match self.call_meta(&ask).await {
                Ok((Msg::SafePointOk { ts, collect }, _)) => Ok((ts, collect)),
                Ok((Msg::Error { code, detail, .. }, _)) => {
                    Err(ClientError::Server { code, detail })
                }
                Ok((m, _)) => Err(ClientError::Rpc(RpcError::Protocol(format!(
                    "unexpected {m:?}"
                )))),
                Err(e) => Err(e),
            };
            let pause = matches!(
                &r,
                Err(ClientError::Server {
                    code: Code::NotLeader | Code::Unavailable,
                    ..
                } | ClientError::Rpc(_))
            );
            if !pause || t.elapsed() >= TIMESTAMP_WAIT {
                return r;
            }
            hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Holds timestamp `ts` as `name` at the map service's leader, so old
    /// versions read at it stay (32-kv-transactions.md §35.6, D513); `ts`
    /// 0 releases it. The safe point; [`Code::TooOld`] below it, and
    /// [`Code::Invalid`] from a leader from before holds (which collects
    /// nothing).
    pub async fn kv_hold(&self, name: &str, ts: u64) -> Result<u64, ClientError> {
        let t = std::time::Instant::now();
        let ask = Msg::KvHold {
            name: name.into(),
            ts,
        };
        loop {
            let r = match self.call_meta(&ask).await {
                Ok((Msg::KvHoldOk { safe_point }, _)) => Ok(safe_point),
                Ok((Msg::Error { code, detail, .. }, _)) => {
                    Err(ClientError::Server { code, detail })
                }
                Ok((m, _)) => Err(ClientError::Rpc(RpcError::Protocol(format!(
                    "unexpected {m:?}"
                )))),
                Err(e) => Err(e),
            };
            let pause = matches!(
                &r,
                Err(ClientError::Server {
                    code: Code::NotLeader | Code::Unavailable,
                    ..
                } | ClientError::Rpc(_))
            );
            if !pause || t.elapsed() >= TIMESTAMP_WAIT {
                return r;
            }
            hyperstor_reactor::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A transaction timestamp from the map service's leader (D428;
    /// 32-kv-transactions.md §35.3), above every one handed out before.
    /// Callers at once share requests: one is in flight at a time, and it
    /// asks for one timestamp for each caller waiting when it is sent.
    pub async fn timestamp(&self) -> Result<u64, ClientError> {
        loop {
            let waiting = {
                let mut s = self.stamps.borrow_mut();
                if s.asking {
                    let (tx, rx) = hyperstor_reactor::chan::oneshot();
                    s.waiting.push(tx);
                    Some(rx)
                } else {
                    s.asking = true;
                    None
                }
            };
            if let Some(rx) = waiting {
                match rx.recv().await {
                    Some(Stamp::Got(t)) => return Ok(t),
                    Some(Stamp::Failed(e)) => return Err(e),
                    // Asking is handed to this caller.
                    Some(Stamp::Ask) => {}
                    // The asker was dropped before it answered: again.
                    None => continue,
                }
            }
            // Whatever happens next, the next waiter asks after this one.
            let _asking = Asking(self.stamps.clone());
            let batch = std::mem::take(&mut self.stamps.borrow_mut().waiting);
            let count = u32::try_from(batch.len() + 1).unwrap_or(u32::MAX);
            let t = std::time::Instant::now();
            let r = loop {
                let r = match self.call_meta(&Msg::Timestamps { count }).await {
                    Ok((Msg::TimestampsOk { first }, _)) => Ok(first),
                    Ok((Msg::Error { code, detail, .. }, _)) => {
                        Err(ClientError::Server { code, detail })
                    }
                    Ok((m, _)) => Err(ClientError::Rpc(RpcError::Protocol(format!(
                        "unexpected {m:?}"
                    )))),
                    Err(e) => Err(e),
                };
                // An election, or a leader still reserving: transactions
                // pause for it (§35.3).
                let pause = matches!(
                    &r,
                    Err(ClientError::Server {
                        code: Code::NotLeader | Code::Unavailable,
                        ..
                    } | ClientError::Rpc(_))
                );
                if !pause || t.elapsed() >= TIMESTAMP_WAIT {
                    break r;
                }
                sleep(Duration::from_millis(50)).await;
            };
            for (i, tx) in batch.into_iter().enumerate() {
                let _ = tx.send(match &r {
                    Ok(first) => Stamp::Got(first + 1 + i as u64),
                    Err(e) => Stamp::Failed(e.clone()),
                });
            }
            return r;
        }
    }

    /// Send leader-only requests to `leader` from now on: a member that
    /// answers names it, so it is tried even while backing off (a leader
    /// restarted moments ago).
    fn follow(&self, leader: SocketAddr) {
        if let Some(h) = self.member_health.borrow_mut().get_mut(&leader) {
            h.skip_until = None;
        }
        let mut m = self.members.borrow_mut();
        let i = match m.iter().position(|a| *a == leader) {
            Some(i) => i,
            None => {
                m.push(leader);
                m.len() - 1
            }
        };
        self.leader.set(i);
    }

    /// A connection to `addr`, opened (with `Hello`) if needed; callers at
    /// once share one connect (I184).
    pub async fn conn(&self, addr: SocketAddr) -> Result<Conn, ClientError> {
        self.conn_within(addr, rpc::CONNECT_TIMEOUT).await
    }

    /// [`Self::conn`], a new connection's connect giving up after
    /// `connect_limit`.
    async fn conn_within(
        &self,
        addr: SocketAddr,
        connect_limit: Duration,
    ) -> Result<Conn, ClientError> {
        let hello = Msg::Hello {
            min_version: hyperstor_proto::OLDEST_VERSION,
            max_version: VERSION,
            id: self.id,
            instance: self.instance,
        };
        let host = self.host.borrow().clone();
        let caps: Vec<Vec<u8>> = self.capabilities.borrow().values().cloned().collect();
        // Asked of every peer that speaks it, whatever the mode: a peer
        // in mode `off` says no, and the first connection, to the map
        // service, is made before any map says the mode. Required once a
        // map does.
        let required = self.map.borrow().data_tls == hyperstor_map::DataTls::Require;
        let map = self.map();
        self.follow_identity();
        let tls = self
            .identity
            .borrow()
            .as_ref()
            .map(|t| t.calling(required).encrypting(map.encrypts(addr.ip())));
        // One kept from before sessions to `addr` were encrypted is made
        // again (D405).
        self.conns
            .close_if(addr, |c| plaintext_from_before(&map, addr, c));
        // And one from before its network's transports or service level
        // changed (13-protocol.md §13.2).
        self.conns
            .close_if(addr, |c| rdma_from_before(&map, addr, c));
        let rdma = rdma_class(&map, addr.ip());
        // A connection kept bare from before the mode left `off`, or
        // whose peer refused TLS a while ago, is made again where this
        // client has a certificate to show (D377, D562).
        let calling = tls.is_some();
        self.conns
            .close_if(addr, |c| bare_from_before(&map, c, calling));
        let c = self
            .conns
            .get_with(addr, |addr| async move {
                // `Hello`, then TLS where this client has an identity and
                // the peer starts it (D373).
                let (c, _) =
                    Conn::open_data(addr, connect_limit, &hello, tls.as_ref(), rdma).await?;
                c.set_opened_off(map.data_tls == hyperstor_map::DataTls::Off);
                // Whoever answered must be who the map says is there
                // (D377).
                expected_peer(&map, addr, &c)?;
                // Only a peer that knows it: older ones refuse what they
                // can't decode (D261).
                if c.version() >= 3 && !host.is_empty() {
                    let name = Msg::Host { name: host };
                    // Refused when it isn't the certificate's (D377):
                    // nothing this host asks would be served.
                    if let (
                        Msg::Error {
                            code: Code::Denied,
                            detail,
                            ..
                        },
                        _,
                    ) = c.call_within(&name, &[], rpc::CALL_TIMEOUT).await?
                    {
                        c.kill();
                        return Err(RpcError::Protocol(format!("{addr}: {detail}")));
                    }
                }
                // After the host, which a capability is bound to (D363).
                if c.version() >= hyperstor_proto::CAPABILITY_VERSION {
                    for sealed in caps {
                        c.call_within(&Msg::Capability { sealed }, &[], rpc::CALL_TIMEOUT)
                            .await?;
                    }
                }
                Ok(c)
            })
            .await?;
        // At the handshake, and on a kept connection once a map revokes
        // its peer's certificate (D384): a revoked node is no peer.
        if peer_revoked(&self.map.borrow(), &c) {
            return Err(refuse_revoked(&c, addr).into());
        }
        Ok(c)
    }

    /// Sends `msg` to the primary of the PG that holds chunk `chunk` of
    /// `lineage` in `pool`, retrying across map changes, under the lease
    /// identity `lease` (D150; 0 for none). `make` builds the message for
    /// the current map.
    pub(crate) async fn to_primary(
        &self,
        pool: u32,
        route: Route<'_>,
        lease: u64,
        payload: &[u8],
        make: &dyn Fn(Target, WireKey) -> Msg,
    ) -> Result<rpc::Reply, ClientError> {
        self.send_primary(pool, route, lease, 0, Payload::Copy(payload), make)
            .await
    }

    /// [`Client::to_primary`] for a message only primaries of protocol
    /// `version` or later decode: an older one, which would drop the
    /// connection at a kind it doesn't know, is not sent it, and the call
    /// fails as [`Code::Invalid`].
    pub(crate) async fn to_primary_from(
        &self,
        pool: u32,
        route: Route<'_>,
        lease: u64,
        version: u16,
        make: &dyn Fn(Target, WireKey) -> Msg,
    ) -> Result<rpc::Reply, ClientError> {
        self.send_primary(pool, route, lease, version, Payload::Copy(&[]), make)
            .await
    }

    /// [`Client::to_primary`] with a payload that may be part of a shared
    /// buffer, sent without a copy when large.
    async fn send_primary(
        &self,
        pool: u32,
        route: Route<'_>,
        lease: u64,
        version: u16,
        payload: Payload<'_>,
        make: &dyn Fn(Target, WireKey) -> Msg,
    ) -> Result<rpc::Reply, ClientError> {
        let start = std::time::Instant::now();
        let mut last = String::new();
        // Tries that failed other than by a primary answering it can't
        // serve the PG yet: they give up after RETRIES. Those answers
        // (a split, a fence, a map change) give up only after BUSY_WAIT
        // (D296).
        let mut others = 0;
        let mut busy = false;
        let mut attempt = 0;
        loop {
            if attempt > 0 {
                if !busy {
                    others += 1;
                }
                if others >= RETRIES || start.elapsed() >= BUSY_WAIT {
                    return Err(ClientError::Exhausted(attempt, last));
                }
                sleep(Duration::from_millis((10 * attempt as u64).min(200))).await;
                let _ = self.refresh_map().await;
            }
            attempt += 1;
            busy = false;
            let map = self.map();
            let Some(p) = map.pools.get(&pool) else {
                // A pool made since this map: the next try fetches the
                // map first. Gone for good only after that.
                if attempt == 1 {
                    last = format!("unknown pool {pool}");
                    continue;
                }
                return Err(ClientError::NoPool(pool));
            };
            let key = match route {
                Route::Chunk {
                    lineage,
                    chunk,
                    branch,
                    epoch,
                } => WireKey {
                    ns: NS_VOL,
                    name: branch_name(&chunk_name(lineage, chunk), branch),
                    version: epoch,
                },
                Route::Object { ns, name } => WireKey {
                    ns,
                    name: name.to_vec(),
                    version: 0,
                },
                Route::File { name, epoch } => WireKey {
                    ns: hyperstor_placement::NS_FS,
                    name: name.to_vec(),
                    version: epoch,
                },
            };
            // By the key sent, as a device splitting the PG goes by it
            // (24-pools-and-devices.md §27.5).
            let pg = p.pg_of_key(key.ns, &key.name);
            let info = map.pg(pool, pg).ok_or(ClientError::NoPrimary(pool, pg))?;
            let Some(primary) = info.primary() else {
                last = format!("PG {pool}.{pg} has no primary");
                continue;
            };
            let Some(addr) = self.addr_of(&map, primary) else {
                last = format!("device {primary} has no address");
                continue;
            };
            let to = Target {
                pool,
                pg,
                map_epoch: map.epoch,
                pg_epoch: info.epoch,
                lease,
            };
            // A cache PG waiting for its down member (D189): a read is
            // answered at once as an empty device answers it; a write ends
            // the wait, so the PG moves and takes the write empty, and is
            // sent again.
            if p.kind == hyperstor_map::PoolKind::Cache && !map.live(primary) {
                if let Some(r) = empty_answer(&make(to, key.clone())) {
                    return r;
                }
                last = match self.call_meta(&Msg::CacheRelease { pool, pg }).await {
                    Ok(_) => format!(
                        "cache PG {pool}.{pg} waited for device {primary}; released for a write"
                    ),
                    Err(e) => e.to_string(),
                };
                continue;
            }
            let conn = match self.conn(addr).await {
                Ok(c) => c,
                Err(e) => {
                    last = e.to_string();
                    continue;
                }
            };
            if conn.version() < version {
                return Err(ClientError::OldPeer {
                    addr,
                    has: conn.version(),
                    needs: version,
                });
            }
            let sent = match &payload {
                Payload::Copy(p) => conn.call(&make(to, key), p).await,
                Payload::Part(buf, range) => {
                    conn.start_part(&make(to, key), buf, range.clone()).await
                }
            };
            match sent {
                Ok((
                    Msg::Error {
                        code: Code::StaleMap | Code::NotPrimary | Code::Unavailable,
                        detail,
                        ..
                    },
                    _,
                )) => {
                    last = detail;
                    busy = true;
                }
                Ok((Msg::Error { code, detail, .. }, _)) => {
                    return Err(ClientError::Server { code, detail });
                }
                Ok(r) => return Ok(r),
                Err(e) => last = e.to_string(),
            }
        }
    }

    /// A pool created after this client connected may not be in its
    /// map yet. Fetch once before treating the pool as absent, as
    /// `send_primary` does when routing a request.
    async fn pool_chunk_size(&self, pool: u32) -> Result<u64, ClientError> {
        let cached = || self.map().pools.get(&pool).map(|p| u64::from(p.chunk_size));
        if let Some(size) = cached() {
            return Ok(size);
        }
        self.refresh_map().await?;
        cached().ok_or(ClientError::NoPool(pool))
    }

    /// Validates a range and resolves its pool before splitting it.
    async fn volume_pieces(
        &self,
        pool: u32,
        off: u64,
        len: u64,
    ) -> Result<Vec<(u64, u64, u64, u64)>, ClientError> {
        if !off.is_multiple_of(BLOCK) || !len.is_multiple_of(BLOCK) {
            return Err(ClientError::Unaligned);
        }
        let cs = self.pool_chunk_size(pool).await?;
        Ok(Self::pieces(cs, off, len))
    }

    /// Splits `[off, off + len)` of a volume at chunk boundaries:
    /// (chunk, offset in chunk, offset in the request, length).
    fn pieces(cs: u64, off: u64, len: u64) -> Vec<(u64, u64, u64, u64)> {
        let mut out = Vec::new();
        let mut at = off;
        while at < off + len {
            let chunk = at / cs;
            let in_chunk = at % cs;
            let n = (cs - in_chunk).min(off + len - at);
            out.push((chunk, in_chunk, at - off, n));
            at += n;
        }
        out
    }

    /// Writes `data` at `off` of volume `lineage` in `pool`. Returns once
    /// every copy of every chunk has it (spec/09-replication.md §8.1).
    pub async fn write(
        self: &Rc<Self>,
        pool: u32,
        lineage: u128,
        off: u64,
        data: Vec<u8>,
    ) -> Result<(), ClientError> {
        self.write_at(pool, lineage, 0, 0, off, data).await
    }

    /// [`Self::write`] into `branch` of lineage `lineage`, at its head epoch
    /// `epoch` (08-engine.md §7.2): each chunk's version `epoch`.
    pub async fn write_at(
        self: &Rc<Self>,
        pool: u32,
        lineage: u128,
        branch: u32,
        epoch: u64,
        off: u64,
        data: Vec<u8>,
    ) -> Result<(), ClientError> {
        self.write_under(0, pool, lineage, branch, epoch, off, data)
            .await
    }

    /// [`Self::write_at`] under the lease identity `lease` (D150), as an
    /// [`volume::Attached`] writes; refused once `lease` is fenced.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_under(
        self: &Rc<Self>,
        lease: u64,
        pool: u32,
        lineage: u128,
        branch: u32,
        epoch: u64,
        off: u64,
        data: Vec<u8>,
    ) -> Result<(), ClientError> {
        // A large write is timed stage by stage, where stages are
        // ([`stage`]).
        let whole = stage::start(data.len());
        let pieces = self.volume_pieces(pool, off, data.len() as u64).await?;
        // Each piece is sent from `data` as it is when large (HS5b, I324).
        let data = hyperstor_codec::IoBuf::from(data);
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|(chunk, coff, roff, n)| {
                let me = self.clone();
                let data = data.clone();
                spawn(async move {
                    let range = roff as usize..(roff + n) as usize;
                    let summing = stage::start(range.len());
                    let crcs = block_crcs(&data[range.clone()]);
                    stage::add(Stage::ClientCrcs, summing);
                    let route = Route::Chunk {
                        lineage,
                        chunk,
                        branch,
                        epoch,
                    };
                    let asked = stage::start(range.len());
                    let (msg, _) = me
                        .send_primary(
                            pool,
                            route,
                            lease,
                            0,
                            Payload::Part(&data, range),
                            &|to, key| Msg::Write {
                                to,
                                key,
                                off: coff,
                                crcs: crcs.clone(),
                            },
                        )
                        .await?;
                    match msg {
                        Msg::WriteOk { .. } => {
                            stage::add(Stage::ClientWriteAnswer, asked);
                            Ok(())
                        }
                        m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                            "unexpected {m:?}"
                        )))),
                    }
                })
            })
            .collect();
        for h in handles {
            h.await?;
        }
        stage::add(Stage::ClientWrite, whole);
        Ok(())
    }

    /// Zeroes `[off, off + len)` (whole blocks) of `branch` of lineage
    /// `lineage`, at its head epoch `epoch`, under the lease identity
    /// `lease` (D357, D358): each chunk's primary drops the blocks its
    /// version holds. With `fill` (write-zeroes) the range then reads as
    /// zeros: blocks an older version or a clone parent holds are written
    /// with zeros. Without it (discard) those blocks read as theirs
    /// again. A primary from before D357 gets zeros written instead, or
    /// nothing for a discard, which promises no contents.
    #[allow(clippy::too_many_arguments)]
    pub async fn zero_under(
        self: &Rc<Self>,
        lease: u64,
        pool: u32,
        lineage: u128,
        branch: u32,
        epoch: u64,
        off: u64,
        len: u64,
        fill: bool,
    ) -> Result<(), ClientError> {
        let pieces = self.volume_pieces(pool, off, len).await?;
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|(chunk, coff, roff, n)| {
                let me = self.clone();
                spawn(async move {
                    let route = Route::Chunk {
                        lineage,
                        chunk,
                        branch,
                        epoch,
                    };
                    let ops = hyperstor_proto::encode_ops(&[hyperstor_proto::WireOp::ZeroRange {
                        off: coff,
                        len: n,
                        fill,
                    }]);
                    let sent = me
                        .send_primary(
                            pool,
                            route,
                            lease,
                            hyperstor_proto::ZERO_RANGE_VERSION,
                            Payload::Copy(&ops),
                            &|to, key| Msg::Exec { to, key },
                        )
                        .await;
                    match sent {
                        Ok((Msg::ExecOk, _)) => Ok(()),
                        Ok((m, _)) => Err(ClientError::Rpc(RpcError::Protocol(format!(
                            "unexpected {m:?}"
                        )))),
                        Err(ClientError::OldPeer { .. }) if fill => {
                            me.write_under(
                                lease,
                                pool,
                                lineage,
                                branch,
                                epoch,
                                off + roff,
                                vec![0; n as usize],
                            )
                            .await
                        }
                        Err(ClientError::OldPeer { .. }) => Ok(()),
                        Err(e) => Err(e),
                    }
                })
            })
            .collect();
        for h in handles {
            h.await?;
        }
        Ok(())
    }

    /// Reads `len` bytes at `off` of volume `lineage` in `pool`.
    pub async fn read(
        self: &Rc<Self>,
        pool: u32,
        lineage: u128,
        off: u64,
        len: u64,
    ) -> Result<Vec<u8>, ClientError> {
        // A large read is timed stage by stage, where stages are
        // ([`stage`]).
        let whole = stage::start(len as usize);
        let pieces = self.volume_pieces(pool, off, len).await?;
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|(chunk, coff, roff, n)| {
                let me = self.clone();
                spawn(async move {
                    let route = Route::Chunk {
                        lineage,
                        chunk,
                        branch: 0,
                        epoch: 0,
                    };
                    let asked = stage::start(n as usize);
                    let (msg, payload) = me
                        .to_primary(pool, route, 0, &[], &|to, key| Msg::Read {
                            to,
                            key,
                            off: coff,
                            len: n,
                        })
                        .await?;
                    match msg {
                        Msg::ReadOk { crcs } => {
                            stage::add(Stage::ClientAnswer, asked);
                            let checking = stage::start(payload.len());
                            verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                            stage::add(Stage::ClientVerify, checking);
                            Ok((roff, payload))
                        }
                        Msg::ReadRefsOk { crcs, refs, .. } => {
                            stage::add(Stage::ClientAnswer, asked);
                            let mut payload = payload;
                            me.fill_refs(pool, &mut payload, &refs).await?;
                            verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                            Ok((roff, payload))
                        }
                        m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                            "unexpected {m:?}"
                        )))),
                    }
                })
            })
            .collect();
        let mut parts = Vec::with_capacity(handles.len());
        for h in handles {
            parts.push(h.await?);
        }
        // A read that came whole in one piece is returned as it came.
        if let [(0, p)] = &mut parts[..]
            && p.len() == len as usize
        {
            stage::add(Stage::ClientRead, whole);
            return Ok(std::mem::take(p));
        }
        let copying = stage::start(len as usize);
        let mut out = vec![0u8; len as usize];
        for (roff, p) in parts {
            out[roff as usize..roff as usize + p.len()].copy_from_slice(&p);
        }
        stage::add(Stage::ClientCopy, copying);
        stage::add(Stage::ClientRead, whole);
        Ok(out)
    }

    /// Reads `len` bytes at `off` of a volume in lineage `lineage` through
    /// `layers`: (branch, oldest epoch, newest epoch), the volume's own
    /// first, then its clone parents' (08-engine.md §7.2).
    pub async fn read_at(
        self: &Rc<Self>,
        pool: u32,
        lineage: u128,
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
    ) -> Result<Vec<u8>, ClientError> {
        Ok(self.read_sourced(pool, lineage, layers, off, len).await?.0)
    }

    /// [`Self::read_at`], with the (branch, epoch) each block came from;
    /// `u32::MAX` for a hole.
    pub async fn read_sourced(
        self: &Rc<Self>,
        pool: u32,
        lineage: u128,
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
    ) -> Result<(Vec<u8>, Vec<(u32, u64)>), ClientError> {
        self.read_layers(0, pool, lineage, layers, off, len, true)
            .await
    }

    /// Where each block [`Self::read_at`] would read comes from, without
    /// the data.
    pub async fn sources(
        self: &Rc<Self>,
        pool: u32,
        lineage: u128,
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
    ) -> Result<Vec<(u32, u64)>, ClientError> {
        Ok(self
            .read_layers(0, pool, lineage, layers, off, len, false)
            .await?
            .1)
    }

    /// [`Self::read_sourced`] (with `data`) or [`Self::sources`], under
    /// the lease identity `lease` (D150).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn read_layers(
        self: &Rc<Self>,
        lease: u64,
        pool: u32,
        lineage: u128,
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
        data: bool,
    ) -> Result<(Vec<u8>, Vec<(u32, u64)>), ClientError> {
        self.read_layers_refs(lease, pool, lineage, layers, off, len, data)
            .await
            .map(|(d, s, _)| (d, s))
    }

    /// [`Self::read_layers`], with the references its blocks in content
    /// objects came through (dedup, D505), each `at` its first block's
    /// place in the whole read: what a leased volume caches.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn read_layers_refs(
        self: &Rc<Self>,
        lease: u64,
        pool: u32,
        lineage: u128,
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
        data: bool,
    ) -> Result<(Vec<u8>, Vec<(u32, u64)>, Vec<WireRef>), ClientError> {
        // Timed as a plain read is ([`Self::read`]), when it reads data.
        let large = move |n: u64| if data { n as usize } else { 0 };
        let whole = stage::start(large(len));
        let pieces = self.volume_pieces(pool, off, len).await?;
        let layers: Rc<Vec<(u32, u64, u64)>> = Rc::new(layers.to_vec());
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|(chunk, coff, roff, n)| {
                let (me, layers) = (self.clone(), layers.clone());
                spawn(async move {
                    let route = Route::Chunk {
                        lineage,
                        chunk,
                        branch: 0,
                        epoch: 0,
                    };
                    let asked = stage::start(large(n));
                    let (msg, payload) = me
                        .to_primary(pool, route, lease, &[], &|to, key| {
                            let layers = layers.to_vec();
                            if data {
                                Msg::ReadAt {
                                    to,
                                    key,
                                    layers,
                                    off: coff,
                                    len: n,
                                }
                            } else {
                                Msg::Sources {
                                    to,
                                    key,
                                    layers,
                                    off: coff,
                                    len: n,
                                }
                            }
                        })
                        .await?;
                    match msg {
                        Msg::ReadAtOk { crcs, sources } if sources.len() as u64 == n / BLOCK => {
                            stage::add(Stage::ClientAnswer, asked);
                            let checking = stage::start(payload.len());
                            verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                            stage::add(Stage::ClientVerify, checking);
                            Ok((roff, payload, sources, Vec::new()))
                        }
                        Msg::ReadRefsOk {
                            crcs,
                            sources,
                            mut refs,
                        } if sources.len() as u64 == n / BLOCK => {
                            stage::add(Stage::ClientAnswer, asked);
                            let mut payload = payload;
                            me.fill_refs(pool, &mut payload, &refs).await?;
                            verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                            for r in &mut refs {
                                r.at += (roff / BLOCK) as u32;
                            }
                            Ok((roff, payload, sources, refs))
                        }
                        m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                            "unexpected {m:?}"
                        )))),
                    }
                })
            })
            .collect();
        let mut parts = Vec::with_capacity(handles.len());
        for h in handles {
            parts.push(h.await?);
        }
        // As a plain read: one that came whole in one piece is returned
        // as it came.
        if data
            && let [(0, p, sources, refs)] = &mut parts[..]
            && p.len() == len as usize
        {
            stage::add(Stage::ClientRead, whole);
            return Ok((
                std::mem::take(p),
                std::mem::take(sources),
                std::mem::take(refs),
            ));
        }
        let copying = stage::start(large(len));
        let mut out = vec![0u8; if data { len as usize } else { 0 }];
        let mut all = Vec::with_capacity((len / BLOCK) as usize);
        let mut all_refs = Vec::new();
        for (roff, p, sources, refs) in parts {
            if data {
                out[roff as usize..roff as usize + p.len()].copy_from_slice(&p);
            }
            all.extend(sources);
            all_refs.extend(refs);
        }
        stage::add(Stage::ClientCopy, copying);
        stage::add(Stage::ClientRead, whole);
        Ok((out, all, all_refs))
    }

    /// Reads of leased volumes served from cached references alone
    /// (dedup, D505).
    pub fn ref_hits(&self) -> u64 {
        self.ref_hits.get()
    }

    /// Sets the size of the read cache (D102); 0 turns it off.
    pub fn set_read_cache_bytes(&self, bytes: usize) {
        self.cache.borrow_mut().set_bytes(bytes);
    }

    pub fn read_cache_stats(&self) -> cache::Stats {
        self.cache.borrow().stats()
    }

    /// Sends `make`'s message about chunk `chunk` of `lineage` (its name in
    /// `branch`, at `epoch`) to the chunk's primary.
    pub(crate) async fn to_chunk(
        &self,
        pool: u32,
        lineage: u128,
        chunk: u64,
        branch: u32,
        epoch: u64,
        make: &dyn Fn(Target, WireKey) -> Msg,
    ) -> Result<rpc::Reply, ClientError> {
        let route = Route::Chunk {
            lineage,
            chunk,
            branch,
            epoch,
        };
        self.to_primary(pool, route, 0, &[], make).await
    }

    /// Applies `ops` to the object `name` of namespace `ns` in `pool`,
    /// atomically, if its assertions hold (06-metadata.md §4.2): an assertion
    /// that fails is `ClientError::Server { code: Conflict, .. }`, and
    /// nothing is changed. Assertions apply to the object as it was before
    /// the list. An error after the primary accepted the list (a replica
    /// failed) leaves it unknown whether it was applied: read and compare.
    pub async fn exec(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        ops: &[hyperstor_proto::WireOp],
    ) -> Result<(), ClientError> {
        self.exec_at(pool, Route::Object { ns, name }, ops).await
    }

    /// [`Self::exec`] on version `epoch` of chunk `chunk` of `branch` of
    /// lineage `lineage`'s volume chunks, routed as their reads and writes
    /// are: what dedup's conversion runs ([`WireOp::Refer`] after an
    /// assertion, 34-dedup.md §37.10.3).
    ///
    /// [`WireOp::Refer`]: hyperstor_proto::WireOp::Refer
    pub async fn exec_chunk(
        &self,
        pool: u32,
        lineage: u128,
        chunk: u64,
        branch: u32,
        epoch: u64,
        ops: &[hyperstor_proto::WireOp],
    ) -> Result<(), ClientError> {
        let route = Route::Chunk {
            lineage,
            chunk,
            branch,
            epoch,
        };
        self.exec_at(pool, route, ops).await
    }

    async fn exec_at(
        &self,
        pool: u32,
        route: Route<'_>,
        ops: &[hyperstor_proto::WireOp],
    ) -> Result<(), ClientError> {
        let send = async |ops: &[hyperstor_proto::WireOp]| {
            // Only a primary that decodes them is sent transactions' ops.
            let at_most = |o: &hyperstor_proto::WireOp| {
                matches!(o, hyperstor_proto::WireOp::AssertAttrAtMost { .. })
            };
            let version = if ops.iter().any(|o| {
                matches!(
                    o,
                    hyperstor_proto::WireOp::Refer { .. }
                        | hyperstor_proto::WireOp::AssertRevision(_)
                )
            }) {
                hyperstor_proto::REFS_VERSION
            } else if ops.iter().any(at_most) {
                hyperstor_proto::COLLECT_VERSION
            } else if ops.iter().any(|o| o.is_transactional()) {
                hyperstor_proto::TXN_VERSION
            } else {
                0
            };
            let payload = hyperstor_proto::encode_ops(ops);
            let (msg, _) = self
                .send_primary(
                    pool,
                    route,
                    0,
                    version,
                    Payload::Copy(&payload),
                    &|to, key| Msg::Exec { to, key },
                )
                .await?;
            match msg {
                Msg::ExecOk => Ok(()),
                m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                    "unexpected {m:?}"
                )))),
            }
        };
        let crcs =
            |o: &hyperstor_proto::WireOp| matches!(o, hyperstor_proto::WireOp::WriteCrcs { .. });
        let at_most = |o: &hyperstor_proto::WireOp| {
            matches!(o, hyperstor_proto::WireOp::AssertAttrAtMost { .. })
        };
        match send(ops).await {
            // A primary from before collection collected nothing: its
            // range's versions are all there, so no safe point to check
            // (D514). Once more without.
            Err(ClientError::OldPeer { .. }) if ops.iter().any(at_most) => {
                let without: Vec<_> = ops.iter().filter(|o| !at_most(o)).cloned().collect();
                send(&without).await
            }
            // A primary from before transactions served none of their
            // reads: it has no marks to forget (D446).
            Err(ClientError::OldPeer { .. })
                if ops.iter().all(|o| {
                    !o.is_transactional() || *o == hyperstor_proto::WireOp::ForgetReads
                }) =>
            {
                let without: Vec<_> = ops
                    .iter()
                    .filter(|o| **o != hyperstor_proto::WireOp::ForgetReads)
                    .cloned()
                    .collect();
                send(&without).await
            }
            // A primary from before D279 can't decode checksummed writes:
            // once more as plain writes, which it checks as before.
            Err(ClientError::Server {
                code: Code::Invalid,
                ..
            }) if ops.iter().any(crcs) => {
                let plain: Vec<_> = ops.iter().cloned().map(|o| o.without_crcs()).collect();
                send(&plain).await
            }
            r => r,
        }
    }

    /// A write op for [`Client::exec`] that carries the CRC32C of each
    /// 4 KiB block of `data` (D279), checked by every copy on arrival and
    /// stored as given: computed here, as early as the data is whole.
    /// `off` and `data`'s length are multiples of 4096.
    pub fn write_op(off: u64, data: Vec<u8>) -> hyperstor_proto::WireOp {
        let crcs = hyperstor_proto::block_crcs(&data);
        hyperstor_proto::WireOp::WriteCrcs { off, data, crcs }
    }

    /// The object `name`: its size, attributes, and up to `kv_limit` of its
    /// key–value entries in `[kv_from, kv_to)` (none: to the end); `None` if
    /// it doesn't exist. Read from the primary under its map lease, so it
    /// sees every change acknowledged before.
    pub async fn lookup(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        kv_from: &[u8],
        kv_to: Option<&[u8]>,
        kv_limit: u32,
    ) -> Result<Option<hyperstor_proto::Looked>, ClientError> {
        self.lookup_at(pool, ns, name, kv_from, kv_to, kv_limit, false, 0)
            .await
    }

    /// [`Self::lookup`] for a transaction that started at `read_ts`: the
    /// primary keeps it as the object's read mark, so no commit with an
    /// older timestamp applies after it, and answers once the commits it
    /// decided before it are applied (D446). Only a primary of
    /// [`hyperstor_proto::TXN_VERSION`] or later is asked.
    #[allow(clippy::too_many_arguments)]
    pub async fn lookup_read(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        kv_from: &[u8],
        kv_to: Option<&[u8]>,
        kv_limit: u32,
        read_ts: u64,
    ) -> Result<Option<hyperstor_proto::Looked>, ClientError> {
        self.lookup_at(
            pool,
            ns,
            name,
            kv_from,
            kv_to,
            kv_limit,
            false,
            read_ts.max(1),
        )
        .await
    }

    /// [`Self::lookup`], with the key–value table's size in bytes
    /// (`kv_bytes`, 25-kv-ranges.md §28.2). Only storage nodes on a build
    /// that has it answer: an older one refuses the message.
    pub async fn lookup_sized(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        kv_from: &[u8],
        kv_to: Option<&[u8]>,
        kv_limit: u32,
    ) -> Result<Option<hyperstor_proto::Looked>, ClientError> {
        self.lookup_at(pool, ns, name, kv_from, kv_to, kv_limit, true, 0)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn lookup_at(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        kv_from: &[u8],
        kv_to: Option<&[u8]>,
        kv_limit: u32,
        sized: bool,
        read_ts: u64,
    ) -> Result<Option<hyperstor_proto::Looked>, ClientError> {
        let version = if read_ts != 0 {
            hyperstor_proto::TXN_VERSION
        } else {
            0
        };
        let (msg, payload) = self
            .to_primary_from(pool, Route::Object { ns, name }, 0, version, &|to, key| {
                Msg::Lookup {
                    to,
                    key,
                    kv_from: kv_from.to_vec(),
                    kv_to: kv_to.map(|t| t.to_vec()),
                    kv_limit,
                    sized,
                    read_ts,
                }
            })
            .await?;
        match msg {
            Msg::LookupOk { found: false } => Ok(None),
            Msg::LookupOk { found: true } => hyperstor_proto::decode_looked(&payload)
                .map(Some)
                .map_err(|e| ClientError::Rpc(RpcError::Protocol(e.to_string()))),
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// Writes `data` (whole blocks) at `off` (a block's start) of the
    /// object `name` of namespace `ns` in `pool`, creating it if absent:
    /// a file's chunk (D482), routed by its name as nodes place it. With
    /// `version`, a file chunk's write under that data version (D483),
    /// refused `Server { code: Truncated, .. }` once a truncate's fence
    /// is newer; only to a primary that checks it.
    pub async fn write_object(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        off: u64,
        data: &[u8],
        version: Option<u64>,
    ) -> Result<(), ClientError> {
        let needs = version.map_or(0, |_| hyperstor_proto::FS_DATA_VERSION);
        self.write_routed(pool, Route::Object { ns, name }, needs, off, data, version)
            .await
    }

    /// Writes `data` (whole blocks) at `off` of file chunk `name`'s
    /// version at `epoch` (D508) in `pool`, under data version `version`
    /// (D483): as [`Self::write_object`], and refused
    /// `Server { code: Snapshotted, .. }` once a snapshot closed `epoch`.
    /// An epoch other than 0 goes only to a primary of
    /// [`hyperstor_proto::FS_SNAPSHOT_VERSION`], which checks it.
    pub async fn write_file(
        &self,
        pool: u32,
        name: &[u8],
        epoch: u64,
        off: u64,
        data: &[u8],
        version: u64,
    ) -> Result<(), ClientError> {
        let needs = match epoch {
            0 => hyperstor_proto::FS_DATA_VERSION,
            _ => hyperstor_proto::FS_SNAPSHOT_VERSION,
        };
        self.write_routed(
            pool,
            Route::File { name, epoch },
            needs,
            off,
            data,
            Some(version),
        )
        .await
    }

    async fn write_routed(
        &self,
        pool: u32,
        route: Route<'_>,
        needs: u16,
        off: u64,
        data: &[u8],
        version: Option<u64>,
    ) -> Result<(), ClientError> {
        if !off.is_multiple_of(BLOCK) || !(data.len() as u64).is_multiple_of(BLOCK) {
            return Err(ClientError::Unaligned);
        }
        let crcs = block_crcs(data);
        let (msg, _) = self
            .send_primary(
                pool,
                route,
                0,
                needs,
                Payload::Copy(data),
                &|to, key| match version {
                    None => Msg::Write {
                        to,
                        key,
                        off,
                        crcs: crcs.clone(),
                    },
                    Some(version) => Msg::FsWrite {
                        to,
                        key,
                        off,
                        crcs: crcs.clone(),
                        version,
                    },
                },
            )
            .await?;
        match msg {
            Msg::WriteOk { .. } => Ok(()),
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// Sends a file's fence `name` (D483) to its PG's primary in `pool`:
    /// data version `version`, the file's bytes in the PG in
    /// `[from, end)` dropped (`end` [`hyperstor_proto::FENCE_TO_END`]
    /// for a truncate; otherwise a punched hole, which needs a primary of
    /// [`hyperstor_proto::FS_PUNCH_VERSION`]). Only chunk versions at
    /// `epoch` or later are cut, the older ones being snapshots' (D508),
    /// which needs a primary of [`hyperstor_proto::FS_SNAPSHOT_VERSION`]
    /// unless `epoch` is 0. Done when it returns; safe to send again.
    pub async fn fence_file(
        &self,
        pool: u32,
        name: &[u8],
        version: u64,
        from: u64,
        end: u64,
        epoch: u64,
    ) -> Result<(), ClientError> {
        let needs = if epoch != 0 {
            hyperstor_proto::FS_SNAPSHOT_VERSION
        } else if end == hyperstor_proto::FENCE_TO_END {
            hyperstor_proto::FS_DATA_VERSION
        } else {
            hyperstor_proto::FS_PUNCH_VERSION
        };
        let (msg, _) = self
            .send_primary(
                pool,
                Route::Object {
                    ns: hyperstor_placement::NS_FS,
                    name,
                },
                0,
                needs,
                Payload::Copy(&[]),
                &|to, key| Msg::FsFence {
                    to,
                    key,
                    version,
                    from,
                    end,
                    epoch,
                },
            )
            .await?;
        match msg {
            Msg::ExecOk => Ok(()),
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// The protocol version that object `name` of namespace `ns` in
    /// `pool`'s primary speaks, by this client's connection to it: what a
    /// caller checks before it commits to something only newer primaries
    /// do (a punched hole's fences, D483).
    pub async fn primary_version(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
    ) -> Result<u16, ClientError> {
        let mut last = String::new();
        for attempt in 0..RETRIES {
            if attempt > 0 {
                sleep(Duration::from_millis((10 * attempt as u64).min(200))).await;
                let _ = self.refresh_map().await;
            }
            let map = self.map();
            let Some(p) = map.pools.get(&pool) else {
                last = format!("unknown pool {pool}");
                continue;
            };
            let pg = p.pg_of_key(ns, name);
            let Some(primary) = map.pg(pool, pg).and_then(|i| i.primary()) else {
                last = format!("PG {pool}.{pg} has no primary");
                continue;
            };
            let Some(addr) = self.addr_of(&map, primary) else {
                last = format!("device {primary} has no address");
                continue;
            };
            match self.conn(addr).await {
                Ok(c) => return Ok(c.version()),
                Err(e) => last = e.to_string(),
            }
        }
        Err(ClientError::Exhausted(RETRIES, last))
    }

    /// Reads `len` bytes at `off` of object `name` of namespace `ns`, both
    /// multiples of 4096; past its end, zeros. A missing object is
    /// `Server { code: NotFound, .. }`.
    pub async fn read_object(
        &self,
        pool: u32,
        ns: u8,
        name: &[u8],
        off: u64,
        len: u64,
    ) -> Result<Vec<u8>, ClientError> {
        if !off.is_multiple_of(4096) || !len.is_multiple_of(4096) {
            return Err(ClientError::Unaligned);
        }
        let (msg, payload) = self
            .to_primary(pool, Route::Object { ns, name }, 0, &[], &|to, key| {
                Msg::Read { to, key, off, len }
            })
            .await?;
        match msg {
            Msg::ReadOk { crcs } => {
                verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                Ok(payload)
            }
            // A content object holds no references: one answered so is
            // refused, never followed again.
            Msg::ReadRefsOk { crcs, refs, .. } if ns != hyperstor_proto::NS_CAS => {
                let mut payload = payload;
                Box::pin(self.fill_refs(pool, &mut payload, &refs)).await?;
                verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                Ok(payload)
            }
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// Reads the blocks a reference names from its content object in
    /// `pool` (dedup, 34-dedup.md §37.10.4), each checked against the
    /// reference's CRC: what the client's check of the read would catch,
    /// caught at the content object.
    pub async fn read_content(&self, pool: u32, r: &WireRef) -> Result<Vec<u8>, ClientError> {
        let n = r.crcs.len() as u64;
        // Any copy is current: a content object never changes (D505).
        if let Some(data) = self.read_content_at_member(pool, r).await {
            return Ok(data);
        }
        let data = self
            .read_object(
                pool,
                hyperstor_proto::NS_CAS,
                &r.name(),
                r.offset as u64 * BLOCK,
                n * BLOCK,
            )
            .await?;
        if block_crcs(&data) != r.crcs {
            return Err(ClientError::Checksum);
        }
        Ok(data)
    }

    /// One try of [`Self::read_content`] at a member of the content
    /// object's PG other than its primary, chosen by the content id, so a
    /// content many volumes refer to is read from every copy, not one
    /// device (D505). Content objects never change, so any copy that has
    /// one is current. None, for the primary to answer, when the pool
    /// isn't replicated, the choice is the primary, or the member
    /// answers anything but the blocks the reference names.
    async fn read_content_at_member(&self, pool: u32, r: &WireRef) -> Option<Vec<u8>> {
        let map = self.map();
        let p = map.pools.get(&pool)?;
        if p.kind != hyperstor_map::PoolKind::Replicated {
            return None;
        }
        let name = r.name();
        let pg = p.pg_of_key(hyperstor_proto::NS_CAS, &name);
        let info = map.pg(pool, pg)?;
        let members: Vec<u32> = info
            .acting
            .iter()
            .copied()
            .filter(|d| *d != hyperstor_map::NO_DEVICE && map.live(*d))
            .collect();
        if members.len() < 2 {
            return None;
        }
        let pick = members[(r.content[0] as usize) % members.len()];
        if Some(pick) == info.primary() {
            return None;
        }
        let conn = self.conn(self.addr_of(&map, pick)?).await.ok()?;
        let ask = Msg::Read {
            to: Target {
                pool,
                pg,
                map_epoch: map.epoch,
                pg_epoch: info.epoch,
                lease: 0,
            },
            key: WireKey {
                ns: hyperstor_proto::NS_CAS,
                name,
                version: 0,
            },
            off: r.offset as u64 * BLOCK,
            len: r.crcs.len() as u64 * BLOCK,
        };
        match conn.call(&ask, &[]).await.ok()? {
            (Msg::ReadOk { crcs }, data) if crcs == r.crcs && block_crcs(&data) == r.crcs => {
                self.member_reads.set(self.member_reads.get() + 1);
                Some(data)
            }
            _ => None,
        }
    }

    /// Content objects read from a member other than their PG's primary
    /// ([`Self::read_content`]).
    pub fn member_reads(&self) -> u64 {
        self.member_reads.get()
    }

    /// Fills the blocks of `buf` (a read's payload) that `refs` name from
    /// their content objects (D505).
    async fn fill_refs(
        &self,
        pool: u32,
        buf: &mut [u8],
        refs: &[WireRef],
    ) -> Result<(), ClientError> {
        for r in refs {
            let data = self.read_content(pool, r).await?;
            let at = r.at as usize * BLOCK as usize;
            let end = at + data.len();
            if end > buf.len() {
                return Err(ClientError::Rpc(RpcError::Protocol(format!(
                    "a reference past the read: block {}",
                    r.at
                ))));
            }
            buf[at..end].copy_from_slice(&data);
        }
        Ok(())
    }

    /// The epochs of file chunk `name`'s versions in `pool` (D508),
    /// oldest first; none for a chunk never written.
    pub async fn file_versions(&self, pool: u32, name: &[u8]) -> Result<Vec<u64>, ClientError> {
        let (msg, _) = self
            .to_primary(pool, Route::File { name, epoch: 0 }, 0, &[], &|to, key| {
                Msg::Versions { to, key }
            })
            .await?;
        match msg {
            Msg::VersionsOk { versions } => Ok(versions),
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// Deletes file chunk `name`'s versions with epochs from `from` to
    /// `upto`, both included (D519). Safe to send again.
    pub async fn drop_file_versions(
        &self,
        pool: u32,
        name: &[u8],
        from: u64,
        upto: u64,
    ) -> Result<(), ClientError> {
        let (msg, _) = self
            .to_primary(pool, Route::File { name, epoch: 0 }, 0, &[], &|to, key| {
                Msg::DropVersions {
                    to,
                    key,
                    from,
                    upto,
                }
            })
            .await?;
        match msg {
            Msg::ExecOk => Ok(()),
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }

    /// Merges file chunk `name`'s versions `from` into its version at
    /// `into` without copying (D104, D519): each block `into` lacks is
    /// taken from the first of `from` that holds it, so list them newest
    /// first; then they are gone. One already gone is passed over, so it
    /// is safe to send again.
    pub async fn absorb_file_versions(
        &self,
        pool: u32,
        name: &[u8],
        into: u64,
        from: &[u64],
    ) -> Result<(), ClientError> {
        let ops: Vec<hyperstor_proto::WireOp> = from
            .iter()
            .map(|e| hyperstor_proto::WireOp::Absorb(*e))
            .collect();
        self.exec_at(pool, Route::File { name, epoch: into }, &ops)
            .await
    }

    /// Writes `data` (whole blocks) at `off` of file chunk `name`'s
    /// version at `epoch` as an operation list, for a clone's flatten
    /// (D532): neither the lineage's write floor nor a cut's data version
    /// is checked, as what it writes is what the clone already reads at
    /// that epoch, through its parents. Safe to send again.
    pub async fn put_file_version(
        &self,
        pool: u32,
        name: &[u8],
        epoch: u64,
        off: u64,
        data: Vec<u8>,
    ) -> Result<(), ClientError> {
        if !off.is_multiple_of(BLOCK) || !(data.len() as u64).is_multiple_of(BLOCK) {
            return Err(ClientError::Unaligned);
        }
        self.exec_at(
            pool,
            Route::File { name, epoch },
            &[Client::write_op(off, data)],
        )
        .await
    }

    /// Reads `len` bytes at `off` of file chunk `name` (D508) through
    /// `layers`, each a branch and the oldest and newest epochs of it to
    /// read, the first first: each block from the newest version that
    /// holds it. Both multiples of 4096; a block no layer holds, and a
    /// chunk with no version, read as zeros.
    pub async fn read_file(
        &self,
        pool: u32,
        name: &[u8],
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
    ) -> Result<Vec<u8>, ClientError> {
        self.read_file_checked(pool, name, layers, off, len, 0)
            .await
    }

    /// [`Self::read_file`] by a reader whose head epoch is `check - 1`:
    /// a primary of [`hyperstor_proto::FS_ROLLBACK_VERSION`] refuses it
    /// (`Snapshotted`) once the lineage's write floor is above that
    /// (D526). 0: unchecked.
    pub async fn read_file_checked(
        &self,
        pool: u32,
        name: &[u8],
        layers: &[(u32, u64, u64)],
        off: u64,
        len: u64,
        check: u64,
    ) -> Result<Vec<u8>, ClientError> {
        if !off.is_multiple_of(4096) || !len.is_multiple_of(4096) {
            return Err(ClientError::Unaligned);
        }
        let (msg, payload) = self
            .to_primary(
                pool,
                Route::File { name, epoch: check },
                0,
                &[],
                &|to, key| Msg::ReadAt {
                    to,
                    key,
                    layers: layers.to_vec(),
                    off,
                    len,
                },
            )
            .await?;
        match msg {
            Msg::ReadAtOk { crcs, .. } => {
                verify_crcs(&payload, &crcs).map_err(|_| ClientError::Checksum)?;
                Ok(payload)
            }
            m => Err(ClientError::Rpc(RpcError::Protocol(format!(
                "unexpected {m:?}"
            )))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn addrs(n: u16) -> Vec<SocketAddr> {
        (0..n)
            .map(|i| SocketAddr::from(([127, 0, 0, 1], 9000 + i)))
            .collect()
    }

    /// A member backing off is skipped: the next not backing off is
    /// tried, wrapping around the list (#421).
    #[test]
    fn a_member_backing_off_is_skipped() {
        let m = addrs(3);
        let now = Instant::now();
        let mut h = HashMap::new();
        assert_eq!(pick_member(&m, 0, &h, now), 0);
        h.insert(
            m[0],
            MemberHealth {
                failures: 1,
                skip_until: Some(now + Duration::from_secs(1)),
                answered: None,
            },
        );
        assert_eq!(pick_member(&m, 0, &h, now), 1);
        h.insert(m[2], h[&m[0]]);
        assert_eq!(pick_member(&m, 2, &h, now), 1);
        // Its backoff over, it is tried again.
        assert_eq!(pick_member(&m, 0, &h, now + Duration::from_secs(2)), 0);
    }

    /// Every member backing off: the one that answered last, never one
    /// that hasn't answered at all (a gone host first in `--meta`); with
    /// none ever answered, the current one.
    #[test]
    fn with_every_member_backing_off_the_last_to_answer_is_tried() {
        let m = addrs(3);
        let now = Instant::now();
        let later = Some(now + Duration::from_secs(5));
        let mut h: HashMap<SocketAddr, MemberHealth> = m
            .iter()
            .map(|a| {
                (
                    *a,
                    MemberHealth {
                        failures: 2,
                        skip_until: later,
                        answered: None,
                    },
                )
            })
            .collect();
        assert_eq!(pick_member(&m, 1, &h, now), 1);
        h.get_mut(&m[2]).unwrap().answered = Some(now - Duration::from_secs(3));
        h.get_mut(&m[1]).unwrap().answered = Some(now - Duration::from_secs(1));
        assert_eq!(pick_member(&m, 0, &h, now), 1);
    }

    /// The backoff doubles with each failure in a row, up to its cap.
    #[test]
    fn a_member_s_backoff_doubles_to_its_cap() {
        let waits: Vec<u64> = (1..=8).map(|f| member_backoff(f).as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30, 30]);
    }

    /// A metadata server's certificate (D476) sends clients' messages,
    /// such as a blocklist or a key–value read, and nothing of a node's.
    #[test]
    fn a_metadata_server_sends_clients_messages_only() {
        let who = rpc::Identity {
            cluster: "c".into(),
            role: rpc::Role::Fsmeta,
            id: "fs-1".into(),
        };
        let map = ClusterMap::new(1);
        let ok = |m: &Msg| may_send(true, Some(&who), m, &map);
        assert!(ok(&Msg::Blocklist { ids: vec![7] }).is_ok());
        assert!(ok(&Msg::Timestamps { count: 1 }).is_ok());
        assert!(ok(&Msg::Heartbeat { node: 1 }).is_err());
    }

    /// D475, D476: only a metadata server's certificate heartbeats as one,
    /// and only as its own id.
    #[test]
    fn a_metadata_server_heartbeats_as_itself_only() {
        let as_role = |role, id: &str| rpc::Identity {
            cluster: "c".into(),
            role,
            id: id.into(),
        };
        let map = ClusterMap::new(1);
        let beat = |id: &str| Msg::FsHeartbeat {
            id: id.into(),
            addr: "127.0.0.1:7450".into(),
        };
        let fsmeta = as_role(rpc::Role::Fsmeta, "fs-1");
        assert!(may_send(true, Some(&fsmeta), &beat("fs-1"), &map).is_ok());
        let e = may_send(true, Some(&fsmeta), &beat("fs-2"), &map).unwrap_err();
        assert!(e.contains("may not heartbeat as metadata server"), "{e}");
        for role in [rpc::Role::Host, rpc::Role::Node, rpc::Role::S3] {
            assert!(may_send(true, Some(&as_role(role, "fs-1")), &beat("fs-1"), &map).is_err());
        }
        // A client's call to a metadata server is a client's.
        assert!(
            may_send(
                true,
                Some(&as_role(rpc::Role::Host, "h")),
                &Msg::FsCall,
                &map
            )
            .is_ok()
        );
    }
}
