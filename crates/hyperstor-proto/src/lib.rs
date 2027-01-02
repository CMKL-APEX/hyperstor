//! The framed wire protocol (spec/13-protocol.md §13.1, D5).
//!
//! A frame is a fixed 32-byte header, a typed body and an optional payload
//! (block data, never interpreted by the framing):
//!
//! ```text
//! magic u32 | version u16 | kind u16 | flags u32 | request id u64
//! body len u32 | payload len u32 | header CRC32C u32
//! ```
//!
//! Bodies use the fixed little-endian layouts of `hyperstor-codec`. Block
//! data carries one CRC32C per 4 KiB block in the body, checked by the
//! receiver before it touches the data.

use hyperstor_codec::{Dec, DecodeError, Enc, crc32c};

pub mod perf;
pub mod space;
use thiserror::Error;

pub const MAGIC: u32 = 0x4853_5452; // "HSTR"
/// The protocol's version, which `Hello` and `HelloOk` exchange; what a
/// peer may be sent depends on what it answered. 2: [`Target::lease`],
/// delegates and per-volume fencing (D150, D152). 3: [`Msg::Host`], sent
/// only to a peer whose `HelloOk` answers 3 or more (D261). 4:
/// [`WireOp::WriteCrcs`] in operation lists (D279). 5:
/// [`Msg::LeasePromote`] (D351). 6: [`WireOp::ZeroRange`] in a client's
/// operation lists (D357). 7: [`Msg::Capability`] and [`Code::Denied`]
/// (D363, D371). 8: [`Msg::StartTls`] (D25, D373). 12:
/// [`Msg::StartTlsOffer`] and [`Msg::StartTlsEncrypted`] (D406). 13:
/// transactions (32-kv-transactions.md §35): [`WireOp::AssertKvEmpty`],
/// [`WireOp::AssertReadsBefore`], a [`Msg::Lookup`] with a read
/// timestamp, [`Msg::Timestamps`] and [`Code::ReadAfter`] (D431, D446).
/// 14: [`Msg::StartRdma`] (13-protocol.md §13.2). 15: large payloads of a
/// session moved to RDMA go by reads and writes that the answerer
/// starts (13-protocol.md §13.2, D13). 16: hsfs metadata servers
/// ([`Msg::FsHeartbeat`], [`Msg::FsCall`], [`Msg::FsReply`]; D468, D475)
/// and the map's format 29 that lists them. 17: file data versions at
/// primaries ([`Msg::FsWrite`], [`Msg::FsFence`], [`Code::Truncated`];
/// D483). 18: a fence over a range, [`Msg::FsFence`]'s `end` (a punched
/// hole, D483). 19: filesystem snapshots (D508): file chunks written under
/// epochs, [`Msg::FsFloor`], [`Code::Snapshotted`], [`Msg::FsFence`]'s
/// `epoch`, and the map's format 30 with write floors. 20: old versions
/// collected below the safe point (32-kv-transactions.md §35.6):
/// [`Msg::SafePoint`], [`Msg::KvHold`], [`WireOp::AssertAttrAtMost`] and
/// [`Code::TooOld`] (D512–D514). 21: dedup's
/// references ([`Msg::ReadRefsOk`] answering a read, [`WireOp::Refer`] in
/// operation lists; 34-dedup.md §37.10.4, D505). 22: a file chunk's read
/// refused [`Code::Snapshotted`] when its `key.version`, the reader's head
/// epoch plus one, is at or below the lineage's write floor (D526). 23:
/// that floor is the one of the read's first layer's branch, the reader's
/// own (a clone's, D529), not that of the branch its chunk is named by.
/// 24: dedup's sweeps ([`Msg::DedupSweep`]; 34-dedup.md §37.10.6, D494).
/// 25: a dedup lookup names its chunk version, and a content PG asks that
/// chunk's PG to convert it ([`Msg::DedupConvert`]; §37.10.3, D546).
/// 26: dedup's accounting and `undo` (D555): [`Msg::DedupSweep`]'s
/// `bytes`, [`Msg::DedupSweepOk`]'s `pool`, and [`Msg::DedupUndo`].
/// 27: [`Msg::DedupUndo`]'s `rate_mib` (D566). 28: its [`UndoPace`], a
/// rate in KiB/s and a time limit (D567). 29: hsfs quotas (29-hsfs.md
/// §32.12, D558, D561): [`Msg::FsBeat`] and [`Msg::FsBeatOk`], and the
/// map's format 33 with the filesystems over a quota. 30: the map's
/// format 34, with the sweep rates of pools with dedup off (D570). 31:
/// owners of ids ([`Msg::FsOwner`]; 29-hsfs.md §32.13, D591). 32:
/// [`Msg::StartRdma`]'s and [`Msg::StartRdmaOk`]'s `mtu` (D581). 33:
/// [`Msg::DedupSweep`]'s `freed` and [`SweptPool`]'s `free_held` (D588).
/// 34: [`Msg::Referring`] (D601).
pub const VERSION: u16 = 34;
/// The first version that lists the content a copy refers to
/// ([`Msg::Referring`], D601): what a sweep wants of every member of a PG
/// before the PG is reported.
pub const REFERRING_VERSION: u16 = 34;
/// The first version whose nodes say which PGs they freed after a sweep
/// ([`Msg::DedupSweep`]'s `freed`) and stop when it is cancelled
/// ([`SweptPool`]'s `free_held`; 34-dedup.md §37.10.6, D588): what the map
/// service wants of every storage node that is up before it starts a
/// `dedup-free` operation.
pub const FREED_VERSION: u16 = 33;
/// The first version that says its port's path MTU in
/// [`Msg::StartRdma`] and [`Msg::StartRdmaOk`], so both ends use the
/// smaller (D581): what the map service wants of every storage node that
/// is up before a network lists `roce` (D582).
pub const PATH_MTU_VERSION: u16 = 32;
/// The first version that reads a map with a pool's sweep rate while its
/// dedup is off (format 34, 34-dedup.md §37.10.6, D570): what the map
/// service wants of every storage node that is up before it puts one in
/// the map.
pub const SWEEP_RATE_VERSION: u16 = 30;
/// The first version that reads a map with filesystems over a quota
/// (format 33, D558), and whose map service answers [`Msg::FsBeat`]: what
/// the map service wants of every storage node that is up before it puts
/// one in the map, and what a metadata server wants of the map service.
pub const FS_QUOTA_VERSION: u16 = 29;
/// The first version that decodes [`Msg::DedupUndo`]'s [`UndoPace`]
/// (34-dedup.md §37.10.7, D567).
pub const UNDO_PACE_VERSION: u16 = 28;
/// The first version that decodes [`Msg::DedupUndo`]'s `rate_mib`
/// (34-dedup.md §37.10.7, D566).
pub const UNDO_RATE_VERSION: u16 = 27;
/// The first version that decodes [`Msg::DedupSweep`]'s `bytes` and
/// answers its [`Msg::DedupSweepOk`] with `pool`, and the first whose
/// nodes answer [`Msg::DedupUndo`] (34-dedup.md §37.10.5, §37.10.7; D555).
pub const ACCOUNTING_VERSION: u16 = 26;
/// The first version that decodes [`Msg::DedupLookup`]'s `from` and
/// [`Msg::DedupConvert`] (34-dedup.md §37.10.3, D546).
pub const CONVERT_VERSION: u16 = 25;
/// The first version whose map service runs dedup's sweeps and answers
/// [`Msg::DedupSweep`] (34-dedup.md §37.10.6).
pub const SWEEP_VERSION: u16 = 24;
/// The first version whose primaries check a file chunk's read against
/// the floor of its first layer's branch (D529): what the map service
/// wants of every storage node that is up before a filesystem is cloned.
pub const FS_CLONE_VERSION: u16 = 23;
/// The first version whose primaries check a file chunk's read against
/// its lineage's write floor, when the read carries the reader's head
/// epoch (D526): what the map service wants of every storage node that
/// is up before a filesystem is rolled back.
pub const FS_ROLLBACK_VERSION: u16 = 22;
/// The first version whose primaries check a file chunk's write against
/// its lineage's write floor in the map, keep a fence's older epochs, and
/// read a map with floors (format 30, D508): what the map service wants of
/// every storage node that is up before it sets a floor, and what a client
/// wants of a primary before it writes under an epoch other than 0.
pub const FS_SNAPSHOT_VERSION: u16 = 19;
/// The first version a primary answers with [`Msg::ReadRefsOk`], whose
/// clients read content objects themselves, and that takes
/// [`WireOp::Refer`] (D505).
pub const REFS_VERSION: u16 = 21;
/// The first version whose primaries take a [`Msg::FsFence`] with an
/// `end`: a fence over a range, not to the file's end (D483).
pub const FS_PUNCH_VERSION: u16 = 18;
/// The first version whose primaries take [`Msg::FsWrite`] and
/// [`Msg::FsFence`] (D483).
pub const FS_DATA_VERSION: u16 = 17;
/// A [`Msg::FsFence`]'s `end` for a cut to the file's end (a truncate or
/// a reclaim): sent as a version 17 fence, with no `end`.
pub const FENCE_TO_END: u64 = u64::MAX;
/// The first version that decodes [`Msg::FsHeartbeat`] and reads a map
/// listing metadata servers (format 29, D475): what the map service wants
/// of every storage node that is up before it lists one.
pub const FSMETA_VERSION: u16 = 16;
/// The first version whose sessions on RDMA move large payloads by
/// reads and writes, and name buffers for them in their chunks.
pub const BULK_VERSION: u16 = 15;
/// The first version that decodes [`Msg::StartRdma`], and may move a
/// session to RDMA (13-protocol.md §13.2).
pub const RDMA_VERSION: u16 = 14;
/// The first version whose primaries take transactions' operations and
/// reads, and whose map service hands out timestamps (D428, D431, D446).
pub const TXN_VERSION: u16 = 13;
/// The first version whose primaries decide [`WireOp::AssertAttrAtMost`]
/// and whose range primaries collect old versions (D512, D514).
pub const COLLECT_VERSION: u16 = 20;
/// The version whose storage nodes refuse by certificate role, and
/// everything unauthenticated in mode `require` (D377), and key their
/// pings (D379): what the map service wants of every node before it sets
/// that mode. 10 refused by role and pinged without a key, which a node
/// of 11 ignores in `require`.
pub const AUTHZ_VERSION: u16 = 11;
/// The version whose storage nodes and clients read a map with revoked
/// certificates (format 24; D384) and refuse them.
pub const REVOKED_VERSION: u16 = 9;
/// The first version that decodes [`Msg::StartTlsOffer`], and may keep
/// a session encrypted (D406; 30-data-path-tls.md §33.9).
pub const ENCRYPT_VERSION: u16 = 12;
/// The first version that decodes [`Msg::StartTls`] (D373).
pub const TLS_VERSION: u16 = 8;
/// The first version that decodes [`Msg::Capability`] (D363).
pub const CAPABILITY_VERSION: u16 = 7;
/// The first version whose primaries take [`WireOp::ZeroRange`] (D357).
pub const ZERO_RANGE_VERSION: u16 = 6;
/// The first version that decodes [`Msg::LeasePromote`] (D351).
pub const PROMOTE_VERSION: u16 = 5;
/// The first version that decodes [`WireOp::WriteCrcs`] (D279).
pub const WRITE_CRCS_VERSION: u16 = 4;
/// The oldest version this build still talks to: what it sends in
/// `Hello` as `min_version`.
pub const OLDEST_VERSION: u16 = 2;
/// The frame header's own version, written in every header: its layout,
/// not the protocol's, so a newer protocol never stops an older peer from
/// reading frames (I311). Unchanged since version 2; a peer refuses
/// another, so changing it needs every host installed at once.
pub const FRAME_VERSION: u16 = 2;
/// Header versions read besides [`FRAME_VERSION`]: builds between D261
/// and I311 wrote the protocol's version, 3, in their headers.
const FRAME_VERSIONS_READ: [u16; 2] = [FRAME_VERSION, 3];
pub const HEADER_LEN: usize = 32;
/// Limits that a receiver enforces before allocating.
pub const MAX_BODY: usize = 1 << 20;
pub const MAX_PAYLOAD: usize = 64 << 20;
/// Flag: this frame is a response.
pub const FLAG_RESPONSE: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub kind: u16,
    pub flags: u32,
    pub req: u64,
    pub body_len: u32,
    pub payload_len: u32,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FrameError {
    #[error("bad frame header")]
    BadHeader,
    #[error("unsupported protocol version {0}")]
    Version(u16),
    #[error("frame too large")]
    TooLarge,
    #[error("decode: {0}")]
    Decode(#[from] DecodeError),
    #[error("unknown message kind {0}")]
    Kind(u16),
    #[error("payload checksum mismatch at block {0}")]
    Checksum(usize),
}

impl Header {
    pub fn encode(&self) -> [u8; HEADER_LEN] {
        let mut e = Enc::with_capacity(HEADER_LEN);
        e.u32(MAGIC)
            .u16(FRAME_VERSION)
            .u16(self.kind)
            .u32(self.flags)
            .u64(self.req)
            .u32(self.body_len)
            .u32(self.payload_len);
        let c = crc32c(e.as_slice());
        e.u32(c);
        e.into_vec().try_into().unwrap()
    }

    pub fn decode(b: &[u8; HEADER_LEN]) -> Result<Self, FrameError> {
        let mut d = Dec::new(b);
        if d.u32()? != MAGIC {
            return Err(FrameError::BadHeader);
        }
        let v = d.u16()?;
        let h = Header {
            kind: d.u16()?,
            flags: d.u32()?,
            req: d.u64()?,
            body_len: d.u32()?,
            payload_len: d.u32()?,
        };
        let c = d.u32()?;
        if crc32c(&b[..HEADER_LEN - 4]) != c {
            return Err(FrameError::BadHeader);
        }
        if !FRAME_VERSIONS_READ.contains(&v) {
            return Err(FrameError::Version(v));
        }
        if h.body_len as usize > MAX_BODY || h.payload_len as usize > MAX_PAYLOAD {
            return Err(FrameError::TooLarge);
        }
        Ok(h)
    }
}

/// Error codes carried by [`Msg::Error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum Code {
    /// The sender's map is older than the receiver's.
    StaleMap = 1,
    /// The receiver isn't the PG's primary in this epoch.
    NotPrimary = 2,
    NotFound = 3,
    Checksum = 4,
    NoSpace = 5,
    Io = 6,
    Invalid = 7,
    /// Too few copies reachable to accept a write.
    Unavailable = 8,
    /// An assertion in an operation list failed.
    Conflict = 9,
    /// The connection's client instance is blocklisted: every lease it
    /// held is gone.
    Blocklisted = 10,
    /// The map service member isn't the leader; `detail` is the leader's
    /// map-service address when known, else empty (04-decisions.md D72).
    NotLeader = 11,
    /// Not now: retrying at once won't help (a snapshot whose volume's
    /// holder didn't quiesce in time).
    Busy = 12,
    /// The request's lease identity ([`Target::lease`]) is blocklisted:
    /// that volume's lease is gone, the client's others aren't (D150).
    Fenced = 13,
    /// The pool requires capabilities (D371) and the connection has shown
    /// none that allows the request (D363); `detail` says which.
    Denied = 14,
    /// A commit's [`WireOp::AssertReadsBefore`] doesn't hold: a read at its
    /// timestamp or later was served, or the primary doesn't know the reads
    /// served before it took the PG. `detail` is the primary's token, to
    /// send with the commit's next timestamp (D446).
    ReadAfter = 15,
    /// A file chunk's write under a data version older than the file's
    /// fence in the PG: a truncate cut it (D483). The client re-reads the
    /// inode before writing again.
    Truncated = 16,
    /// A file chunk's write under an epoch older than its lineage's write
    /// floor in the map: a snapshot closed it (D508). The client asks the
    /// metadata server for the head epoch before writing again. Also a
    /// checked read by a reader whose head is below the floor: a snapshot
    /// or a rollback since (D526).
    Snapshotted = 17,
    /// A transactional read at a timestamp below the range's safe point:
    /// its versions may have been collected (D514). The library aborts the
    /// transaction; a new one starts above it.
    TooOld = 18,
}

impl Code {
    pub fn from_u16(v: u16) -> Self {
        match v {
            1 => Code::StaleMap,
            2 => Code::NotPrimary,
            3 => Code::NotFound,
            4 => Code::Checksum,
            5 => Code::NoSpace,
            6 => Code::Io,
            8 => Code::Unavailable,
            9 => Code::Conflict,
            10 => Code::Blocklisted,
            11 => Code::NotLeader,
            12 => Code::Busy,
            13 => Code::Fenced,
            14 => Code::Denied,
            15 => Code::ReadAfter,
            16 => Code::Truncated,
            17 => Code::Snapshotted,
            18 => Code::TooOld,
            _ => Code::Invalid,
        }
    }
}

/// Identifies an object on the wire: the engine key without pool and PG,
/// which travel in the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireKey {
    pub ns: u8,
    pub name: Vec<u8>,
    pub version: u64,
}

impl WireKey {
    fn enc(&self, e: &mut Enc) {
        e.u8(self.ns).bytes(&self.name).u64(self.version);
    }
    fn dec(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            ns: d.u8()?,
            name: d.bytes()?.to_vec(),
            version: d.u64()?,
        })
    }
}

/// How a node paces one batch of [`Msg::DedupUndo`] (D567): the leader
/// splits the pool's budget over the devices it asks, so a device's share
/// can be well under 1 MiB/s.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UndoPace {
    /// The most the batch rewrites per second, in KiB (at least 1).
    pub kib_s: u32,
    /// How long the batch may go on, in milliseconds; 0, no limit. A
    /// batch ends at its first chunk past it, so a node stops writing
    /// within about this long once the leader stops asking.
    pub ms: u32,
}

/// Where a request is addressed, and under which lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Target {
    pub pool: u32,
    pub pg: u32,
    pub map_epoch: u64,
    pub pg_epoch: u64,
    /// The lease identity the request acts under (D150): a volume's
    /// holder's, or one of its delegates'; 0 for none (peers, the map
    /// service, tools). Storage nodes refuse a request whose identity is
    /// blocklisted, as they refuse one from a blocklisted instance.
    pub lease: u64,
}

impl Target {
    fn enc(&self, e: &mut Enc) {
        e.u32(self.pool)
            .u32(self.pg)
            .u64(self.map_epoch)
            .u64(self.pg_epoch)
            .u64(self.lease);
    }
    fn dec(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(Self {
            pool: d.u32()?,
            pg: d.u32()?,
            map_epoch: d.u64()?,
            pg_epoch: d.u64()?,
            lease: d.u64()?,
        })
    }
}

/// Messages. Data travels in the frame's payload; its per-block CRCs travel
/// in the body (`crcs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
    Hello {
        min_version: u16,
        max_version: u16,
        /// Client id, or node id for storage nodes.
        id: u64,
        /// Random per process (06-metadata.md §4.1, blocklist).
        instance: u64,
    },
    HelloOk {
        version: u16,
        node: u64,
        map_epoch: u64,
    },
    Ping,
    Pong,
    GetMap {
        have_epoch: u64,
    },
    /// An encoded cluster map (by `hyperstor-meta`).
    Map {
        epoch: u64,
        map: Vec<u8>,
    },
    Write {
        to: Target,
        key: WireKey,
        off: u64,
        crcs: Vec<u32>,
    },
    WriteOk {
        revision: u64,
    },
    Read {
        to: Target,
        key: WireKey,
        off: u64,
        len: u64,
    },
    ReadOk {
        crcs: Vec<u32>,
    },
    /// Client to primary: apply the operation list in the payload
    /// ([`encode_ops`]) to one object atomically, if its assertions hold
    /// (06-metadata.md §4.2: compare-and-set on `.meta` objects).
    Exec {
        to: Target,
        key: WireKey,
    },
    ExecOk,
    /// Primary to replica: apply an operation list's effects (no
    /// assertions: the primary decided them), in order with writes.
    ReplExec {
        to: Target,
        seq: u64,
        key: WireKey,
    },
    /// Client to primary: an object's size, attributes, and the
    /// key–value entries in `[kv_from, kv_to)` (none: to the end), at most
    /// `kv_limit` of them. `sized` also asks for the table's byte count
    /// ([`Looked::kv_bytes`], 25-kv-ranges.md §28.2): it is sent as its own
    /// kind, `LOOKUP_SIZED`, which only a build that has it is asked, so
    /// `Lookup` and its answer stay as older builds read them.
    Lookup {
        to: Target,
        key: WireKey,
        kv_from: Vec<u8>,
        kv_to: Option<Vec<u8>>,
        kv_limit: u32,
        sized: bool,
        /// A transaction's start timestamp, 0 if none: the primary keeps
        /// it as the object's read mark and answers once the commits it
        /// decided on the object are applied (D446). Sent as its own kind,
        /// `LOOKUP_READ`, only to a primary of [`TXN_VERSION`] or later.
        read_ts: u64,
    },
    /// Whether the object exists; if it does, the payload is a
    /// [`Looked`] ([`encode_looked`]).
    LookupOk {
        found: bool,
    },
    /// Primary to a member: replace the object with the payload's
    /// ([`encode_object`]): data, size, attributes and key–value table.
    PushObject {
        to: Target,
        key: WireKey,
    },
    /// Primary to a member: add the payload's key–value entries
    /// ([`encode_pairs`]) to the object the last [`Msg::PushObject`] on
    /// this connection replaced. An object whose table doesn't fit one
    /// frame ([`MAX_PAYLOAD`]) is pushed as a `PushObject` with the first
    /// part, then `PushKv` for the rest, in order (09-replication.md §8.3).
    PushKv {
        to: Target,
        key: WireKey,
    },
    /// Primary to replica: apply this write (09-replication.md §8.1).
    Repl {
        to: Target,
        seq: u64,
        key: WireKey,
        off: u64,
        crcs: Vec<u32>,
    },
    ReplOk {
        revision: u64,
    },
    /// Storage node to map service: still alive (06-metadata.md §4.1).
    Heartbeat {
        node: u32,
    },
    /// Renews the sender's map lease (09-replication.md §8.4, 04-decisions.md
    /// D42): it may serve PG I/O for `lease_ms` from when it sent the
    /// heartbeat. 0 revokes the lease.
    HeartbeatOk {
        map_epoch: u64,
        lease_ms: u32,
    },
    /// Map service to a storage reactor: stop serving these PGs until you
    /// have a map of at least `epoch`; answer once every write already
    /// accepted for them has been answered.
    Fence {
        epoch: u64,
        pgs: Vec<(u32, u32)>,
    },
    FenceOk,
    /// Map service to a storage reactor: a newly published map.
    MapPush {
        epoch: u64,
        map: Vec<u8>,
    },
    MapPushOk,
    /// Storage node to map service: `peer` hasn't answered `reporter`'s
    /// pings for the peer timeout (04-decisions.md D40).
    PeerDown {
        reporter: u32,
        peer: u32,
    },
    PeerDownOk,
    /// Storage node to map service: `reporter`'s pings to the endpoint
    /// `addr` go unanswered for the peer timeout while the peer answers on
    /// another path (26-networks.md §29.7, D210). Answered `PeerDownOk`.
    EndpointDown {
        reporter: u32,
        addr: std::net::SocketAddr,
    },
    /// Storage node to map service: its network ports every 10 s, for
    /// the fabric reconciler (26-networks.md §29.8, D203, D208). Answered
    /// `Noted`.
    PortReport {
        node: u32,
        ports: Vec<PortSample>,
    },
    /// Client to storage node or map service, after `Hello`, when the
    /// peer's `HelloOk` answered version 3 or more: the host the client
    /// runs on, as it names itself (`--host`, D261), for realm bindings
    /// (D259). Answered `Noted`.
    Host {
        name: String,
    },
    /// Caller to a storage node or the map service, right after `Hello`,
    /// when `HelloOk` answered [`TLS_VERSION`] or more and the caller has
    /// an identity: start TLS on this connection (D373;
    /// 30-data-path-tls.md §33.3). Answered `StartTlsOk`, after which the
    /// next bytes both ways are the handshake, or `Error` with
    /// [`Code::Invalid`] where the peer has no identity or the cluster's
    /// mode is `off`, after which frames go on unauthenticated. The
    /// caller sends nothing else until it has the answer.
    StartTls,
    StartTlsOk,
    /// [`Msg::StartTls`] to a peer whose `HelloOk` answered
    /// [`ENCRYPT_VERSION`] or more (D406; 30-data-path-tls.md §33.9):
    /// `encrypt` when the caller's map says the address it dialled is on
    /// a network not marked trusted and the cluster encrypts there.
    /// Answered `StartTlsOk` (the session turns back to plaintext),
    /// `StartTlsEncrypted` (it stays TLS: the caller asked, or the
    /// answerer's own map says so), or `Error` as `StartTls` is.
    StartTlsOffer {
        encrypt: bool,
    },
    StartTlsEncrypted,
    /// Caller to a storage node, once the session is set up (`Hello`, and
    /// TLS where the cluster has it) and before any request, when the
    /// node's `HelloOk` answered [`RDMA_VERSION`] or more: move this
    /// session's frames to an RDMA queue pair (13-protocol.md §13.2).
    /// The caller has made its queue pair and says how to reach it: its
    /// number, its first packet number, the port's LID and GID, how many
    /// chunks with bytes the answerer may have outstanding, and the
    /// largest chunk it takes; to a node of [`PATH_MTU_VERSION`] or more
    /// also `mtu`, its port's active path MTU in bytes, and both ends use
    /// the smaller (D581). Answered `StartRdmaOk` with the answerer's
    /// own, after which frames both ways go by the queue pairs and the
    /// connection stays open, idle; or `Error` with [`Code::Invalid`],
    /// after which they go on as before. The caller sends nothing else
    /// until it has the answer.
    StartRdma {
        qpn: u32,
        psn: u32,
        lid: u16,
        gid: u128,
        window: u32,
        chunk: u32,
        mtu: Option<u16>,
    },
    StartRdmaOk {
        qpn: u32,
        psn: u32,
        lid: u16,
        gid: u128,
        window: u32,
        chunk: u32,
        mtu: Option<u16>,
    },
    /// Client to storage node, after `Hello` and `Host`, when the node's
    /// `HelloOk` answered [`CAPABILITY_VERSION`] or more: a sealed
    /// capability (`hyperstor_pki::seal`; 29-hsfs.md §32.6, D363) for the
    /// connection to keep. Answered `Noted`, or `Error` with
    /// [`Code::Denied`] and why it doesn't open.
    Capability {
        sealed: Vec<u8>,
    },
    /// Storage node to map service: the host it runs on, by its host
    /// name, at start and every 30 s (D348), for people to find the
    /// machine. Answered `Noted`; an older map service refuses it as
    /// unknown.
    NodeHost {
        node: u32,
        name: String,
    },
    /// hsfs metadata server to map service: it serves at `addr` (an IP
    /// address and port) under its certificate's id `id` (D475), every
    /// 3 s. The map lists it until it is silent for 15 s. Answered
    /// `Noted`; [`Code::Unavailable`] while a storage node that is up
    /// can't read a map that lists one ([`FSMETA_VERSION`]); an older map
    /// service refuses it as unknown.
    FsHeartbeat {
        id: String,
        addr: String,
    },
    /// [`Msg::FsHeartbeat`] from a metadata server that also learns what
    /// `df` shows in mounts (D561): `rooms` is the version of the rooms it
    /// holds, 0 for none. Answered [`Msg::FsBeatOk`], or as
    /// `FsHeartbeat` is; sent only to a map service of
    /// [`FS_QUOTA_VERSION`] or later.
    FsBeat {
        id: String,
        addr: String,
        rooms: u64,
    },
    /// Its answer: the map's epoch, as `Noted`, and the rooms' version;
    /// the rooms themselves only when that isn't the version the server
    /// holds (an empty list then means none).
    FsBeatOk {
        map_epoch: u64,
        version: u64,
        rooms: Vec<space::FsRoom>,
    },
    /// hsfs metadata server to map service, at a mount for a VM that a
    /// user owns: the ids of owner `name` (D591), and whether stored gids
    /// `groups` may be shared with it. Answered `FsOwnerOk`, or
    /// [`Code::Denied`] for no such owner or a group that is some owner's.
    /// Only the leader answers, so an owner just made or deleted counts.
    FsOwner {
        name: String,
        groups: Vec<u32>,
    },
    /// Its extents: where each starts in the VM and as stored, and its
    /// length.
    FsOwnerOk {
        extents: Vec<(u32, u32, u32)>,
    },
    /// Metadata server to map service: whether a mount of a filesystem
    /// must say whose its ids are (`idmap=required`, D590), as `fs`, the
    /// filesystem then its parents, the nearest first, its project and
    /// its tenant have it set. Answered `FsIdmapOk` by the leader alone.
    FsIdmap {
        tenant: u32,
        project: u32,
        fs: Vec<u128>,
    },
    FsIdmapOk {
        required: bool,
    },
    /// Client to hsfs metadata server: one call, its request in the
    /// payload as `hyperstor-fsmeta` encodes it (D468). Answered
    /// `FsReply`, or `Error`.
    FsCall,
    /// Its answer, in the payload.
    FsReply,
    /// Client to primary: [`Msg::Write`] to a file chunk (D482) under the
    /// file's data version `version`: refused [`Code::Truncated`] when the
    /// file's fence in the PG is newer, [`Code::Unavailable`] while a
    /// fence of that version is still cutting (D483). Answered `WriteOk`.
    FsWrite {
        to: Target,
        key: WireKey,
        off: u64,
        crcs: Vec<u32>,
        version: u64,
    },
    /// Metadata server to primary: the fence `key` (a file's, for one
    /// segment and stripe slot, D483) takes data version `version`; once
    /// the file's writes in flight in the PG are answered, the file's
    /// bytes in the PG in `[from, end)` are dropped: chunks wholly in it
    /// deleted, the one holding `from` cut there when `end` is
    /// [`FENCE_TO_END`] (a truncate), and otherwise the range's blocks
    /// dropped and the partial ones zeroed (a punched hole). `end` is
    /// sent only when it isn't [`FENCE_TO_END`], and then only to a
    /// primary of [`FS_PUNCH_VERSION`] or later. An older version than the fence's is answered
    /// at once; the same version again cuts again only until one has
    /// finished. Only chunk versions at `epoch` or later are cut, those
    /// before it being snapshots' (D508); `epoch` is sent only when it
    /// isn't 0, with `end`, and then only to a primary of
    /// [`FS_SNAPSHOT_VERSION`] or later. Answered `ExecOk`.
    FsFence {
        to: Target,
        key: WireKey,
        version: u64,
        from: u64,
        end: u64,
        epoch: u64,
    },
    /// Metadata server or map service to map service: file chunks of
    /// `lineage` in `branch` may no longer be written under an epoch
    /// before `epoch` (a snapshot's, D508). Answered `FsFloorOk` once every
    /// storage node that is up holds a map that has it, or has lost its
    /// map lease; refused `Invalid` until every one speaks
    /// [`FS_SNAPSHOT_VERSION`]. A floor never goes down; one lower than
    /// the map's is answered at once.
    FsFloor {
        lineage: u128,
        branch: u32,
        epoch: u64,
    },
    FsFloorOk {
        map_epoch: u64,
    },
    /// Storage device to map service: the addresses whose connections it
    /// served without a certificate in the last minutes, with how many
    /// each (D373; 30-data-path-tls.md §33.4), every 10 s while the
    /// cluster's mode is `allow`: who `require` would cut off. All of
    /// them each time; an empty list clears the device's. Answered
    /// `Noted`; an older map service refuses it as unknown.
    Unauthenticated {
        device: u32,
        peers: Vec<(String, u32)>,
    },
    /// Primary to backfill target: replace the object with the payload
    /// (empty: delete it) (09-replication.md §8.5).
    Push {
        to: Target,
        key: WireKey,
        crcs: Vec<u32>,
    },
    PushOk,
    /// A PG's primary, in its dedup pass, to the primary of the PG that
    /// holds `ids`' content objects (34-dedup.md §37.10.3): what it knows
    /// of each content id of `domain`, with where its unit is (a hash of
    /// the chunk version and the unit), answered by [`Msg::DedupLookupOk`].
    /// Sent only to a node of [`REFS_VERSION`]; `from`, the chunk
    /// version's name and version in `to`'s pool, only to one of
    /// [`CONVERT_VERSION`], which records it with a candidate.
    DedupLookup {
        to: Target,
        domain: u64,
        ids: Vec<([u8; 32], u64)>,
        from: Option<(Vec<u8>, u64)>,
    },
    /// Per id, in order: [`DEDUP_NEW`] (now recorded as a candidate, or
    /// recorded at the same place before), [`DEDUP_SEEN`] (a unit
    /// elsewhere was) or [`DEDUP_PRESENT`] (its content object exists).
    DedupLookupOk {
        answers: Vec<u8>,
    },
    /// A content PG's primary to the primary of the PG `to` that holds
    /// chunk version (`name`, `version`), recorded as a candidate, once
    /// another unit stored its content (34-dedup.md §37.10.3, D546): the
    /// next pass reads the chunk again, without waiting for its round.
    /// Answered by [`Msg::DedupConvertOk`]; sent only to a node of
    /// [`CONVERT_VERSION`].
    DedupConvert {
        to: Target,
        name: Vec<u8>,
        version: u64,
    },
    DedupConvertOk,
    /// A PG's primary to the map service's leader (34-dedup.md §37.10.6,
    /// D494): the dedup sweeps of `pool`, with the PGs it scanned whole
    /// and marked for, as (PG, its PG epoch, the pool's PG count, sweep),
    /// each under one PG epoch from start to end. Empty `pgs` only asks.
    /// Answered by [`Msg::DedupSweepOk`]; sent only to a member of
    /// [`SWEEP_VERSION`].
    ///
    /// `bytes`, sent only to a member of [`ACCOUNTING_VERSION`] (and then
    /// always, empty for an ask), gives per PG of `pgs`, in order, the
    /// bytes its reference runs name and the bytes of its own content
    /// objects, as its scan found them (§37.10.5, D555).
    ///
    /// `freed`, sent only to a member of [`FREED_VERSION`] and with
    /// `bytes` (and then always, empty for none): the PGs whose content
    /// objects this primary freed, each with the complete sweep it freed
    /// for (D588).
    DedupSweep {
        pool: u32,
        pgs: Vec<(u32, u64, u32, u64)>,
        bytes: Option<Vec<(u64, u64)>>,
        freed: Option<Vec<(u32, u64)>>,
    },
    /// The pool's running sweep and the last one complete: `running` is
    /// `complete` while none runs. Content objects marked neither
    /// `complete` nor the one before are freed (D504).
    ///
    /// `pool`, only answering a [`Msg::DedupSweep`] that carried `bytes`:
    /// what the last complete sweep measured, bytes referenced and bytes
    /// in content objects (`None` until one did), and whether the pool is
    /// swept with dedup off, as it is while it holds content (D555).
    DedupSweepOk {
        running: u64,
        complete: u64,
        pool: Option<SweptPool>,
    },
    /// The map service's leader to the primary of PG `to`, for `hsctl
    /// pool dedup undo` (34-dedup.md §37.10.7, D555): rewrite up to
    /// `max_bytes` of the PG's referenced blocks back into blocks of their
    /// own. Answered by [`Msg::DedupUndoOk`]; sent only to a node of
    /// [`ACCOUNTING_VERSION`]. `pace`, how fast and how long the batch
    /// may write (D567), only to a node of [`UNDO_PACE_VERSION`]; without
    /// it, the pool's dedup rate and no time limit. From a leader of
    /// [`UNDO_RATE_VERSION`], a rate in MiB/s, decoded as a pace with no
    /// time limit.
    DedupUndo {
        to: Target,
        max_bytes: u64,
        pace: Option<UndoPace>,
    },
    /// What the batch rewrote, and the bytes the PG's reference runs still
    /// name after it.
    DedupUndoOk {
        rewritten: u64,
        left: u64,
    },
    /// Primary to a member or backfill target: list what you hold of the
    /// PG, as digests of each object's content (09-replication.md §8.5).
    /// With `deep`, first read every block of the PG and check its CRC: a
    /// damaged object's digest is [`DAMAGED`].
    Digests {
        to: Target,
        deep: bool,
    },
    /// The digests, in the payload ([`encode_digests`]).
    DigestsOk,
    /// Primary to a member, for scrub: list which blocks you hold of each
    /// object of the PG (D223). Copies whose digests agree hold the same
    /// data; they may still differ in blocks of zeros one holds and
    /// another has as holes, which reads through to a volume's older
    /// versions and its parent (issue #158).
    Holds {
        to: Target,
    },
    /// The blocks held, in the payload ([`encode_holds`]).
    HoldsOk,
    /// Primary to a member, for dedup (34-dedup.md §37.10.6, D601): which
    /// content objects your copies of the PG's objects refer to, from the
    /// first object after `after`. Copies whose digests agree may differ
    /// here: a digest counts a referenced block as the data it reads as.
    Referring {
        to: Target,
        after: Option<WireKey>,
    },
    /// The objects that refer to any, in the payload
    /// ([`encode_referring`]); with `next`, more may follow it.
    ReferringOk {
        next: Option<WireKey>,
    },
    /// Primary to map service: `device` now has every object of the PG and
    /// may join its acting set.
    BackfillDone {
        pool: u32,
        pg: u32,
        pg_epoch: u64,
        device: u32,
    },
    BackfillOk {
        map_epoch: u64,
    },
    /// Client to the primary of a volume's header: take the volume's lease
    /// for the identity `to.lease` (D150) of the instance named at `Hello`
    /// (06-metadata.md §9, D75), in mode [`LEASE_RW`] or [`LEASE_RO`]. With
    /// `takeover`, an expired lease whose holder and delegates are all
    /// blocklisted is broken (a forced takeover). `label` says who holds
    /// it, for whoever finds it held (D153; up to [`LABEL_MAX`] bytes).
    Lease {
        to: Target,
        key: WireKey,
        mode: u8,
        takeover: bool,
        label: String,
    },
    /// The lease is held by the sender (or released): the header's version.
    LeaseOk {
        version: u64,
    },
    /// Another identity holds the lease for `remaining_ms` more; 0: it has
    /// expired, and may be broken once its holder and its delegates (D33)
    /// are blocklisted.
    LeaseHeld {
        holder: u64,
        delegates: Vec<u64>,
        remaining_ms: u32,
        /// The holder's label, as it took the lease.
        label: String,
    },
    /// The holder (`to.lease`) to its header's primary: the delegates
    /// that act under its lease are now `delegates` (D33, D151).
    LeaseDelegates {
        to: Target,
        key: WireKey,
        delegates: Vec<u64>,
    },
    /// A delegate (`to.lease`) to its header's primary: make it the
    /// lease's holder, for the instance named at `Hello`, labelled
    /// `label` (D350, D351; a live migration's switch). Refused with
    /// [`Msg::LeaseHeld`] unless the holder lists it; the holder's other
    /// delegates go. With `dry_run`, only checked. Answered `LeaseOk`.
    /// Sent only to a peer of [`PROMOTE_VERSION`] or later.
    LeasePromote {
        to: Target,
        key: WireKey,
        label: String,
        dry_run: bool,
    },
    /// Client to the primary of a volume's header: give the lease
    /// `to.lease` up.
    LeaseRelease {
        to: Target,
        key: WireKey,
    },
    /// Client to a `.meta` primary: renew every lease the sender holds on
    /// headers this device is primary of (D75): each is a PG, its epoch,
    /// the header's name, in `pool`, and the lease's identity.
    LeaseRenew {
        pool: u32,
        map_epoch: u64,
        leases: Vec<(u32, u64, Vec<u8>, u64)>,
    },
    /// For each lease of a [`Msg::LeaseRenew`], in order: [`LEASE_RENEWED`],
    /// [`LEASE_LOST`] or [`LEASE_RETRY`], and the header's version.
    LeaseRenewOk {
        results: Vec<(u8, u64)>,
    },
    /// Client to map service: blocklist `ids`, client instances or lease
    /// identities (06-metadata.md §9, a forced takeover; D150). Answered once
    /// every storage node holds the map that has them, or has lost its
    /// map lease.
    Blocklist {
        ids: Vec<u64>,
    },
    BlocklistOk {
        map_epoch: u64,
    },
    /// Storage node to map service: `device` failed (its engine can no
    /// longer write it); take it out of placement (09-replication.md §15).
    DeviceFailed {
        device: u32,
    },
    /// Primary `reporter` to map service: `device` hasn't answered a
    /// replicated write of the PG within the operation timeout (D91).
    MemberSlow {
        reporter: u32,
        pool: u32,
        pg: u32,
        pg_epoch: u64,
        device: u32,
    },
    /// Primary to map service: after a scrub of the PG, `unresolved`
    /// objects whose copies differ and couldn't be repaired. The payload,
    /// when there is one, is the rest of the report ([`ScrubDetail`],
    /// D227): in the payload so a map service from before it, whose
    /// decoder refuses a longer body, still reads the count.
    ScrubReport {
        pool: u32,
        pg: u32,
        unresolved: u32,
    },
    /// Storage node to map service: when each of `pool`'s PGs was last
    /// scrubbed, so a scrubber starts its pass at the oldest (D227).
    ScrubAges {
        pool: u32,
    },
    /// Answer to `ScrubAges`: each PG with the Unix seconds its last light
    /// and deep scrub started, 0 for never.
    ScrubAgesOk {
        pgs: Vec<(u32, u64, u64)>,
    },
    /// Map service to a device: scrub these PGs it is primary of soon,
    /// ahead of their turn (D229 on demand, D230 after recovery), deep or
    /// light; with `cancel`, drop them from what it was asked.
    ScrubNow {
        pgs: Vec<(u32, u32)>,
        deep: bool,
        cancel: bool,
    },
    /// Answer to `ScrubNow`: how many of the PGs it took (those it is the
    /// clean primary of).
    ScrubNowOk {
        queued: u32,
    },
    /// Device to map service, about once a second while it has any: its
    /// PGs that can't serve. Each is (pool, PG, epoch): a fence held for
    /// over a second for map `epoch`, newer than the device's map; or,
    /// with epoch 0, a PG it is primary of that has failed to peer with
    /// its members for over 5 s (I276). A leader whose map is older than
    /// a fence raises its epoch past it: the fence was left by a leader
    /// that never published that epoch. Answered `Noted`.
    Stuck {
        device: u32,
        pgs: Vec<(u32, u32, u64)>,
    },
    /// Follower to leader: the PGs devices report stuck (I276), for a
    /// follower's status.
    StuckState,
    /// Answer to `StuckState`: (device, pool, PG, epoch) as `Stuck`
    /// reported them, from reports of the last 3 s.
    StuckStateOk {
        stuck: Vec<(u32, u32, u32, u64)>,
    },
    /// Follower to leader: the devices whose drives aren't answering
    /// (#369), for a follower's status. A leader from before it answers
    /// with an error.
    DriveState,
    /// Answer to `DriveState`: each such device and its drive's note.
    DriveStateOk {
        drives: Vec<(u32, String)>,
    },
    /// Storage node to map service: `device`'s reads keep taking over the
    /// read timeout (D543, #701). The leader fails it if it stays slow
    /// alone; while most devices are slow it fails none. Sent every second
    /// while it lasts. A leader from before it answers with an error, and
    /// the device fails itself as before.
    DeviceSlow {
        device: u32,
    },
    /// Follower to leader: the devices reporting slow reads now (D543),
    /// for a follower's status. A leader from before it answers with an
    /// error.
    SlowState,
    /// Answer to `SlowState`: each slow device and whether its failure is
    /// held because most devices are slow too.
    SlowStateOk {
        slow: Vec<(u32, bool)>,
    },
    /// Node to map service: what `device`'s dedup passes still have to
    /// read in each pool with dedup on that it leads PGs of (D589). A map
    /// service from before it answers it as unknown, which changes nothing.
    DedupBacklog {
        device: u32,
        pools: Vec<PoolBacklog>,
    },
    /// Member to the leader, for `GetStatus` on a follower: every device's
    /// [`Msg::DedupBacklog`] of late. A leader from before it answers an
    /// error, and the follower shows none.
    BacklogState,
    BacklogStateOk {
        backlogs: Vec<(u32, PoolBacklog)>,
    },
    /// Follower to leader: the shard format each device reported (D274),
    /// for a follower's status (#497). A leader from before it answers
    /// with an error.
    FormatState,
    /// Answer to `FormatState`: (device, format).
    FormatStateOk {
        formats: Vec<(u32, u8)>,
    },
    /// Client to the map service's leader: `count` transaction timestamps
    /// (32-kv-transactions.md §35.3, D428).
    Timestamps {
        count: u32,
    },
    /// Answer to `Timestamps`: `first` and the `count − 1` after it, each
    /// above every timestamp handed out before.
    TimestampsOk {
        first: u64,
    },
    /// A storage node to the map service's leader: the safe point
    /// (32-kv-transactions.md §35.6, D512), with what its last sweep did
    /// (D516): the PGs it swept whole, as (pool, PG, the pool's PG count),
    /// whose ranges have no lock below `below`, nor take one.
    SafePoint {
        below: u64,
        pgs: Vec<(u32, u32, u32)>,
    },
    /// Answer to `SafePoint`: the safe point `ts`, which ranges' marks are
    /// raised to and locks below resolved, and `collect`, the lowest mark
    /// reported for any PG of the map: versions are removed below it only.
    SafePointOk {
        ts: u64,
        collect: u64,
    },
    /// A client (hsfs's metadata server, for a snapshot) to the map
    /// service's leader: hold timestamp `ts` as `name`, so the safe point
    /// stays at or below it; `ts` 0 releases the hold (D513).
    KvHold {
        name: String,
        ts: u64,
    },
    /// Answer to `KvHold`: the safe point. [`Code::TooOld`] for a hold
    /// below it.
    KvHoldOk {
        safe_point: u64,
    },
    /// Primary `device` to map service: the bytes its copy of each PG
    /// holds (D155), for the PGs whose bytes changed since its last
    /// report, or for all it is primary of if `full`.
    PgUsage {
        device: u32,
        full: bool,
        pgs: Vec<(u32, u32, u64)>,
    },
    /// Storage device to map service: its load and its drive's state
    /// every 5 s (27-performance.md §30, D218). Answered `Noted`.
    PerfReport {
        report: perf::PerfReport,
    },
    /// Answer to `PgUsage`: how many PGs the map service now holds from
    /// `device`. Another number than the sender's asks for a full report.
    PgUsageOk {
        known: u32,
    },
    /// Primary `device` to map service: what each branch holds in the PGs
    /// it is primary of (20-tenants.md §24.4, D335), in the payload
    /// ([`space::encode_report`]): the PGs whose counts changed, or all of
    /// them if `full` (the map service then drops the device's others).
    /// `heads` is the version of the heads the device walked with. A map
    /// service from before it answers an error.
    PgSpace {
        device: u32,
        full: bool,
        heads: u64,
    },
    /// Answer to `PgSpace`: how many PGs the map service now holds from
    /// `device`, and the version of its heads; when that isn't the
    /// device's, the payload holds them ([`space::encode_heads`]).
    PgSpaceOk {
        known: u32,
        heads: u64,
    },
    /// Storage node to map service: `device`'s data region, and how much
    /// of it is free, every few seconds (04-decisions.md D156). Not kept
    /// in the map.
    DeviceSpace {
        device: u32,
        total_bytes: u64,
        free_bytes: u64,
    },
    /// Storage node to map service: what `device` is, as
    /// `hyperstor_map::DeviceKind::code` (24-pools-and-devices.md §27.2.4,
    /// D178), with its space reports. Answered `Noted`.
    DeviceKind {
        device: u32,
        kind: u8,
    },
    /// Storage node to map service: the shard format `device` is in (1, or
    /// 2 for v0.0.8's, 08-engine.md §7.1), with its space reports. A device
    /// that reports one has a node of v0.0.8 or later; only such devices
    /// are converted (D274). Answered `Noted`; a map service from before
    /// answers it as invalid.
    DeviceFormat {
        device: u32,
        format: u8,
    },
    /// Storage node to map service: `device` has split PG `pool`.`pg`,
    /// marked to split at `pg_epoch`: its objects that belong to the PG's
    /// new sibling are under the sibling's keys (24-pools-and-devices.md
    /// §27.5, D187). Answered `Noted`.
    PgSplit {
        pool: u32,
        pg: u32,
        pg_epoch: u64,
        device: u32,
    },
    /// Client to map service: a write to cache PG `pool`.`pg`, which is
    /// waiting for a down member (D189): end its wait, so it moves now and
    /// takes the write empty. Answered `Noted` with the working map's
    /// epoch.
    CacheRelease {
        pool: u32,
        pg: u32,
    },
    /// Primary to a member of a replicated PG: the read its own device
    /// didn't answer in time, from the member's copy (04-decisions.md
    /// D190). `layers` as in [`Msg::ReadAt`], answered as it is; without,
    /// as [`Msg::Read`] is.
    ReadCopy {
        to: Target,
        key: WireKey,
        layers: Option<Vec<(u32, u64, u64)>>,
        off: u64,
        len: u64,
    },
    /// Follower to the map service's leader: what only the leader knows,
    /// for a follower's `GetStatus` (I197).
    LeaderState,
    /// Answer to `LeaderState`: how long ago each node was last heard
    /// from (ms), PGs scrub couldn't repair (pool, pg, objects), nodes
    /// flapping (node, transitions) and each device's space (device,
    /// total, free bytes).
    LeaderStateOk {
        heard: Vec<(u32, u64)>,
        inconsistent: Vec<(u32, u32, u32)>,
        flapping: Vec<(u32, u32)>,
        space: Vec<(u32, u64, u64)>,
    },
    /// Answer to `DeviceFailed`, `MemberSlow`, `ScrubReport` and
    /// `DeviceSpace`: the map epoch that has the change (or the current
    /// one).
    Noted {
        map_epoch: u64,
    },
    /// Primary to a member: send me your copy of the object (to repair
    /// the primary's own, 09-replication.md §8.2, §8.5), once every write
    /// queued before this request is applied.
    Fetch {
        to: Target,
        key: WireKey,
    },
    /// The copy, in the payload ([`encode_object`]), if `found`.
    FetchOk {
        found: bool,
    },
    /// [`Msg::Fetch`] in parts, for an object whose key–value table
    /// doesn't fit one frame (01-implementation-notes.md I182): with `first`,
    /// the object with the first part of its table; otherwise the table's
    /// next part from `kv_from` on.
    FetchPart {
        to: Target,
        key: WireKey,
        first: bool,
        kv_from: Vec<u8>,
    },
    /// A part: with `first`, an object ([`encode_object`]) if `found`;
    /// otherwise entries ([`encode_pairs`]). `next`: where the next part
    /// starts, if there is one.
    FetchPartOk {
        found: bool,
        next: Option<Vec<u8>>,
    },
    /// Client to primary: read a volume chunk at an epoch (08-engine.md
    /// §7.2). For a file chunk (D508), a `key.version` other than 0 is the
    /// reader's head epoch plus one, refused [`Code::Snapshotted`] at or
    /// below the lineage's write floor (D526).
    /// `key.name` is the chunk without a branch; each layer is a
    /// branch and the range of epochs read from it (both ends included),
    /// the volume's own first, then its clone parents'. Each block comes
    /// from the newest version that holds it in the first layer that has
    /// one.
    ReadAt {
        to: Target,
        key: WireKey,
        layers: Vec<(u32, u64, u64)>,
        off: u64,
        len: u64,
    },
    /// Client to primary: where each block a [`Msg::ReadAt`] would read
    /// comes from, without the data. Answered with a [`Msg::ReadAtOk`]
    /// with no CRCs or payload. A client asks it when its read cache may
    /// hold the blocks (04-decisions.md D102).
    Sources {
        to: Target,
        key: WireKey,
        layers: Vec<(u32, u64, u64)>,
        off: u64,
        len: u64,
    },
    /// The answer to [`Msg::ReadAt`]: the data in the payload, with each
    /// block's CRC and the version it came from, as (branch, epoch);
    /// `(u32::MAX, 0)` for a block no version holds. A client caches the
    /// blocks that came from versions that can't change (04-decisions.md
    /// D102).
    ReadAtOk {
        crcs: Vec<u32>,
        sources: Vec<(u32, u64)>,
    },
    /// The answer to a [`Msg::Read`] or [`Msg::ReadAt`] of a client of
    /// [`REFS_VERSION`] or later whose blocks include some in content
    /// objects (dedup, D505): as [`Msg::ReadOk`] or [`Msg::ReadAtOk`]
    /// (`sources` empty for a `Read`), with those blocks' data left out
    /// (zeros in the payload, their CRCs the references'), and the
    /// references, which the client reads from the content objects.
    ReadRefsOk {
        crcs: Vec<u32>,
        sources: Vec<(u32, u64)>,
        refs: Vec<WireRef>,
    },
    /// Client to primary: the versions of the object `key` names.
    Versions {
        to: Target,
        key: WireKey,
    },
    VersionsOk {
        versions: Vec<u64>,
    },
    /// Client to primary: delete the versions of `key`'s name with epochs
    /// from `from` to `upto`, both included (a volume's branch, what a
    /// rollback left behind).
    DropVersions {
        to: Target,
        key: WireKey,
        from: u64,
        upto: u64,
    },
    /// Client to primary: copy into `key` (a clone's chunk at its head
    /// epoch) every block no version of its own branch holds, read
    /// through `layers` (its parents), so the clone stops depending on
    /// them (10-volumes.md §10.4).
    Flatten {
        to: Target,
        key: WireKey,
        layers: Vec<(u32, u64, u64)>,
    },
    /// Lease holder to a header's primary: answer when there is news for
    /// this volume past header version `version` (04-decisions.md D103).
    Watch {
        to: Target,
        key: WireKey,
        version: u64,
    },
    /// News: [`WATCH_CHANGED`] (read the header again) or [`WATCH_QUIESCE`]
    /// (stop writing, drain, and answer [`Msg::Quiesced`] with `token`).
    WatchOk {
        event: u8,
        token: u64,
    },
    /// Holder to primary: drained for quiesce `token`. Answered with
    /// [`Msg::ExecOk`] once the snapshot is taken or abandoned: then
    /// read the header again and resume.
    Quiesced {
        to: Target,
        key: WireKey,
        token: u64,
    },
    /// Client to a header's primary: take a snapshot, an operation list in
    /// the payload ([`encode_ops`]) applied with the volume's holder, if
    /// any, quiesced (10-volumes.md §10.3); abandoned after 2 s without. With
    /// a `token`, under the hold of [`Msg::Quiesce`] with that token (a
    /// consistency group), which it ends.
    Snapshot {
        to: Target,
        key: WireKey,
        token: u64,
    },
    /// Client to a header's primary: quiesce the volume's holder, if any,
    /// and hold it (a consistency group's first step, 10-volumes.md §10.3);
    /// answered once it has drained. The hold ends with a [`Msg::Snapshot`]
    /// or [`Msg::Release`] with the same token, or after 5 s.
    Quiesce {
        to: Target,
        key: WireKey,
        token: u64,
    },
    Release {
        to: Target,
        key: WireKey,
        token: u64,
    },
    Error {
        code: Code,
        map_epoch: u64,
        detail: String,
    },
}

mod kind {
    pub const HELLO: u16 = 1;
    pub const HELLO_OK: u16 = 2;
    pub const PING: u16 = 3;
    pub const PONG: u16 = 4;
    pub const GET_MAP: u16 = 5;
    pub const MAP: u16 = 6;
    pub const WRITE: u16 = 10;
    pub const WRITE_OK: u16 = 11;
    pub const READ: u16 = 12;
    pub const READ_OK: u16 = 13;
    pub const EXEC: u16 = 14;
    pub const EXEC_OK: u16 = 15;
    pub const LOOKUP: u16 = 16;
    pub const LOOKUP_OK: u16 = 17;
    pub const REPL_EXEC: u16 = 26;
    pub const PUSH_OBJECT: u16 = 27;
    pub const REPL: u16 = 20;
    pub const REPL_OK: u16 = 21;
    pub const PUSH: u16 = 22;
    pub const PUSH_OK: u16 = 23;
    pub const DIGESTS: u16 = 24;
    pub const DIGESTS_OK: u16 = 25;
    pub const HEARTBEAT: u16 = 30;
    pub const HEARTBEAT_OK: u16 = 31;
    pub const BACKFILL_DONE: u16 = 32;
    pub const BACKFILL_OK: u16 = 33;
    pub const FENCE: u16 = 34;
    pub const FENCE_OK: u16 = 35;
    pub const MAP_PUSH: u16 = 36;
    pub const MAP_PUSH_OK: u16 = 37;
    pub const PEER_DOWN: u16 = 38;
    pub const PEER_DOWN_OK: u16 = 39;
    pub const LEASE: u16 = 40;
    pub const LEASE_OK: u16 = 41;
    pub const LEASE_HELD: u16 = 42;
    pub const LEASE_RELEASE: u16 = 43;
    pub const LEASE_RENEW: u16 = 44;
    pub const LEASE_RENEW_OK: u16 = 45;
    pub const BLOCKLIST: u16 = 46;
    pub const BLOCKLIST_OK: u16 = 47;
    pub const DEVICE_FAILED: u16 = 48;
    pub const MEMBER_SLOW: u16 = 49;
    pub const SCRUB_REPORT: u16 = 50;
    pub const NOTED: u16 = 51;
    pub const FETCH: u16 = 52;
    pub const FETCH_OK: u16 = 53;
    pub const READ_AT: u16 = 54;
    pub const VERSIONS: u16 = 55;
    pub const VERSIONS_OK: u16 = 56;
    pub const DROP_VERSIONS: u16 = 57;
    pub const FLATTEN: u16 = 58;
    pub const WATCH: u16 = 59;
    pub const WATCH_OK: u16 = 60;
    pub const QUIESCED: u16 = 61;
    pub const SNAPSHOT: u16 = 62;
    pub const QUIESCE: u16 = 63;
    pub const RELEASE: u16 = 64;
    pub const READ_AT_OK: u16 = 65;
    pub const SOURCES: u16 = 66;
    pub const PUSH_KV: u16 = 67;
    pub const FETCH_PART: u16 = 68;
    pub const FETCH_PART_OK: u16 = 69;
    pub const LEASE_DELEGATES: u16 = 70;
    pub const PG_USAGE: u16 = 71;
    pub const PG_USAGE_OK: u16 = 72;
    pub const DEVICE_SPACE: u16 = 73;
    pub const LEADER_STATE: u16 = 74;
    pub const LEADER_STATE_OK: u16 = 75;
    pub const DEVICE_KIND: u16 = 76;
    pub const PG_SPLIT: u16 = 77;
    pub const CACHE_RELEASE: u16 = 78;
    pub const READ_COPY: u16 = 79;
    pub const PERF_REPORT: u16 = 80;
    pub const HOLDS: u16 = 81;
    pub const HOLDS_OK: u16 = 82;
    pub const LOOKUP_SIZED: u16 = 83;
    pub const ENDPOINT_DOWN: u16 = 84;
    pub const SCRUB_AGES: u16 = 85;
    pub const SCRUB_AGES_OK: u16 = 86;
    pub const SCRUB_NOW: u16 = 87;
    pub const SCRUB_NOW_OK: u16 = 88;
    pub const STUCK: u16 = 89;
    pub const STUCK_STATE: u16 = 90;
    pub const STUCK_STATE_OK: u16 = 91;
    pub const PORT_REPORT: u16 = 92;
    pub const HOST: u16 = 93;
    pub const DEVICE_FORMAT: u16 = 94;
    pub const DRIVE_STATE: u16 = 95;
    pub const DRIVE_STATE_OK: u16 = 96;
    pub const PG_SPACE: u16 = 97;
    pub const PG_SPACE_OK: u16 = 98;
    pub const ERROR: u16 = 99;
    pub const NODE_HOST: u16 = 100;
    pub const LEASE_PROMOTE: u16 = 101;
    pub const CAPABILITY: u16 = 102;
    pub const START_TLS: u16 = 103;
    pub const START_TLS_OK: u16 = 104;
    pub const UNAUTHENTICATED: u16 = 105;
    pub const START_TLS_OFFER: u16 = 106;
    pub const START_TLS_ENCRYPTED: u16 = 107;
    pub const FORMAT_STATE: u16 = 108;
    pub const FORMAT_STATE_OK: u16 = 109;
    pub const TIMESTAMPS: u16 = 110;
    pub const TIMESTAMPS_OK: u16 = 111;
    pub const SAFE_POINT: u16 = 122;
    pub const SAFE_POINT_OK: u16 = 123;
    pub const KV_HOLD: u16 = 124;
    pub const KV_HOLD_OK: u16 = 125;
    pub const LOOKUP_READ: u16 = 112;
    pub const START_RDMA: u16 = 113;
    pub const START_RDMA_OK: u16 = 114;
    pub const FS_HEARTBEAT: u16 = 115;
    pub const FS_CALL: u16 = 116;
    pub const FS_REPLY: u16 = 117;
    pub const FS_WRITE: u16 = 118;
    pub const FS_FENCE: u16 = 119;
    pub const FS_FLOOR: u16 = 120;
    pub const FS_FLOOR_OK: u16 = 121;
    pub const READ_REFS_OK: u16 = 126;
    pub const DEDUP_LOOKUP: u16 = 127;
    pub const DEDUP_LOOKUP_OK: u16 = 128;
    pub const DEDUP_SWEEP: u16 = 129;
    pub const DEDUP_SWEEP_OK: u16 = 130;
    pub const DEVICE_SLOW: u16 = 131;
    pub const SLOW_STATE: u16 = 132;
    pub const SLOW_STATE_OK: u16 = 133;
    pub const DEDUP_CONVERT: u16 = 134;
    pub const DEDUP_CONVERT_OK: u16 = 135;
    pub const DEDUP_UNDO: u16 = 136;
    pub const DEDUP_UNDO_OK: u16 = 137;
    pub const FS_BEAT: u16 = 138;
    pub const FS_BEAT_OK: u16 = 139;
    pub const FS_OWNER: u16 = 140;
    pub const FS_OWNER_OK: u16 = 141;
    pub const FS_IDMAP: u16 = 142;
    pub const FS_IDMAP_OK: u16 = 143;
    pub const REFERRING: u16 = 144;
    pub const REFERRING_OK: u16 = 145;
    pub const DEDUP_BACKLOG: u16 = 146;
    pub const BACKLOG_STATE: u16 = 147;
    pub const BACKLOG_STATE_OK: u16 = 148;
}

/// What one device's dedup passes still have to read in a pool (D589).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolBacklog {
    pub pool: u32,
    /// Bytes of the chunk versions due this round and not read yet.
    pub bytes: u64,
    /// What its passes read a second lately, or may read if none ran yet.
    pub rate: u64,
    /// How long ago, in seconds, there was last nothing to read; 0 while
    /// there is nothing.
    pub since_secs: u32,
}

impl PoolBacklog {
    fn enc(&self, e: &mut Enc) {
        e.u32(self.pool)
            .u64(self.bytes)
            .u64(self.rate)
            .u32(self.since_secs);
    }

    fn dec(d: &mut Dec<'_>) -> Result<PoolBacklog, DecodeError> {
        Ok(PoolBacklog {
            pool: d.u32()?,
            bytes: d.u64()?,
            rate: d.u64()?,
            since_secs: d.u32()?,
        })
    }
}

/// A pool's sweeps as [`Msg::DedupSweepOk`] describes them to a node of
/// [`ACCOUNTING_VERSION`] (D555).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweptPool {
    /// Bytes the pool's reference runs name and bytes in its content
    /// objects, at the last complete sweep that measured them.
    pub measured: Option<(u64, u64)>,
    /// Whether the pool is swept although dedup is off: it still holds
    /// content objects, or hasn't been measured since it had dedup on.
    pub swept_off: bool,
    /// Whether freeing after sweep `complete` was cancelled (D588): nodes
    /// free no further PG until the next completes. Only answering an ask
    /// that carried `freed` ([`FREED_VERSION`]).
    pub free_held: Option<bool>,
}

/// [`Msg::DedupLookupOk`]'s answers.
pub const DEDUP_NEW: u8 = 0;
pub const DEDUP_SEEN: u8 = 1;
pub const DEDUP_PRESENT: u8 = 2;

/// Blocks of a read in a content object (dedup, 34-dedup.md §37.10.4):
/// from block `at` of the read, the content object's blocks from
/// `offset` of its unit, one per CRC. The object is `cas_name(domain,
/// content)` in namespace 8, in the pool read.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WireRef {
    pub at: u32,
    pub domain: u64,
    pub content: [u8; 32],
    pub offset: u8,
    pub crcs: Vec<u32>,
}

impl WireRef {
    fn enc(&self, e: &mut Enc) {
        e.u32(self.at)
            .u64(self.domain)
            .raw(&self.content)
            .u8(self.offset)
            .seq(&self.crcs, |e, c| {
                e.u32(*c);
            });
    }

    fn dec(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let at = d.u32()?;
        let domain = d.u64()?;
        let content: [u8; 32] = d.raw(32)?.try_into().expect("32 bytes");
        let offset = d.u8()?;
        let crcs = d.seq(4, |d| d.u32())?;
        if crcs.is_empty() || offset as usize + crcs.len() > 16 {
            return Err(DecodeError::Invalid {
                field: "reference blocks",
                value: crcs.len() as u64,
            });
        }
        Ok(WireRef {
            at,
            domain,
            content,
            offset,
            crcs,
        })
    }

    /// The content object's name: domain (u64, little-endian), content id.
    pub fn name(&self) -> Vec<u8> {
        let mut n = self.domain.to_le_bytes().to_vec();
        n.extend_from_slice(&self.content);
        n
    }
}

/// The namespace of dedup content objects (`hyperstor_engine::Namespace::Cas`).
pub const NS_CAS: u8 = 8;

/// Who may send a message once connections authenticate (D377;
/// 30-data-path-tls.md §33.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sender {
    /// Anyone, before the handshake too: what a connection starts with,
    /// and answers, which nothing serves as requests.
    Any,
    /// A client: object reads and writes, leases, snapshots, map
    /// requests. Storage nodes and the map service are clients too.
    Client,
    /// A storage node: replication, pushes and fetches between nodes,
    /// and reports to the map service.
    Node,
    /// The map service: what it sends storage nodes, and what its
    /// members ask each other.
    Meta,
    /// A storage node or the map service: both ask a node for a PG's
    /// digests.
    NodeOrMeta,
    /// An hsfs metadata server (D476): its heartbeats.
    Fsmeta,
    /// An hsfs metadata server or the map service: a snapshot's write
    /// floor (D508), which either may take.
    FsmetaOrMeta,
}

/// Whom a storage node's report says it is from (D377): what must be the
/// certificate's node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    Node(u32),
    /// A device, which the map places on a node.
    Device(u32),
}

impl Msg {
    /// How large a payload this request's answer may carry, as far as
    /// the request says: a read's length. What a caller on RDMA names
    /// room for, so the answerer can write the payload there
    /// (13-protocol.md §13.2). 0: none, or not known.
    pub fn expects(&self) -> usize {
        match self {
            Msg::Read { len, .. } | Msg::ReadAt { len, .. } => {
                (*len).min(MAX_PAYLOAD as u64) as usize
            }
            _ => 0,
        }
    }

    /// Who may send this (D377). Every kind is named, so a new one can't
    /// be added without saying.
    pub fn sender(&self) -> Sender {
        match self {
            Msg::Hello { .. } | Msg::Ping | Msg::StartTls | Msg::StartTlsOffer { .. } => {
                Sender::Any
            }
            // Asked once the session is set up: by whoever may ask more.
            Msg::StartRdma { .. } => Sender::Client,
            // Answers.
            Msg::HelloOk { .. }
            | Msg::Pong
            | Msg::Map { .. }
            | Msg::WriteOk { .. }
            | Msg::ReadOk { .. }
            | Msg::ExecOk
            | Msg::LookupOk { .. }
            | Msg::ReplOk { .. }
            | Msg::HeartbeatOk { .. }
            | Msg::FenceOk
            | Msg::MapPushOk
            | Msg::PeerDownOk
            | Msg::StartTlsOk
            | Msg::StartTlsEncrypted
            | Msg::StartRdmaOk { .. }
            | Msg::FsReply
            | Msg::PushOk
            | Msg::DigestsOk
            | Msg::HoldsOk
            | Msg::ReferringOk { .. }
            | Msg::BackfillOk { .. }
            | Msg::LeaseOk { .. }
            | Msg::LeaseHeld { .. }
            | Msg::LeaseRenewOk { .. }
            | Msg::BlocklistOk { .. }
            | Msg::FsFloorOk { .. }
            | Msg::FsBeatOk { .. }
            | Msg::FsOwnerOk { .. }
            | Msg::FsIdmapOk { .. }
            | Msg::ScrubAgesOk { .. }
            | Msg::ScrubNowOk { .. }
            | Msg::StuckStateOk { .. }
            | Msg::DriveStateOk { .. }
            | Msg::SlowStateOk { .. }
            | Msg::BacklogStateOk { .. }
            | Msg::FormatStateOk { .. }
            | Msg::TimestampsOk { .. }
            | Msg::SafePointOk { .. }
            | Msg::KvHoldOk { .. }
            | Msg::PgUsageOk { .. }
            | Msg::PgSpaceOk { .. }
            | Msg::LeaderStateOk { .. }
            | Msg::Noted { .. }
            | Msg::FetchOk { .. }
            | Msg::FetchPartOk { .. }
            | Msg::ReadAtOk { .. }
            | Msg::ReadRefsOk { .. }
            | Msg::VersionsOk { .. }
            | Msg::WatchOk { .. }
            | Msg::Error { .. } => Sender::Any,
            Msg::GetMap { .. }
            | Msg::Host { .. }
            | Msg::Capability { .. }
            | Msg::Write { .. }
            | Msg::Read { .. }
            | Msg::Exec { .. }
            | Msg::Lookup { .. }
            | Msg::Lease { .. }
            | Msg::LeaseDelegates { .. }
            | Msg::LeasePromote { .. }
            | Msg::LeaseRelease { .. }
            | Msg::LeaseRenew { .. }
            | Msg::Blocklist { .. }
            | Msg::Timestamps { .. }
            | Msg::SafePoint { .. }
            | Msg::KvHold { .. }
            | Msg::CacheRelease { .. }
            | Msg::ReadAt { .. }
            | Msg::Sources { .. }
            | Msg::Versions { .. }
            | Msg::DropVersions { .. }
            | Msg::Flatten { .. }
            | Msg::Watch { .. }
            | Msg::Quiesced { .. }
            | Msg::Snapshot { .. }
            | Msg::Quiesce { .. }
            | Msg::FsCall
            | Msg::FsWrite { .. }
            | Msg::Release { .. } => Sender::Client,
            Msg::FsHeartbeat { .. }
            | Msg::FsBeat { .. }
            | Msg::FsOwner { .. }
            | Msg::FsIdmap { .. }
            | Msg::FsFence { .. } => Sender::Fsmeta,
            Msg::FsFloor { .. } => Sender::FsmetaOrMeta,
            Msg::Repl { .. }
            | Msg::ReplExec { .. }
            | Msg::Push { .. }
            | Msg::PushObject { .. }
            | Msg::PushKv { .. }
            | Msg::Fetch { .. }
            | Msg::FetchPart { .. }
            | Msg::Referring { .. }
            | Msg::ReadCopy { .. }
            | Msg::Heartbeat { .. }
            | Msg::PeerDown { .. }
            | Msg::EndpointDown { .. }
            | Msg::PortReport { .. }
            | Msg::NodeHost { .. }
            | Msg::Unauthenticated { .. }
            | Msg::BackfillDone { .. }
            | Msg::DeviceFailed { .. }
            | Msg::DeviceSlow { .. }
            | Msg::MemberSlow { .. }
            | Msg::ScrubReport { .. }
            | Msg::ScrubAges { .. }
            | Msg::Stuck { .. }
            | Msg::PgUsage { .. }
            | Msg::PerfReport { .. }
            | Msg::PgSpace { .. }
            | Msg::DeviceSpace { .. }
            | Msg::DeviceKind { .. }
            | Msg::DeviceFormat { .. }
            | Msg::DedupBacklog { .. }
            | Msg::PgSplit { .. } => Sender::Node,
            Msg::Fence { .. }
            | Msg::MapPush { .. }
            | Msg::ScrubNow { .. }
            | Msg::LeaderState
            | Msg::StuckState
            | Msg::DriveState
            | Msg::SlowState
            | Msg::BacklogState
            | Msg::FormatState => Sender::Meta,
            // The map service asks too: promotion (D359) and a PG's
            // objects (#535).
            Msg::Digests { .. } | Msg::Holds { .. } => Sender::NodeOrMeta,
            Msg::DedupLookup { .. } => Sender::Node,
            Msg::DedupLookupOk { .. } => Sender::Any,
            Msg::DedupConvert { .. } => Sender::Node,
            Msg::DedupConvertOk => Sender::Any,
            Msg::DedupSweep { .. } => Sender::Node,
            Msg::DedupSweepOk { .. } => Sender::Any,
            Msg::DedupUndo { .. } => Sender::Meta,
            Msg::DedupUndoOk { .. } => Sender::Any,
        }
    }

    /// Whom a storage node's report says it is from, if it says: the
    /// node, or one of its devices (D377). A report about another's
    /// device (`BackfillDone`, the slow member of `MemberSlow`) names no
    /// sender there.
    pub fn claim(&self) -> Option<Claim> {
        match self {
            Msg::Heartbeat { node } | Msg::PortReport { node, .. } | Msg::NodeHost { node, .. } => {
                Some(Claim::Node(*node))
            }
            Msg::PeerDown { reporter, .. } | Msg::EndpointDown { reporter, .. } => {
                Some(Claim::Node(*reporter))
            }
            Msg::MemberSlow { reporter, .. } => Some(Claim::Device(*reporter)),
            Msg::DeviceFailed { device }
            | Msg::DeviceSlow { device }
            | Msg::Stuck { device, .. }
            | Msg::PgUsage { device, .. }
            | Msg::PgSpace { device, .. }
            | Msg::DeviceSpace { device, .. }
            | Msg::DeviceKind { device, .. }
            | Msg::DeviceFormat { device, .. }
            | Msg::DedupBacklog { device, .. }
            | Msg::Unauthenticated { device, .. }
            | Msg::PgSplit { device, .. } => Some(Claim::Device(*device)),
            Msg::PerfReport { report } => Some(Claim::Device(report.device)),
            _ => None,
        }
    }

    /// Where the request is addressed, if it is addressed to a PG.
    /// What a client asks of an object, if this is one of a client's
    /// requests on an object: where, which object, and whether it changes
    /// it. What a pool that requires capabilities checks (D371). Peers'
    /// messages, leases and the like give None.
    pub fn object_access(&self) -> Option<(&Target, &WireKey, bool)> {
        match self {
            Msg::Write { to, key, .. }
            | Msg::FsWrite { to, key, .. }
            | Msg::Exec { to, key, .. }
            | Msg::DropVersions { to, key, .. }
            | Msg::Flatten { to, key, .. } => Some((to, key, true)),
            Msg::Read { to, key, .. }
            | Msg::Lookup { to, key, .. }
            | Msg::ReadAt { to, key, .. }
            | Msg::Sources { to, key, .. }
            | Msg::Versions { to, key, .. }
            | Msg::Watch { to, key, .. } => Some((to, key, false)),
            _ => None,
        }
    }

    pub fn target(&self) -> Option<&Target> {
        match self {
            Msg::Digests { to, .. }
            | Msg::DedupLookup { to, .. }
            | Msg::DedupConvert { to, .. }
            | Msg::DedupUndo { to, .. }
            | Msg::Holds { to }
            | Msg::DropVersions { to, .. }
            | Msg::Exec { to, .. }
            | Msg::Fetch { to, .. }
            | Msg::FetchPart { to, .. }
            | Msg::Referring { to, .. }
            | Msg::Flatten { to, .. }
            | Msg::Lease { to, .. }
            | Msg::LeaseDelegates { to, .. }
            | Msg::LeasePromote { to, .. }
            | Msg::LeaseRelease { to, .. }
            | Msg::Lookup { to, .. }
            | Msg::Push { to, .. }
            | Msg::PushKv { to, .. }
            | Msg::PushObject { to, .. }
            | Msg::Quiesce { to, .. }
            | Msg::Quiesced { to, .. }
            | Msg::Read { to, .. }
            | Msg::ReadAt { to, .. }
            | Msg::ReadCopy { to, .. }
            | Msg::Release { to, .. }
            | Msg::Repl { to, .. }
            | Msg::ReplExec { to, .. }
            | Msg::Snapshot { to, .. }
            | Msg::Sources { to, .. }
            | Msg::Versions { to, .. }
            | Msg::Watch { to, .. }
            | Msg::Write { to, .. }
            | Msg::FsWrite { to, .. }
            | Msg::FsFence { to, .. } => Some(to),
            _ => None,
        }
    }

    pub fn kind(&self) -> u16 {
        use kind::*;
        match self {
            Msg::Hello { .. } => HELLO,
            Msg::HelloOk { .. } => HELLO_OK,
            Msg::Ping => PING,
            Msg::Pong => PONG,
            Msg::GetMap { .. } => GET_MAP,
            Msg::Map { .. } => MAP,
            Msg::Write { .. } => WRITE,
            Msg::WriteOk { .. } => WRITE_OK,
            Msg::Read { .. } => READ,
            Msg::ReadOk { .. } => READ_OK,
            Msg::Exec { .. } => EXEC,
            Msg::ExecOk => EXEC_OK,
            Msg::ReplExec { .. } => REPL_EXEC,
            Msg::Lookup { read_ts: 1.., .. } => LOOKUP_READ,
            Msg::Lookup { sized: false, .. } => LOOKUP,
            Msg::Lookup { sized: true, .. } => LOOKUP_SIZED,
            Msg::LookupOk { .. } => LOOKUP_OK,
            Msg::PushObject { .. } => PUSH_OBJECT,
            Msg::PushKv { .. } => PUSH_KV,
            Msg::Repl { .. } => REPL,
            Msg::ReplOk { .. } => REPL_OK,
            Msg::Push { .. } => PUSH,
            Msg::PushOk => PUSH_OK,
            Msg::Digests { .. } => DIGESTS,
            Msg::DedupLookup { .. } => DEDUP_LOOKUP,
            Msg::DedupLookupOk { .. } => DEDUP_LOOKUP_OK,
            Msg::DedupSweep { .. } => DEDUP_SWEEP,
            Msg::DedupSweepOk { .. } => DEDUP_SWEEP_OK,
            Msg::DedupConvert { .. } => DEDUP_CONVERT,
            Msg::DedupConvertOk => DEDUP_CONVERT_OK,
            Msg::DedupUndo { .. } => DEDUP_UNDO,
            Msg::DedupUndoOk { .. } => DEDUP_UNDO_OK,
            Msg::DigestsOk => DIGESTS_OK,
            Msg::Heartbeat { .. } => HEARTBEAT,
            Msg::HeartbeatOk { .. } => HEARTBEAT_OK,
            Msg::BackfillDone { .. } => BACKFILL_DONE,
            Msg::BackfillOk { .. } => BACKFILL_OK,
            Msg::Fence { .. } => FENCE,
            Msg::FenceOk => FENCE_OK,
            Msg::MapPush { .. } => MAP_PUSH,
            Msg::MapPushOk => MAP_PUSH_OK,
            Msg::PeerDown { .. } => PEER_DOWN,
            Msg::PeerDownOk => PEER_DOWN_OK,
            Msg::EndpointDown { .. } => ENDPOINT_DOWN,
            Msg::PortReport { .. } => PORT_REPORT,
            Msg::Host { .. } => HOST,
            Msg::Capability { .. } => CAPABILITY,
            Msg::StartTls => START_TLS,
            Msg::StartTlsOk => START_TLS_OK,
            Msg::StartTlsOffer { .. } => START_TLS_OFFER,
            Msg::StartTlsEncrypted => START_TLS_ENCRYPTED,
            Msg::StartRdma { .. } => START_RDMA,
            Msg::StartRdmaOk { .. } => START_RDMA_OK,
            Msg::NodeHost { .. } => NODE_HOST,
            Msg::FsHeartbeat { .. } => FS_HEARTBEAT,
            Msg::FsBeat { .. } => FS_BEAT,
            Msg::FsBeatOk { .. } => FS_BEAT_OK,
            Msg::FsOwner { .. } => FS_OWNER,
            Msg::FsOwnerOk { .. } => FS_OWNER_OK,
            Msg::FsIdmap { .. } => FS_IDMAP,
            Msg::FsIdmapOk { .. } => FS_IDMAP_OK,
            Msg::FsCall => FS_CALL,
            Msg::FsReply => FS_REPLY,
            Msg::FsWrite { .. } => FS_WRITE,
            Msg::FsFence { .. } => FS_FENCE,
            Msg::FsFloor { .. } => FS_FLOOR,
            Msg::FsFloorOk { .. } => FS_FLOOR_OK,
            Msg::Unauthenticated { .. } => UNAUTHENTICATED,
            Msg::Lease { .. } => LEASE,
            Msg::LeaseOk { .. } => LEASE_OK,
            Msg::LeaseHeld { .. } => LEASE_HELD,
            Msg::LeaseRelease { .. } => LEASE_RELEASE,
            Msg::LeaseRenew { .. } => LEASE_RENEW,
            Msg::LeaseRenewOk { .. } => LEASE_RENEW_OK,
            Msg::Blocklist { .. } => BLOCKLIST,
            Msg::BlocklistOk { .. } => BLOCKLIST_OK,
            Msg::DeviceFailed { .. } => DEVICE_FAILED,
            Msg::DeviceSpace { .. } => DEVICE_SPACE,
            Msg::DeviceKind { .. } => DEVICE_KIND,
            Msg::DeviceFormat { .. } => DEVICE_FORMAT,
            Msg::PgSplit { .. } => PG_SPLIT,
            Msg::CacheRelease { .. } => CACHE_RELEASE,
            Msg::ReadCopy { .. } => READ_COPY,
            Msg::Holds { .. } => HOLDS,
            Msg::HoldsOk => HOLDS_OK,
            Msg::Referring { .. } => REFERRING,
            Msg::ReferringOk { .. } => REFERRING_OK,
            Msg::LeaderState => LEADER_STATE,
            Msg::LeaderStateOk { .. } => LEADER_STATE_OK,
            Msg::MemberSlow { .. } => MEMBER_SLOW,
            Msg::ScrubReport { .. } => SCRUB_REPORT,
            Msg::ScrubAges { .. } => SCRUB_AGES,
            Msg::ScrubAgesOk { .. } => SCRUB_AGES_OK,
            Msg::ScrubNow { .. } => SCRUB_NOW,
            Msg::ScrubNowOk { .. } => SCRUB_NOW_OK,
            Msg::Stuck { .. } => STUCK,
            Msg::StuckState => STUCK_STATE,
            Msg::StuckStateOk { .. } => STUCK_STATE_OK,
            Msg::DriveState => DRIVE_STATE,
            Msg::DeviceSlow { .. } => DEVICE_SLOW,
            Msg::SlowState => SLOW_STATE,
            Msg::SlowStateOk { .. } => SLOW_STATE_OK,
            Msg::DedupBacklog { .. } => DEDUP_BACKLOG,
            Msg::BacklogState => BACKLOG_STATE,
            Msg::BacklogStateOk { .. } => BACKLOG_STATE_OK,
            Msg::DriveStateOk { .. } => DRIVE_STATE_OK,
            Msg::FormatState => FORMAT_STATE,
            Msg::FormatStateOk { .. } => FORMAT_STATE_OK,
            Msg::Timestamps { .. } => TIMESTAMPS,
            Msg::TimestampsOk { .. } => TIMESTAMPS_OK,
            Msg::SafePoint { .. } => SAFE_POINT,
            Msg::SafePointOk { .. } => SAFE_POINT_OK,
            Msg::KvHold { .. } => KV_HOLD,
            Msg::KvHoldOk { .. } => KV_HOLD_OK,
            Msg::Noted { .. } => NOTED,
            Msg::PgUsage { .. } => PG_USAGE,
            Msg::PerfReport { .. } => PERF_REPORT,
            Msg::PgUsageOk { .. } => PG_USAGE_OK,
            Msg::PgSpace { .. } => PG_SPACE,
            Msg::PgSpaceOk { .. } => PG_SPACE_OK,
            Msg::Fetch { .. } => FETCH,
            Msg::FetchOk { .. } => FETCH_OK,
            Msg::FetchPart { .. } => FETCH_PART,
            Msg::FetchPartOk { .. } => FETCH_PART_OK,
            Msg::LeaseDelegates { .. } => LEASE_DELEGATES,
            Msg::LeasePromote { .. } => LEASE_PROMOTE,
            Msg::ReadAt { .. } => READ_AT,
            Msg::Versions { .. } => VERSIONS,
            Msg::VersionsOk { .. } => VERSIONS_OK,
            Msg::DropVersions { .. } => DROP_VERSIONS,
            Msg::Flatten { .. } => FLATTEN,
            Msg::Watch { .. } => WATCH,
            Msg::WatchOk { .. } => WATCH_OK,
            Msg::Quiesced { .. } => QUIESCED,
            Msg::Snapshot { .. } => SNAPSHOT,
            Msg::Quiesce { .. } => QUIESCE,
            Msg::Release { .. } => RELEASE,
            Msg::ReadAtOk { .. } => READ_AT_OK,
            Msg::ReadRefsOk { .. } => READ_REFS_OK,
            Msg::Sources { .. } => SOURCES,
            Msg::Error { .. } => ERROR,
        }
    }

    pub fn is_response(&self) -> bool {
        matches!(
            self,
            Msg::HelloOk { .. }
                | Msg::Pong
                | Msg::Map { .. }
                | Msg::WriteOk { .. }
                | Msg::ReadOk { .. }
                | Msg::ExecOk
                | Msg::LookupOk { .. }
                | Msg::ReplOk { .. }
                | Msg::PushOk
                | Msg::DigestsOk
                | Msg::HoldsOk
                | Msg::ReferringOk { .. }
                | Msg::HeartbeatOk { .. }
                | Msg::FenceOk
                | Msg::MapPushOk
                | Msg::PeerDownOk
                | Msg::BackfillOk { .. }
                | Msg::LeaseOk { .. }
                | Msg::LeaseHeld { .. }
                | Msg::LeaseRenewOk { .. }
                | Msg::BlocklistOk { .. }
                | Msg::FsFloorOk { .. }
                | Msg::FsBeatOk { .. }
                | Msg::FsOwnerOk { .. }
                | Msg::FsIdmapOk { .. }
                | Msg::Noted { .. }
                | Msg::StartTlsOk
                | Msg::StartTlsEncrypted
                | Msg::PgUsageOk { .. }
                | Msg::PgSpaceOk { .. }
                | Msg::LeaderStateOk { .. }
                | Msg::StuckStateOk { .. }
                | Msg::DriveStateOk { .. }
                | Msg::SlowStateOk { .. }
                | Msg::BacklogStateOk { .. }
                | Msg::FormatStateOk { .. }
                | Msg::TimestampsOk { .. }
                | Msg::SafePointOk { .. }
                | Msg::KvHoldOk { .. }
                | Msg::FetchOk { .. }
                | Msg::FetchPartOk { .. }
                | Msg::VersionsOk { .. }
                | Msg::ReadAtOk { .. }
                | Msg::ReadRefsOk { .. }
                | Msg::DedupLookupOk { .. }
                | Msg::DedupSweepOk { .. }
                | Msg::DedupConvertOk
                | Msg::DedupUndoOk { .. }
                | Msg::WatchOk { .. }
                | Msg::Error { .. }
        )
    }

    fn encode_body(&self, e: &mut Enc) {
        let crcs = |e: &mut Enc, c: &[u32]| {
            e.seq(c, |e, v| {
                e.u32(*v);
            });
        };
        match self {
            Msg::Hello {
                min_version,
                max_version,
                id,
                instance,
            } => {
                e.u16(*min_version)
                    .u16(*max_version)
                    .u64(*id)
                    .u64(*instance);
            }
            Msg::HelloOk {
                version,
                node,
                map_epoch,
            } => {
                e.u16(*version).u64(*node).u64(*map_epoch);
            }
            Msg::Ping | Msg::Pong | Msg::PushOk | Msg::DigestsOk | Msg::HoldsOk | Msg::ExecOk => {}
            Msg::Exec { to, key } | Msg::PushObject { to, key } | Msg::PushKv { to, key } => {
                to.enc(e);
                key.enc(e);
            }
            Msg::ReplExec { to, seq, key } => {
                to.enc(e);
                e.u64(*seq);
                key.enc(e);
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
                to.enc(e);
                key.enc(e);
                e.bytes(kv_from);
                match kv_to {
                    Some(t) => e.bool(true).bytes(t),
                    None => e.bool(false),
                };
                e.u32(*kv_limit);
                if *read_ts != 0 {
                    e.bool(*sized).u64(*read_ts);
                }
            }
            Msg::LookupOk { found } => {
                e.bool(*found);
            }
            Msg::Digests { to, deep } => {
                to.enc(e);
                e.u8(u8::from(*deep));
            }
            Msg::DedupLookup {
                to,
                domain,
                ids,
                from,
            } => {
                to.enc(e);
                e.u64(*domain).seq(ids, |e, (id, at)| {
                    e.raw(id).u64(*at);
                });
                // Only when there is one: builds before it read no more.
                if let Some((name, version)) = from {
                    e.bytes(name).u64(*version);
                }
            }
            Msg::DedupConvert { to, name, version } => {
                to.enc(e);
                e.bytes(name).u64(*version);
            }
            Msg::DedupConvertOk => {}
            Msg::DedupUndo {
                to,
                max_bytes,
                pace,
            } => {
                to.enc(e);
                e.u64(*max_bytes);
                if let Some(p) = pace {
                    e.u32(p.kib_s).u32(p.ms);
                }
            }
            Msg::DedupUndoOk { rewritten, left } => {
                e.u64(*rewritten).u64(*left);
            }
            Msg::DedupLookupOk { answers } => {
                e.bytes(answers);
            }
            Msg::Holds { to } => to.enc(e),
            Msg::Referring { to, after } => {
                to.enc(e);
                enc_after(e, after);
            }
            Msg::ReferringOk { next } => enc_after(e, next),
            Msg::Heartbeat { node } => {
                e.u32(*node);
            }
            Msg::HeartbeatOk {
                map_epoch,
                lease_ms,
            } => {
                e.u64(*map_epoch).u32(*lease_ms);
            }
            Msg::BackfillOk { map_epoch } => {
                e.u64(*map_epoch);
            }
            Msg::FenceOk | Msg::MapPushOk | Msg::PeerDownOk => {}
            Msg::PeerDown { reporter, peer } => {
                e.u32(*reporter).u32(*peer);
            }
            Msg::EndpointDown { reporter, addr } => {
                e.u32(*reporter).str(&addr.to_string());
            }
            Msg::Host { name } => {
                e.str(name);
            }
            Msg::Capability { sealed } => {
                e.bytes(sealed);
            }
            Msg::StartTls | Msg::StartTlsOk | Msg::StartTlsEncrypted => {}
            Msg::StartTlsOffer { encrypt } => {
                e.bool(*encrypt);
            }
            Msg::StartRdma {
                qpn,
                psn,
                lid,
                gid,
                window,
                chunk,
                mtu,
            }
            | Msg::StartRdmaOk {
                qpn,
                psn,
                lid,
                gid,
                window,
                chunk,
                mtu,
            } => {
                e.u32(*qpn)
                    .u32(*psn)
                    .u16(*lid)
                    .u128(*gid)
                    .u32(*window)
                    .u32(*chunk);
                // Left out for a peer from before it, which refuses
                // bytes it doesn't know.
                if let Some(m) = mtu {
                    e.u16(*m);
                }
            }
            Msg::NodeHost { node, name } => {
                e.u32(*node).str(name);
            }
            Msg::FsHeartbeat { id, addr } => {
                e.str(id).str(addr);
            }
            Msg::FsBeat { id, addr, rooms } => {
                e.str(id).str(addr).u64(*rooms);
            }
            Msg::FsBeatOk {
                map_epoch,
                version,
                rooms,
            } => {
                e.u64(*map_epoch).u64(*version);
                e.seq(rooms, |e, r| r.encode(e));
            }
            Msg::FsOwner { name, groups } => {
                e.str(name).seq(groups, |e, g| {
                    e.u32(*g);
                });
            }
            Msg::FsIdmap {
                tenant,
                project,
                fs,
            } => {
                e.u32(*tenant).u32(*project).seq(fs, |e, f| {
                    e.u128(*f);
                });
            }
            Msg::FsIdmapOk { required } => {
                e.bool(*required);
            }
            Msg::FsOwnerOk { extents } => {
                e.seq(extents, |e, (guest, stored, len)| {
                    e.u32(*guest).u32(*stored).u32(*len);
                });
            }
            Msg::Unauthenticated { device, peers } => {
                e.u32(*device).seq(peers, |e, (addr, n)| {
                    e.str(addr).u32(*n);
                });
            }
            Msg::PortReport { node, ports } => {
                e.u32(*node).seq(ports, |e, p| p.encode(e));
            }
            Msg::Fence { epoch, pgs } => {
                e.u64(*epoch).seq(pgs, |e, (p, g)| {
                    e.u32(*p).u32(*g);
                });
            }
            Msg::MapPush { epoch, map } => {
                e.u64(*epoch).bytes(map);
            }
            Msg::Push { to, key, crcs: c } => {
                to.enc(e);
                key.enc(e);
                crcs(e, c);
            }
            Msg::BackfillDone {
                pool,
                pg,
                pg_epoch,
                device,
            } => {
                e.u32(*pool).u32(*pg).u64(*pg_epoch).u32(*device);
            }
            Msg::GetMap { have_epoch } => {
                e.u64(*have_epoch);
            }
            Msg::Map { epoch, map } => {
                e.u64(*epoch).bytes(map);
            }
            Msg::Write {
                to,
                key,
                off,
                crcs: c,
            } => {
                to.enc(e);
                key.enc(e);
                e.u64(*off);
                crcs(e, c);
            }
            Msg::WriteOk { revision } | Msg::ReplOk { revision } => {
                e.u64(*revision);
            }
            Msg::Read { to, key, off, len } => {
                to.enc(e);
                key.enc(e);
                e.u64(*off).u64(*len);
            }
            Msg::ReadOk { crcs: c } => crcs(e, c),
            Msg::Repl {
                to,
                seq,
                key,
                off,
                crcs: c,
            } => {
                to.enc(e);
                e.u64(*seq);
                key.enc(e);
                e.u64(*off);
                crcs(e, c);
            }
            Msg::Lease {
                to,
                key,
                mode,
                takeover,
                label,
            } => {
                to.enc(e);
                key.enc(e);
                e.u8(*mode).bool(*takeover).str(label);
            }
            Msg::LeaseRelease { to, key } => {
                to.enc(e);
                key.enc(e);
            }
            Msg::LeaseDelegates { to, key, delegates } => {
                to.enc(e);
                key.enc(e);
                e.seq(delegates, |e, d| {
                    e.u64(*d);
                });
            }
            Msg::LeasePromote {
                to,
                key,
                label,
                dry_run,
            } => {
                to.enc(e);
                key.enc(e);
                e.str(label).bool(*dry_run);
            }
            Msg::LeaseOk { version } => {
                e.u64(*version);
            }
            Msg::LeaseHeld {
                holder,
                delegates,
                remaining_ms,
                label,
            } => {
                e.u64(*holder)
                    .seq(delegates, |e, d| {
                        e.u64(*d);
                    })
                    .u32(*remaining_ms)
                    .str(label);
            }
            Msg::LeaseRenew {
                pool,
                map_epoch,
                leases,
            } => {
                e.u32(*pool)
                    .u64(*map_epoch)
                    .seq(leases, |e, (pg, pe, name, lease)| {
                        e.u32(*pg).u64(*pe).bytes(name).u64(*lease);
                    });
            }
            Msg::LeaseRenewOk { results } => {
                e.seq(results, |e, (r, v)| {
                    e.u8(*r).u64(*v);
                });
            }
            Msg::Blocklist { ids } => {
                e.seq(ids, |e, i| {
                    e.u64(*i);
                });
            }
            Msg::BlocklistOk { map_epoch } | Msg::Noted { map_epoch } => {
                e.u64(*map_epoch);
            }
            Msg::DeviceFailed { device } => {
                e.u32(*device);
            }
            Msg::DeviceSpace {
                device,
                total_bytes,
                free_bytes,
            } => {
                e.u32(*device).u64(*total_bytes).u64(*free_bytes);
            }
            Msg::DeviceKind { device, kind } => {
                e.u32(*device).u8(*kind);
            }
            Msg::DeviceFormat { device, format } => {
                e.u32(*device).u8(*format);
            }
            Msg::PgSplit {
                pool,
                pg,
                pg_epoch,
                device,
            } => {
                e.u32(*pool).u32(*pg).u64(*pg_epoch).u32(*device);
            }
            Msg::CacheRelease { pool, pg } => {
                e.u32(*pool).u32(*pg);
            }
            Msg::ReadCopy {
                to,
                key,
                layers,
                off,
                len,
            } => {
                to.enc(e);
                key.enc(e);
                e.bool(layers.is_some());
                if let Some(l) = layers {
                    layers_enc(e, l);
                }
                e.u64(*off).u64(*len);
            }
            Msg::MemberSlow {
                reporter,
                pool,
                pg,
                pg_epoch,
                device,
            } => {
                e.u32(*reporter)
                    .u32(*pool)
                    .u32(*pg)
                    .u64(*pg_epoch)
                    .u32(*device);
            }
            Msg::ScrubReport {
                pool,
                pg,
                unresolved,
            } => {
                e.u32(*pool).u32(*pg).u32(*unresolved);
            }
            Msg::ScrubAges { pool } => {
                e.u32(*pool);
            }
            Msg::ScrubAgesOk { pgs } => {
                e.seq(pgs, |e, (g, light, deep)| {
                    e.u32(*g).u64(*light).u64(*deep);
                });
            }
            Msg::ScrubNow { pgs, deep, cancel } => {
                e.seq(pgs, |e, (p, g)| {
                    e.u32(*p).u32(*g);
                })
                .bool(*deep)
                .bool(*cancel);
            }
            Msg::ScrubNowOk { queued } => {
                e.u32(*queued);
            }
            Msg::Stuck { device, pgs } => {
                e.u32(*device).seq(pgs, |e, (p, g, ep)| {
                    e.u32(*p).u32(*g).u64(*ep);
                });
            }
            Msg::StuckState => {}
            Msg::StuckStateOk { stuck } => {
                e.seq(stuck, |e, (d, p, g, ep)| {
                    e.u32(*d).u32(*p).u32(*g).u64(*ep);
                });
            }
            Msg::DriveState => {}
            Msg::DriveStateOk { drives } => {
                e.seq(drives, |e, (d, note)| {
                    e.u32(*d).str(note);
                });
            }
            Msg::DeviceSlow { device } => {
                e.u32(*device);
            }
            Msg::SlowState => {}
            Msg::DedupBacklog { device, pools } => {
                e.u32(*device).seq(pools, |e, p| p.enc(e));
            }
            Msg::BacklogState => {}
            Msg::BacklogStateOk { backlogs } => {
                e.seq(backlogs, |e, (d, p)| {
                    e.u32(*d);
                    p.enc(e);
                });
            }
            Msg::SlowStateOk { slow } => {
                e.seq(slow, |e, (d, held)| {
                    e.u32(*d).u8(*held as u8);
                });
            }
            Msg::FormatState => {}
            Msg::FormatStateOk { formats } => {
                e.seq(formats, |e, (d, f)| {
                    e.u32(*d).u8(*f);
                });
            }
            Msg::Timestamps { count } => {
                e.u32(*count);
            }
            Msg::TimestampsOk { first } => {
                e.u64(*first);
            }
            Msg::SafePoint { below, pgs } => {
                e.u64(*below).seq(pgs, |e, (p, g, n)| {
                    e.u32(*p).u32(*g).u32(*n);
                });
            }
            Msg::SafePointOk { ts, collect } => {
                e.u64(*ts).u64(*collect);
            }
            Msg::DedupSweep {
                pool,
                pgs,
                bytes,
                freed,
            } => {
                debug_assert!(freed.is_none() || bytes.is_some());
                e.u32(*pool).seq(pgs, |e, (g, ep, n, s)| {
                    e.u32(*g).u64(*ep).u32(*n).u64(*s);
                });
                // Only to a member that reads it: builds before read no more.
                if let Some(b) = bytes {
                    e.seq(b, |e, (r, c)| {
                        e.u64(*r).u64(*c);
                    });
                    if let Some(f) = freed {
                        e.seq(f, |e, (g, s)| {
                            e.u32(*g).u64(*s);
                        });
                    }
                }
            }
            Msg::DedupSweepOk {
                running,
                complete,
                pool,
            } => {
                e.u64(*running).u64(*complete);
                if let Some(p) = pool {
                    match p.measured {
                        Some((r, c)) => e.bool(true).u64(r).u64(c),
                        None => e.bool(false),
                    };
                    e.bool(p.swept_off);
                    if let Some(h) = p.free_held {
                        e.bool(h);
                    }
                }
            }
            Msg::KvHold { name, ts } => {
                e.str(name).u64(*ts);
            }
            Msg::KvHoldOk { safe_point } => {
                e.u64(*safe_point);
            }
            Msg::PgUsage { device, full, pgs } => {
                e.u32(*device).bool(*full).seq(pgs, |e, (p, g, b)| {
                    e.u32(*p).u32(*g).u64(*b);
                });
            }
            Msg::PgUsageOk { known } => {
                e.u32(*known);
            }
            Msg::PgSpace {
                device,
                full,
                heads,
            } => {
                e.u32(*device).bool(*full).u64(*heads);
            }
            Msg::PgSpaceOk { known, heads } => {
                e.u32(*known).u64(*heads);
            }
            Msg::PerfReport { report } => report.encode(e),
            Msg::LeaderState | Msg::FsCall | Msg::FsReply => {}
            Msg::FsWrite {
                to,
                key,
                off,
                crcs: c,
                version,
            } => {
                to.enc(e);
                key.enc(e);
                e.u64(*off);
                crcs(e, c);
                e.u64(*version);
            }
            Msg::FsFence {
                to,
                key,
                version,
                from,
                end,
                epoch,
            } => {
                to.enc(e);
                key.enc(e);
                e.u64(*version).u64(*from);
                if *end != FENCE_TO_END || *epoch != 0 {
                    e.u64(*end);
                }
                if *epoch != 0 {
                    e.u64(*epoch);
                }
            }
            Msg::FsFloor {
                lineage,
                branch,
                epoch,
            } => {
                e.u128(*lineage).u32(*branch).u64(*epoch);
            }
            Msg::FsFloorOk { map_epoch } => {
                e.u64(*map_epoch);
            }
            Msg::LeaderStateOk {
                heard,
                inconsistent,
                flapping,
                space,
            } => {
                e.seq(heard, |e, (n, ms)| {
                    e.u32(*n).u64(*ms);
                })
                .seq(inconsistent, |e, (p, g, k)| {
                    e.u32(*p).u32(*g).u32(*k);
                })
                .seq(flapping, |e, (n, k)| {
                    e.u32(*n).u32(*k);
                })
                .seq(space, |e, (d, t, f)| {
                    e.u32(*d).u64(*t).u64(*f);
                });
            }
            Msg::Fetch { to, key } => {
                to.enc(e);
                key.enc(e);
            }
            Msg::FetchOk { found } => {
                e.bool(*found);
            }
            Msg::FetchPart {
                to,
                key,
                first,
                kv_from,
            } => {
                to.enc(e);
                key.enc(e);
                e.bool(*first).bytes(kv_from);
            }
            Msg::FetchPartOk { found, next } => {
                e.bool(*found);
                match next {
                    Some(n) => e.bool(true).bytes(n),
                    None => e.bool(false),
                };
            }
            Msg::ReadAt {
                to,
                key,
                layers,
                off,
                len,
            }
            | Msg::Sources {
                to,
                key,
                layers,
                off,
                len,
            } => {
                to.enc(e);
                key.enc(e);
                layers_enc(e, layers);
                e.u64(*off).u64(*len);
            }
            Msg::Versions { to, key } => {
                to.enc(e);
                key.enc(e);
            }
            Msg::Snapshot { to, key, token }
            | Msg::Quiesce { to, key, token }
            | Msg::Release { to, key, token } => {
                to.enc(e);
                key.enc(e);
                e.u64(*token);
            }
            Msg::ReadAtOk { crcs: c, sources } => {
                crcs(e, c);
                e.seq(sources, |e, (b, ep)| {
                    e.u32(*b).u64(*ep);
                });
            }
            Msg::ReadRefsOk {
                crcs: c,
                sources,
                refs,
            } => {
                crcs(e, c);
                e.seq(sources, |e, (b, ep)| {
                    e.u32(*b).u64(*ep);
                });
                e.seq(refs, |e, r| r.enc(e));
            }
            Msg::VersionsOk { versions } => {
                e.seq(versions, |e, v| {
                    e.u64(*v);
                });
            }
            Msg::DropVersions {
                to,
                key,
                from,
                upto,
            } => {
                to.enc(e);
                key.enc(e);
                e.u64(*from).u64(*upto);
            }
            Msg::Flatten { to, key, layers } => {
                to.enc(e);
                key.enc(e);
                layers_enc(e, layers);
            }
            Msg::Watch { to, key, version } => {
                to.enc(e);
                key.enc(e);
                e.u64(*version);
            }
            Msg::WatchOk { event, token } => {
                e.u8(*event).u64(*token);
            }
            Msg::Quiesced { to, key, token } => {
                to.enc(e);
                key.enc(e);
                e.u64(*token);
            }
            Msg::Error {
                code,
                map_epoch,
                detail,
            } => {
                e.u16(*code as u16).u64(*map_epoch).str(detail);
            }
        }
    }

    pub fn decode(kind: u16, body: &[u8]) -> Result<Self, FrameError> {
        use kind::*;
        let mut d = Dec::new(body);
        let crcs = |d: &mut Dec<'_>| d.seq(4, |d| d.u32());
        let m = match kind {
            HELLO => Msg::Hello {
                min_version: d.u16()?,
                max_version: d.u16()?,
                id: d.u64()?,
                instance: d.u64()?,
            },
            HELLO_OK => Msg::HelloOk {
                version: d.u16()?,
                node: d.u64()?,
                map_epoch: d.u64()?,
            },
            PING => Msg::Ping,
            PONG => Msg::Pong,
            GET_MAP => Msg::GetMap {
                have_epoch: d.u64()?,
            },
            MAP => Msg::Map {
                epoch: d.u64()?,
                map: d.bytes()?.to_vec(),
            },
            WRITE => Msg::Write {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                off: d.u64()?,
                crcs: crcs(&mut d)?,
            },
            WRITE_OK => Msg::WriteOk { revision: d.u64()? },
            READ => Msg::Read {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                off: d.u64()?,
                len: d.u64()?,
            },
            READ_OK => Msg::ReadOk {
                crcs: crcs(&mut d)?,
            },
            REPL => Msg::Repl {
                to: Target::dec(&mut d)?,
                seq: d.u64()?,
                key: WireKey::dec(&mut d)?,
                off: d.u64()?,
                crcs: crcs(&mut d)?,
            },
            REPL_OK => Msg::ReplOk { revision: d.u64()? },
            PUSH => Msg::Push {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                crcs: crcs(&mut d)?,
            },
            PUSH_OK => Msg::PushOk,
            EXEC => Msg::Exec {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
            },
            EXEC_OK => Msg::ExecOk,
            REPL_EXEC => Msg::ReplExec {
                to: Target::dec(&mut d)?,
                seq: d.u64()?,
                key: WireKey::dec(&mut d)?,
            },
            LOOKUP | LOOKUP_SIZED | LOOKUP_READ => {
                let (to, key) = (Target::dec(&mut d)?, WireKey::dec(&mut d)?);
                let kv_from = d.bytes()?.to_vec();
                let kv_to = if d.bool()? {
                    Some(d.bytes()?.to_vec())
                } else {
                    None
                };
                let kv_limit = d.u32()?;
                let (sized, read_ts) = if kind == LOOKUP_READ {
                    let sized = d.bool()?;
                    match d.u64()? {
                        0 => {
                            return Err(FrameError::Decode(DecodeError::Invalid {
                                field: "read timestamp",
                                value: 0,
                            }));
                        }
                        ts => (sized, ts),
                    }
                } else {
                    (kind == LOOKUP_SIZED, 0)
                };
                Msg::Lookup {
                    to,
                    key,
                    kv_from,
                    kv_to,
                    kv_limit,
                    sized,
                    read_ts,
                }
            }
            LOOKUP_OK => Msg::LookupOk { found: d.bool()? },
            PUSH_OBJECT => Msg::PushObject {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
            },
            PUSH_KV => Msg::PushKv {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
            },
            DIGESTS => Msg::Digests {
                to: Target::dec(&mut d)?,
                deep: d.u8()? != 0,
            },
            DEDUP_LOOKUP => Msg::DedupLookup {
                to: Target::dec(&mut d)?,
                domain: d.u64()?,
                ids: d.seq(40, |d| {
                    Ok((d.raw(32)?.try_into().expect("32 bytes"), d.u64()?))
                })?,
                from: if d.remaining() > 0 {
                    Some((d.bytes()?.to_vec(), d.u64()?))
                } else {
                    None
                },
            },
            DEDUP_CONVERT => Msg::DedupConvert {
                to: Target::dec(&mut d)?,
                name: d.bytes()?.to_vec(),
                version: d.u64()?,
            },
            DEDUP_CONVERT_OK => Msg::DedupConvertOk,
            DEDUP_UNDO => Msg::DedupUndo {
                to: Target::dec(&mut d)?,
                max_bytes: d.u64()?,
                pace: match d.remaining() {
                    0 => None,
                    // A leader of UNDO_RATE_VERSION: MiB/s, no time limit.
                    2 => Some(UndoPace {
                        kib_s: u32::from(d.u16()?) << 10,
                        ms: 0,
                    }),
                    _ => Some(UndoPace {
                        kib_s: d.u32()?,
                        ms: d.u32()?,
                    }),
                },
            },
            DEDUP_UNDO_OK => Msg::DedupUndoOk {
                rewritten: d.u64()?,
                left: d.u64()?,
            },
            DEDUP_LOOKUP_OK => Msg::DedupLookupOk {
                answers: d.bytes()?.to_vec(),
            },
            DIGESTS_OK => Msg::DigestsOk,
            HOLDS => Msg::Holds {
                to: Target::dec(&mut d)?,
            },
            HOLDS_OK => Msg::HoldsOk,
            REFERRING => Msg::Referring {
                to: Target::dec(&mut d)?,
                after: dec_after(&mut d)?,
            },
            REFERRING_OK => Msg::ReferringOk {
                next: dec_after(&mut d)?,
            },
            HEARTBEAT => Msg::Heartbeat { node: d.u32()? },
            HEARTBEAT_OK => Msg::HeartbeatOk {
                map_epoch: d.u64()?,
                lease_ms: d.u32()?,
            },
            FENCE => Msg::Fence {
                epoch: d.u64()?,
                pgs: d.seq(8, |d| Ok((d.u32()?, d.u32()?)))?,
            },
            FENCE_OK => Msg::FenceOk,
            MAP_PUSH => Msg::MapPush {
                epoch: d.u64()?,
                map: d.bytes()?.to_vec(),
            },
            MAP_PUSH_OK => Msg::MapPushOk,
            PEER_DOWN => Msg::PeerDown {
                reporter: d.u32()?,
                peer: d.u32()?,
            },
            PEER_DOWN_OK => Msg::PeerDownOk,
            ENDPOINT_DOWN => Msg::EndpointDown {
                reporter: d.u32()?,
                addr: d.str()?.parse().map_err(|_| DecodeError::Utf8)?,
            },
            START_TLS => Msg::StartTls,
            START_TLS_OK => Msg::StartTlsOk,
            START_TLS_OFFER => Msg::StartTlsOffer { encrypt: d.bool()? },
            START_TLS_ENCRYPTED => Msg::StartTlsEncrypted,
            START_RDMA => Msg::StartRdma {
                qpn: d.u32()?,
                psn: d.u32()?,
                lid: d.u16()?,
                gid: d.u128()?,
                window: d.u32()?,
                chunk: d.u32()?,
                mtu: if d.remaining() > 0 {
                    Some(d.u16()?)
                } else {
                    None
                },
            },
            START_RDMA_OK => Msg::StartRdmaOk {
                qpn: d.u32()?,
                psn: d.u32()?,
                lid: d.u16()?,
                gid: d.u128()?,
                window: d.u32()?,
                chunk: d.u32()?,
                mtu: if d.remaining() > 0 {
                    Some(d.u16()?)
                } else {
                    None
                },
            },
            CAPABILITY => Msg::Capability {
                sealed: d.bytes()?.to_vec(),
            },
            HOST => Msg::Host {
                name: d.str()?.to_string(),
            },
            NODE_HOST => Msg::NodeHost {
                node: d.u32()?,
                name: d.str()?.to_string(),
            },
            FS_HEARTBEAT => Msg::FsHeartbeat {
                id: d.str()?.to_string(),
                addr: d.str()?.to_string(),
            },
            FS_BEAT => Msg::FsBeat {
                id: d.str()?.to_string(),
                addr: d.str()?.to_string(),
                rooms: d.u64()?,
            },
            FS_BEAT_OK => Msg::FsBeatOk {
                map_epoch: d.u64()?,
                version: d.u64()?,
                rooms: d.seq(space::FsRoom::MIN_BYTES, space::FsRoom::decode)?,
            },
            FS_OWNER => Msg::FsOwner {
                name: d.str()?.to_string(),
                groups: d.seq(4, |d| d.u32())?,
            },
            FS_OWNER_OK => Msg::FsOwnerOk {
                extents: d.seq(12, |d| Ok((d.u32()?, d.u32()?, d.u32()?)))?,
            },
            FS_IDMAP => Msg::FsIdmap {
                tenant: d.u32()?,
                project: d.u32()?,
                fs: d.seq(16, |d| d.u128())?,
            },
            FS_IDMAP_OK => Msg::FsIdmapOk {
                required: d.bool()?,
            },
            FS_CALL => Msg::FsCall,
            FS_REPLY => Msg::FsReply,
            FS_WRITE => Msg::FsWrite {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                off: d.u64()?,
                crcs: crcs(&mut d)?,
                version: d.u64()?,
            },
            FS_FENCE => Msg::FsFence {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                version: d.u64()?,
                from: d.u64()?,
                end: if d.remaining() > 0 {
                    d.u64()?
                } else {
                    FENCE_TO_END
                },
                epoch: if d.remaining() > 0 { d.u64()? } else { 0 },
            },
            FS_FLOOR => Msg::FsFloor {
                lineage: d.u128()?,
                branch: d.u32()?,
                epoch: d.u64()?,
            },
            FS_FLOOR_OK => Msg::FsFloorOk {
                map_epoch: d.u64()?,
            },
            UNAUTHENTICATED => Msg::Unauthenticated {
                device: d.u32()?,
                peers: d.seq(8, |d| Ok((d.str()?.to_string(), d.u32()?)))?,
            },
            PORT_REPORT => Msg::PortReport {
                node: d.u32()?,
                ports: d.seq(4, PortSample::decode)?,
            },
            BACKFILL_DONE => Msg::BackfillDone {
                pool: d.u32()?,
                pg: d.u32()?,
                pg_epoch: d.u64()?,
                device: d.u32()?,
            },
            BACKFILL_OK => Msg::BackfillOk {
                map_epoch: d.u64()?,
            },
            LEASE => Msg::Lease {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                mode: d.u8()?,
                takeover: d.bool()?,
                label: d.str()?.to_string(),
            },
            LEASE_OK => Msg::LeaseOk { version: d.u64()? },
            LEASE_HELD => Msg::LeaseHeld {
                holder: d.u64()?,
                delegates: d.seq(8, |d| d.u64())?,
                remaining_ms: d.u32()?,
                label: d.str()?.to_string(),
            },
            LEASE_DELEGATES => Msg::LeaseDelegates {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                delegates: d.seq(8, |d| d.u64())?,
            },
            LEASE_PROMOTE => Msg::LeasePromote {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                label: d.str()?.to_string(),
                dry_run: d.bool()?,
            },
            LEASE_RELEASE => Msg::LeaseRelease {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
            },
            LEASE_RENEW => Msg::LeaseRenew {
                pool: d.u32()?,
                map_epoch: d.u64()?,
                leases: d.seq(24, |d| {
                    Ok((d.u32()?, d.u64()?, d.bytes()?.to_vec(), d.u64()?))
                })?,
            },
            LEASE_RENEW_OK => Msg::LeaseRenewOk {
                results: d.seq(9, |d| Ok((d.u8()?, d.u64()?)))?,
            },
            BLOCKLIST => Msg::Blocklist {
                ids: d.seq(8, |d| d.u64())?,
            },
            BLOCKLIST_OK => Msg::BlocklistOk {
                map_epoch: d.u64()?,
            },
            DEVICE_FAILED => Msg::DeviceFailed { device: d.u32()? },
            DEVICE_SPACE => Msg::DeviceSpace {
                device: d.u32()?,
                total_bytes: d.u64()?,
                free_bytes: d.u64()?,
            },
            DEVICE_KIND => Msg::DeviceKind {
                device: d.u32()?,
                kind: d.u8()?,
            },
            DEVICE_FORMAT => Msg::DeviceFormat {
                device: d.u32()?,
                format: d.u8()?,
            },
            PG_SPLIT => Msg::PgSplit {
                pool: d.u32()?,
                pg: d.u32()?,
                pg_epoch: d.u64()?,
                device: d.u32()?,
            },
            CACHE_RELEASE => Msg::CacheRelease {
                pool: d.u32()?,
                pg: d.u32()?,
            },
            READ_COPY => Msg::ReadCopy {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                layers: if d.bool()? {
                    Some(layers_dec(&mut d)?)
                } else {
                    None
                },
                off: d.u64()?,
                len: d.u64()?,
            },
            MEMBER_SLOW => Msg::MemberSlow {
                reporter: d.u32()?,
                pool: d.u32()?,
                pg: d.u32()?,
                pg_epoch: d.u64()?,
                device: d.u32()?,
            },
            SCRUB_REPORT => Msg::ScrubReport {
                pool: d.u32()?,
                pg: d.u32()?,
                unresolved: d.u32()?,
            },
            SCRUB_AGES => Msg::ScrubAges { pool: d.u32()? },
            SCRUB_AGES_OK => Msg::ScrubAgesOk {
                pgs: d.seq(20, |d| Ok((d.u32()?, d.u64()?, d.u64()?)))?,
            },
            SCRUB_NOW => Msg::ScrubNow {
                pgs: d.seq(8, |d| Ok((d.u32()?, d.u32()?)))?,
                deep: d.bool()?,
                cancel: d.bool()?,
            },
            SCRUB_NOW_OK => Msg::ScrubNowOk { queued: d.u32()? },
            STUCK => Msg::Stuck {
                device: d.u32()?,
                pgs: d.seq(16, |d| Ok((d.u32()?, d.u32()?, d.u64()?)))?,
            },
            STUCK_STATE => Msg::StuckState,
            STUCK_STATE_OK => Msg::StuckStateOk {
                stuck: d.seq(20, |d| Ok((d.u32()?, d.u32()?, d.u32()?, d.u64()?)))?,
            },
            DRIVE_STATE => Msg::DriveState,
            DRIVE_STATE_OK => Msg::DriveStateOk {
                drives: d.seq(8, |d| Ok((d.u32()?, d.str()?.to_string())))?,
            },
            DEVICE_SLOW => Msg::DeviceSlow { device: d.u32()? },
            SLOW_STATE => Msg::SlowState,
            DEDUP_BACKLOG => Msg::DedupBacklog {
                device: d.u32()?,
                pools: d.seq(24, PoolBacklog::dec)?,
            },
            BACKLOG_STATE => Msg::BacklogState,
            BACKLOG_STATE_OK => Msg::BacklogStateOk {
                backlogs: d.seq(28, |d| Ok((d.u32()?, PoolBacklog::dec(d)?)))?,
            },
            SLOW_STATE_OK => Msg::SlowStateOk {
                slow: d.seq(5, |d| Ok((d.u32()?, d.u8()? != 0)))?,
            },
            FORMAT_STATE => Msg::FormatState,
            FORMAT_STATE_OK => Msg::FormatStateOk {
                formats: d.seq(5, |d| Ok((d.u32()?, d.u8()?)))?,
            },
            TIMESTAMPS => Msg::Timestamps { count: d.u32()? },
            TIMESTAMPS_OK => Msg::TimestampsOk { first: d.u64()? },
            SAFE_POINT => Msg::SafePoint {
                below: d.u64()?,
                pgs: d.seq(12, |d| Ok((d.u32()?, d.u32()?, d.u32()?)))?,
            },
            SAFE_POINT_OK => Msg::SafePointOk {
                ts: d.u64()?,
                collect: d.u64()?,
            },
            DEDUP_SWEEP => Msg::DedupSweep {
                pool: d.u32()?,
                pgs: d.seq(24, |d| Ok((d.u32()?, d.u64()?, d.u32()?, d.u64()?)))?,
                bytes: if d.remaining() > 0 {
                    Some(d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?)
                } else {
                    None
                },
                freed: if d.remaining() > 0 {
                    Some(d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?)
                } else {
                    None
                },
            },
            DEDUP_SWEEP_OK => Msg::DedupSweepOk {
                running: d.u64()?,
                complete: d.u64()?,
                pool: if d.remaining() > 0 {
                    let measured = if d.bool()? {
                        Some((d.u64()?, d.u64()?))
                    } else {
                        None
                    };
                    Some(SweptPool {
                        measured,
                        swept_off: d.bool()?,
                        free_held: if d.remaining() > 0 {
                            Some(d.bool()?)
                        } else {
                            None
                        },
                    })
                } else {
                    None
                },
            },
            KV_HOLD => Msg::KvHold {
                name: d.str()?.to_string(),
                ts: d.u64()?,
            },
            KV_HOLD_OK => Msg::KvHoldOk {
                safe_point: d.u64()?,
            },
            NOTED => Msg::Noted {
                map_epoch: d.u64()?,
            },
            PG_USAGE => Msg::PgUsage {
                device: d.u32()?,
                full: d.bool()?,
                pgs: d.seq(16, |d| Ok((d.u32()?, d.u32()?, d.u64()?)))?,
            },
            PG_USAGE_OK => Msg::PgUsageOk { known: d.u32()? },
            PG_SPACE => Msg::PgSpace {
                device: d.u32()?,
                full: d.bool()?,
                heads: d.u64()?,
            },
            PG_SPACE_OK => Msg::PgSpaceOk {
                known: d.u32()?,
                heads: d.u64()?,
            },
            PERF_REPORT => Msg::PerfReport {
                report: perf::PerfReport::decode(&mut d)?,
            },
            LEADER_STATE => Msg::LeaderState,
            LEADER_STATE_OK => Msg::LeaderStateOk {
                heard: d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?,
                inconsistent: d.seq(12, |d| Ok((d.u32()?, d.u32()?, d.u32()?)))?,
                flapping: d.seq(8, |d| Ok((d.u32()?, d.u32()?)))?,
                space: d.seq(20, |d| Ok((d.u32()?, d.u64()?, d.u64()?)))?,
            },
            FETCH => Msg::Fetch {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
            },
            FETCH_OK => Msg::FetchOk { found: d.bool()? },
            FETCH_PART => Msg::FetchPart {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                first: d.bool()?,
                kv_from: d.bytes()?.to_vec(),
            },
            FETCH_PART_OK => Msg::FetchPartOk {
                found: d.bool()?,
                next: if d.bool()? {
                    Some(d.bytes()?.to_vec())
                } else {
                    None
                },
            },
            READ_AT => Msg::ReadAt {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                layers: layers_dec(&mut d)?,
                off: d.u64()?,
                len: d.u64()?,
            },
            VERSIONS => Msg::Versions {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
            },
            SOURCES => Msg::Sources {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                layers: layers_dec(&mut d)?,
                off: d.u64()?,
                len: d.u64()?,
            },
            READ_AT_OK => Msg::ReadAtOk {
                crcs: crcs(&mut d)?,
                sources: d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?,
            },
            READ_REFS_OK => Msg::ReadRefsOk {
                crcs: crcs(&mut d)?,
                sources: d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?,
                refs: d.seq(49, WireRef::dec)?,
            },
            VERSIONS_OK => Msg::VersionsOk {
                versions: d.seq(8, |d| d.u64())?,
            },
            DROP_VERSIONS => Msg::DropVersions {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                from: d.u64()?,
                upto: d.u64()?,
            },
            FLATTEN => Msg::Flatten {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                layers: layers_dec(&mut d)?,
            },
            WATCH => Msg::Watch {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                version: d.u64()?,
            },
            WATCH_OK => Msg::WatchOk {
                event: d.u8()?,
                token: d.u64()?,
            },
            QUIESCED => Msg::Quiesced {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                token: d.u64()?,
            },
            SNAPSHOT => Msg::Snapshot {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                token: d.u64()?,
            },
            QUIESCE => Msg::Quiesce {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                token: d.u64()?,
            },
            RELEASE => Msg::Release {
                to: Target::dec(&mut d)?,
                key: WireKey::dec(&mut d)?,
                token: d.u64()?,
            },
            ERROR => Msg::Error {
                code: Code::from_u16(d.u16()?),
                map_epoch: d.u64()?,
                detail: d.str()?.to_string(),
            },
            k => return Err(FrameError::Kind(k)),
        };
        d.finish()?;
        Ok(m)
    }
}

fn layers_enc(e: &mut Enc, layers: &[(u32, u64, u64)]) {
    e.seq(layers, |e, (b, lo, hi)| {
        e.u32(*b).u64(*lo).u64(*hi);
    });
}

fn layers_dec(d: &mut Dec<'_>) -> Result<Vec<(u32, u64, u64)>, DecodeError> {
    d.seq(20, |d| Ok((d.u32()?, d.u64()?, d.u64()?)))
}

/// [`Msg::WatchOk`] events.
pub const WATCH_CHANGED: u8 = 0;
pub const WATCH_QUIESCE: u8 = 1;

/// Lease modes (06-metadata.md §9): `rw` is exclusive; `ro` is shared, and
/// only for snapshots (D18).
pub const LEASE_RW: u8 = 0;
/// The longest lease label ([`Msg::Lease`]).
pub const LABEL_MAX: usize = 64;
pub const LEASE_RO: u8 = 1;
/// Results of a renewal ([`Msg::LeaseRenewOk`]).
pub const LEASE_RENEWED: u8 = 0;
/// Another instance holds it now, or the volume is gone.
pub const LEASE_LOST: u8 = 1;
/// Not decided here (map changed, not primary): renew again.
pub const LEASE_RETRY: u8 = 2;
/// How often a holder renews its leases, and how long after the last
/// renewal its header's primary keeps the lease (04-decisions.md D75).
pub const LEASE_RENEW_EVERY: std::time::Duration = std::time::Duration::from_secs(1);
pub const LEASE_EXPIRES: std::time::Duration = std::time::Duration::from_secs(4);

/// The digest reported for a copy whose blocks failed their checksums; a
/// healthy object's digest is never this value.
pub const DAMAGED: u64 = 0;

/// The payload of [`Msg::DigestsOk`]: each object's key and content
/// digest, in key order. In the payload rather than the body, so a PG's
/// list isn't bounded by [`MAX_BODY`].
pub fn encode_digests(entries: &[(WireKey, u64)]) -> Vec<u8> {
    let mut e = Enc::new();
    e.seq(entries, |e, (k, d)| {
        k.enc(e);
        e.u64(*d);
    });
    e.into_vec()
}

pub fn decode_digests(payload: &[u8]) -> Result<Vec<(WireKey, u64)>, DecodeError> {
    let mut d = Dec::new(payload);
    let v = d.seq(1 + 4 + 8 + 8, |d| Ok((WireKey::dec(d)?, d.u64()?)))?;
    d.finish()?;
    Ok(v)
}

/// What a copy holds of one object ([`Msg::HoldsOk`]): a digest of which
/// blocks it holds, and how many.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldBlocks {
    pub digest: u64,
    pub blocks: u64,
}

fn enc_after(e: &mut Enc, k: &Option<WireKey>) {
    e.bool(k.is_some());
    if let Some(k) = k {
        k.enc(e);
    }
}

fn dec_after(d: &mut Dec<'_>) -> Result<Option<WireKey>, DecodeError> {
    Ok(if d.bool()? {
        Some(WireKey::dec(d)?)
    } else {
        None
    })
}

/// The content objects an object refers to: each one's domain and id.
pub type Contents = Vec<(u64, [u8; 32])>;

/// The payload of [`Msg::ReferringOk`]: each object that refers to content
/// objects, and those.
pub fn encode_referring(entries: &[(WireKey, Contents)]) -> Vec<u8> {
    let mut e = Enc::new();
    e.seq(entries, |e, (k, c)| {
        k.enc(e);
        e.seq(c, |e, (domain, id)| {
            e.u64(*domain).raw(id);
        });
    });
    e.into_vec()
}

pub fn decode_referring(payload: &[u8]) -> Result<Vec<(WireKey, Contents)>, DecodeError> {
    let mut d = Dec::new(payload);
    let v = d.seq(1 + 4 + 8 + 4, |d| {
        let k = WireKey::dec(d)?;
        Ok((
            k,
            d.seq(8 + 32, |d| {
                Ok((d.u64()?, d.raw(32)?.try_into().expect("32 bytes")))
            })?,
        ))
    })?;
    d.finish()?;
    Ok(v)
}

/// The payload of [`Msg::HoldsOk`]: each object's key and what it holds.
pub fn encode_holds(entries: &[(WireKey, HeldBlocks)]) -> Vec<u8> {
    let mut e = Enc::new();
    e.seq(entries, |e, (k, h)| {
        k.enc(e);
        e.u64(h.digest).u64(h.blocks);
    });
    e.into_vec()
}

pub fn decode_holds(payload: &[u8]) -> Result<Vec<(WireKey, HeldBlocks)>, DecodeError> {
    let mut d = Dec::new(payload);
    let v = d.seq(1 + 4 + 8 + 16, |d| {
        Ok((
            WireKey::dec(d)?,
            HeldBlocks {
                digest: d.u64()?,
                blocks: d.u64()?,
            },
        ))
    })?;
    d.finish()?;
    Ok(v)
}

/// The rest of a [`Msg::ScrubReport`] (28-scrub.md §31.4, D227): what one
/// scrub of a PG did and found, in its payload.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScrubDetail {
    /// Unix seconds when the scrub of the PG started.
    pub started: u64,
    pub took_ms: u32,
    pub deep: bool,
    /// Objects whose copies were compared.
    pub compared: u32,
    /// Objects whose copies still differed when looked at again.
    pub inconsistent: u32,
    /// Objects repaired from the majority's copy.
    pub repaired: u32,
    /// Objects of the primary's copy that failed their checksums and
    /// weren't replaced by a good copy.
    pub damaged: u32,
    /// Objects with blocks of zeros on a copy where another has holes
    /// (D223), and how many of them were repaired.
    pub holes: u32,
    pub holes_repaired: u32,
    /// Why the hole check was skipped (I253); empty when it ran.
    pub holes_skipped: String,
}

/// The payload of [`Msg::ScrubReport`]. Fields are only ever added at the
/// end; a decoder ignores what follows the fields it knows.
pub fn encode_scrub_detail(r: &ScrubDetail) -> Vec<u8> {
    let mut e = Enc::new();
    e.u64(r.started)
        .u32(r.took_ms)
        .bool(r.deep)
        .u32(r.compared)
        .u32(r.inconsistent)
        .u32(r.repaired)
        .u32(r.damaged)
        .u32(r.holes)
        .u32(r.holes_repaired)
        .str(&r.holes_skipped);
    e.into_vec()
}

pub fn decode_scrub_detail(payload: &[u8]) -> Result<ScrubDetail, DecodeError> {
    let mut d = Dec::new(payload);
    Ok(ScrubDetail {
        started: d.u64()?,
        took_ms: d.u32()?,
        deep: d.bool()?,
        compared: d.u32()?,
        inconsistent: d.u32()?,
        repaired: d.u32()?,
        damaged: d.u32()?,
        holes: d.u32()?,
        holes_repaired: d.u32()?,
        holes_skipped: d.str()?.to_string(),
    })
}

/// One operation of an atomic list on an object ([`Msg::Exec`]): the
/// engine's operations (08-engine.md §7.2), with assertions on attributes in
/// place of revisions, which differ between an object's copies (I6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireOp {
    AssertExists,
    AssertAbsent,
    /// The attribute has this value (`None`: it is absent).
    AssertAttr {
        name: Vec<u8>,
        value: Option<Vec<u8>>,
    },
    /// Creates the object if it is absent.
    Touch,
    /// `data` is whole blocks.
    Write {
        off: u64,
        data: Vec<u8>,
    },
    Zero {
        off: u64,
        len: u64,
    },
    Truncate(u64),
    SetAttr(Vec<u8>, Vec<u8>),
    RmAttr(Vec<u8>),
    KvPut(Vec<u8>, Vec<u8>),
    KvDel(Vec<u8>),
    /// Deletes keys in `[start, end)`.
    KvDelRange(Vec<u8>, Vec<u8>),
    Delete,
    /// Takes the blocks that version `.0` of this object's name holds and
    /// this one lacks, then deletes that version (04-decisions.md D104).
    Absorb(u64),
    /// The key–value table's `key` has this value (`None`: it is absent)
    /// (04-decisions.md D194, 25-kv-ranges.md §28.2). Exact bytes, not a
    /// checksum: never wrong, and the values asserted are small. Only a
    /// build that has it decodes it.
    AssertKv {
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    },
    /// A [`WireOp::Write`] with the CRC32C of each 4 KiB block of `data`,
    /// computed by the writer and kept to the media (D279): the node checks
    /// them on arrival, and the engine stores them instead of computing
    /// its own. `off` is block-aligned. Sent only to a peer of
    /// [`WRITE_CRCS_VERSION`] or later; [`WireOp::without_crcs`] for older
    /// ones.
    WriteCrcs {
        off: u64,
        data: Vec<u8>,
        crcs: Vec<u32>,
    },
    /// A volume chunk version's blocks `[off, off + len)` (whole blocks)
    /// dropped, from a client to the primary, which decides each block
    /// (D357, D358): a block the version holds is dropped; with `fill`
    /// (write-zeroes), a block another version or branch of the chunk
    /// holds is written with zeros instead, so it reads as zeros rather
    /// than as theirs. Without `fill` (discard), such a block is only
    /// dropped from this version. The primary sends replicas the plain
    /// [`WireOp::Zero`] and writes it decided, never this. Sent only to a
    /// primary of [`ZERO_RANGE_VERSION`] or later.
    ZeroRange {
        off: u64,
        len: u64,
        fill: bool,
    },
    /// No key of the object's key–value table is in `[from, to)` (D431;
    /// 32-kv-transactions.md §35.2): decided by the primary, as
    /// [`WireOp::AssertKv`] is. Sent only to a primary of [`TXN_VERSION`]
    /// or later.
    AssertKvEmpty {
        from: Vec<u8>,
        to: Vec<u8>,
    },
    /// Every read of the object the primary served in a transaction had a
    /// start below `ts`, and the primary knows them: from the first
    /// assertion that carries its `token` on (D446; §35.4). Decided by the
    /// primary; sent only to one of [`TXN_VERSION`] or later.
    AssertReadsBefore {
        ts: u64,
        token: u64,
    },
    /// The object's read marks become unknown (D446): it takes in another
    /// range's rows, whose reads that range's primary served. Decided by
    /// the primary, never sent to replicas; a primary from before
    /// [`TXN_VERSION`] served no such reads, so it is left out for one.
    ForgetReads,
    /// The attribute is absent, or a big-endian u64 at most `max`: a
    /// transaction's write at its start, against the safe point its range
    /// collected below (32-kv-transactions.md §35.6, D514). Decided by the
    /// primary; sent only to one of [`COLLECT_VERSION`] or later, which
    /// alone collects.
    AssertAttrAtMost {
        name: Vec<u8>,
        max: u64,
    },
    /// The object's revision at its primary is this one: dedup's
    /// conversion, on the revision its pass hashed (34-dedup.md §37.10.3).
    /// Only a primary of [`REFS_VERSION`] decodes it.
    AssertRevision(u64),
    /// Makes the blocks from `off` read from a content object instead of
    /// blocks of their own (dedup's conversion, 34-dedup.md §37.10.3):
    /// the unit's blocks from `offset`, one per CRC. Only a primary of
    /// [`REFS_VERSION`] or later decodes it, on a device of format 7.
    Refer {
        off: u64,
        domain: u64,
        content: [u8; 32],
        offset: u8,
        crcs: Vec<u32>,
    },
}

impl WireOp {
    /// The op as a peer from before [`WireOp::WriteCrcs`] reads it: a
    /// plain [`WireOp::Write`]; every other op as it is.
    pub fn without_crcs(self) -> WireOp {
        match self {
            WireOp::WriteCrcs { off, data, .. } => WireOp::Write { off, data },
            o => o,
        }
    }

    pub fn is_assertion(&self) -> bool {
        matches!(
            self,
            WireOp::AssertExists
                | WireOp::AssertAbsent
                | WireOp::AssertAttr { .. }
                | WireOp::AssertKv { .. }
                | WireOp::AssertKvEmpty { .. }
                | WireOp::AssertReadsBefore { .. }
                | WireOp::AssertRevision(_)
                | WireOp::AssertAttrAtMost { .. }
        )
    }

    /// Whether only a build of [`TXN_VERSION`] or later decodes it.
    pub fn is_transactional(&self) -> bool {
        matches!(
            self,
            WireOp::AssertKvEmpty { .. } | WireOp::AssertReadsBefore { .. } | WireOp::ForgetReads
        )
    }
}

pub fn encode_ops(ops: &[WireOp]) -> Vec<u8> {
    let mut e = Enc::new();
    e.u32(ops.len() as u32);
    for op in ops {
        match op {
            WireOp::AssertExists => {
                e.u8(1);
            }
            WireOp::AssertAbsent => {
                e.u8(2);
            }
            WireOp::AssertAttr { name, value } => {
                e.u8(3).bytes(name);
                match value {
                    Some(v) => e.bool(true).bytes(v),
                    None => e.bool(false),
                };
            }
            WireOp::Touch => {
                e.u8(4);
            }
            WireOp::Write { off, data } => {
                e.u8(5).u64(*off).bytes(data);
            }
            WireOp::Zero { off, len } => {
                e.u8(6).u64(*off).u64(*len);
            }
            WireOp::Truncate(n) => {
                e.u8(7).u64(*n);
            }
            WireOp::SetAttr(k, v) => {
                e.u8(8).bytes(k).bytes(v);
            }
            WireOp::RmAttr(k) => {
                e.u8(9).bytes(k);
            }
            WireOp::KvPut(k, v) => {
                e.u8(10).bytes(k).bytes(v);
            }
            WireOp::KvDel(k) => {
                e.u8(11).bytes(k);
            }
            WireOp::KvDelRange(a, b) => {
                e.u8(12).bytes(a).bytes(b);
            }
            WireOp::Delete => {
                e.u8(13);
            }
            WireOp::Absorb(v) => {
                e.u8(14).u64(*v);
            }
            WireOp::AssertKv { key, value } => {
                e.u8(15).bytes(key);
                match value {
                    Some(v) => e.bool(true).bytes(v),
                    None => e.bool(false),
                };
            }
            WireOp::WriteCrcs { off, data, crcs } => {
                e.u8(16).u64(*off).bytes(data).seq(crcs, |e, c| {
                    e.u32(*c);
                });
            }
            WireOp::ZeroRange { off, len, fill } => {
                e.u8(17).u64(*off).u64(*len).bool(*fill);
            }
            WireOp::AssertKvEmpty { from, to } => {
                e.u8(18).bytes(from).bytes(to);
            }
            WireOp::AssertReadsBefore { ts, token } => {
                e.u8(19).u64(*ts).u64(*token);
            }
            WireOp::ForgetReads => {
                e.u8(20);
            }
            WireOp::AssertAttrAtMost { name, max } => {
                e.u8(21).bytes(name).u64(*max);
            }
            WireOp::AssertRevision(r) => {
                e.u8(23).u64(*r);
            }
            WireOp::Refer {
                off,
                domain,
                content,
                offset,
                crcs,
            } => {
                e.u8(22)
                    .u64(*off)
                    .u64(*domain)
                    .raw(content)
                    .u8(*offset)
                    .seq(crcs, |e, c| {
                        e.u32(*c);
                    });
            }
        }
    }
    e.into_vec()
}

pub fn decode_ops(b: &[u8]) -> Result<Vec<WireOp>, DecodeError> {
    let mut d = Dec::new(b);
    let n = d.u32()? as usize;
    if n > b.len() {
        return Err(DecodeError::TooLong(n));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let bytes = |d: &mut Dec<'_>| -> Result<Vec<u8>, DecodeError> { Ok(d.bytes()?.to_vec()) };
        out.push(match d.u8()? {
            1 => WireOp::AssertExists,
            2 => WireOp::AssertAbsent,
            3 => WireOp::AssertAttr {
                name: bytes(&mut d)?,
                value: if d.bool()? {
                    Some(bytes(&mut d)?)
                } else {
                    None
                },
            },
            4 => WireOp::Touch,
            5 => WireOp::Write {
                off: d.u64()?,
                data: bytes(&mut d)?,
            },
            6 => WireOp::Zero {
                off: d.u64()?,
                len: d.u64()?,
            },
            7 => WireOp::Truncate(d.u64()?),
            8 => WireOp::SetAttr(bytes(&mut d)?, bytes(&mut d)?),
            9 => WireOp::RmAttr(bytes(&mut d)?),
            10 => WireOp::KvPut(bytes(&mut d)?, bytes(&mut d)?),
            11 => WireOp::KvDel(bytes(&mut d)?),
            12 => WireOp::KvDelRange(bytes(&mut d)?, bytes(&mut d)?),
            13 => WireOp::Delete,
            14 => WireOp::Absorb(d.u64()?),
            15 => WireOp::AssertKv {
                key: bytes(&mut d)?,
                value: if d.bool()? {
                    Some(bytes(&mut d)?)
                } else {
                    None
                },
            },
            16 => WireOp::WriteCrcs {
                off: d.u64()?,
                data: bytes(&mut d)?,
                crcs: d.seq(4, |d| d.u32())?,
            },
            17 => WireOp::ZeroRange {
                off: d.u64()?,
                len: d.u64()?,
                fill: d.bool()?,
            },
            18 => WireOp::AssertKvEmpty {
                from: bytes(&mut d)?,
                to: bytes(&mut d)?,
            },
            19 => WireOp::AssertReadsBefore {
                ts: d.u64()?,
                token: d.u64()?,
            },
            20 => WireOp::ForgetReads,
            21 => WireOp::AssertAttrAtMost {
                name: bytes(&mut d)?,
                max: d.u64()?,
            },
            23 => WireOp::AssertRevision(d.u64()?),
            22 => WireOp::Refer {
                off: d.u64()?,
                domain: d.u64()?,
                content: d.raw(32)?.try_into().expect("32 bytes"),
                offset: d.u8()?,
                crcs: d.seq(4, |d| d.u32())?,
            },
            k => {
                return Err(DecodeError::Invalid {
                    field: "operation",
                    value: k as u64,
                });
            }
        });
    }
    d.finish()?;
    Ok(out)
}

/// What a [`Msg::Lookup`] returns.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Looked {
    pub size: u64,
    pub attrs: Vec<(Vec<u8>, Vec<u8>)>,
    pub kv: Vec<(Vec<u8>, Vec<u8>)>,
    /// The key–value table's keys and values, in bytes: present only
    /// when the lookup was `sized`, so an older client's answer is
    /// unchanged.
    pub kv_bytes: Option<u64>,
}

/// Keys and values, in order.
pub type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn enc_pairs(e: &mut Enc, pairs: &[(Vec<u8>, Vec<u8>)]) {
    e.seq(pairs, |e, (k, v)| {
        e.bytes(k).bytes(v);
    });
}

fn dec_pairs(d: &mut Dec<'_>) -> Result<Pairs, DecodeError> {
    d.seq(8, |d| Ok((d.bytes()?.to_vec(), d.bytes()?.to_vec())))
}

/// Key–value entries alone ([`Msg::PushKv`]'s payload).
pub fn encode_pairs(pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut e = Enc::new();
    enc_pairs(&mut e, pairs);
    e.into_vec()
}

pub fn decode_pairs(b: &[u8]) -> Result<Pairs, DecodeError> {
    let mut d = Dec::new(b);
    let p = dec_pairs(&mut d)?;
    d.finish()?;
    Ok(p)
}

/// What an entry adds to a [`Msg::PushKv`] payload, counted as the
/// sender splits a table into parts.
pub fn pair_bytes(k: &[u8], v: &[u8]) -> usize {
    k.len() + v.len() + 8
}

pub fn encode_looked(l: &Looked) -> Vec<u8> {
    let mut e = Enc::new();
    e.u64(l.size);
    enc_pairs(&mut e, &l.attrs);
    enc_pairs(&mut e, &l.kv);
    if let Some(n) = l.kv_bytes {
        e.u64(n);
    }
    e.into_vec()
}

pub fn decode_looked(b: &[u8]) -> Result<Looked, DecodeError> {
    let mut d = Dec::new(b);
    let l = Looked {
        size: d.u64()?,
        attrs: dec_pairs(&mut d)?,
        kv: dec_pairs(&mut d)?,
        kv_bytes: if d.remaining() > 0 {
            Some(d.u64()?)
        } else {
            None
        },
    };
    d.finish()?;
    Ok(l)
}

/// An object whole ([`Msg::PushObject`]): its exact size, its data (whole
/// blocks, with each block's CRC), attributes and key–value table.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WireObject {
    pub size: u64,
    pub data: Vec<u8>,
    pub attrs: Vec<(Vec<u8>, Vec<u8>)>,
    pub kv: Vec<(Vec<u8>, Vec<u8>)>,
    /// For an object with holes, the blocks it holds, as (first block,
    /// count) in order; `data` is theirs alone, back to back. None: `data`
    /// is every block from the start. A hole isn't zeros: a volume's
    /// version reads its older versions and its parent's through it
    /// (08-engine.md §7.2, issue #158). Encoded last and only when
    /// present, so an object without holes is what older nodes decode,
    /// and they refuse one with holes rather than fill them.
    pub runs: Option<Vec<(u64, u64)>>,
    /// Its blocks in content objects (dedup, D505), each `at` its first
    /// logical block; none of them in `data` or `runs`. Encoded after
    /// `runs` (which are then always encoded) and only when there are
    /// some: sent only to a node of [`REFS_VERSION`] or later.
    pub refs: Vec<WireRef>,
}

pub fn encode_object(o: &WireObject) -> Vec<u8> {
    let mut e = Enc::new();
    e.u64(o.size).seq(&block_crcs(&o.data), |e, c| {
        e.u32(*c);
    });
    e.bytes(&o.data);
    enc_pairs(&mut e, &o.attrs);
    enc_pairs(&mut e, &o.kv);
    let all = (!o.data.is_empty()).then(|| vec![(0, (o.data.len() / 4096) as u64)]);
    let runs = match (&o.runs, o.refs.is_empty()) {
        (Some(r), _) => Some(r.clone()),
        (None, false) => Some(all.unwrap_or_default()),
        (None, true) => None,
    };
    if let Some(runs) = &runs {
        e.seq(runs, |e, (lb, n)| {
            e.u64(*lb).u64(*n);
        });
    }
    if !o.refs.is_empty() {
        e.seq(&o.refs, |e, r| r.enc(e));
    }
    e.into_vec()
}

/// Decodes and checks the data against its CRCs.
pub fn decode_object(b: &[u8]) -> Result<WireObject, DecodeError> {
    let mut d = Dec::new(b);
    let size = d.u64()?;
    let crcs = d.seq(4, |d| d.u32())?;
    let data = d.bytes()?.to_vec();
    if verify_crcs(&data, &crcs).is_err() {
        return Err(DecodeError::Invalid {
            field: "object data checksum",
            value: 0,
        });
    }
    let attrs = dec_pairs(&mut d)?;
    let kv = dec_pairs(&mut d)?;
    let runs = if d.remaining() > 0 {
        let runs = d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?;
        let held: u64 = runs.iter().map(|(_, n)| *n).sum();
        if held.checked_mul(4096) != Some(data.len() as u64) {
            return Err(DecodeError::Invalid {
                field: "object runs",
                value: held,
            });
        }
        Some(runs)
    } else {
        None
    };
    let refs = if d.remaining() > 0 {
        d.seq(49, WireRef::dec)?
    } else {
        Vec::new()
    };
    let o = WireObject {
        size,
        data,
        attrs,
        kv,
        runs,
        refs,
    };
    d.finish()?;
    Ok(o)
}

/// Encodes a frame: header, body, then `payload`.
/// One network port of a node, in its `PortReport` (26-networks.md
/// §29.8): its state, and its byte counters since boot, all traffic and
/// hyperstor's own (bytes its connections sent and received from the
/// port's addresses), so the reconciler sees what else uses it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortSample {
    /// The netdev (`ibp12s0`).
    pub name: String,
    pub up: bool,
    /// Link speed, Mb/s; 0 when the link reports none.
    pub speed_mbps: u32,
    pub addrs: Vec<std::net::IpAddr>,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub own_tx: u64,
    pub own_rx: u64,
}

impl PortSample {
    fn encode(&self, e: &mut Enc) {
        e.str(&self.name)
            .bool(self.up)
            .u32(self.speed_mbps)
            .seq(&self.addrs, |e, a| {
                e.str(&a.to_string());
            })
            .u64(self.tx_bytes)
            .u64(self.rx_bytes)
            .u64(self.own_tx)
            .u64(self.own_rx);
    }

    fn decode(d: &mut Dec) -> Result<PortSample, DecodeError> {
        Ok(PortSample {
            name: d.str()?.to_string(),
            up: d.bool()?,
            speed_mbps: d.u32()?,
            addrs: d.seq(2, |d| d.str()?.parse().map_err(|_| DecodeError::Utf8))?,
            tx_bytes: d.u64()?,
            rx_bytes: d.u64()?,
            own_tx: d.u64()?,
            own_rx: d.u64()?,
        })
    }
}

pub fn encode_frame(req: u64, msg: &Msg, payload: &[u8]) -> Vec<u8> {
    let mut out = encode_head(req, msg, payload.len(), payload.len());
    out.extend_from_slice(payload);
    out
}

/// A frame's header and body, for a payload of `payload_len` bytes sent
/// after them; `room` more bytes are reserved.
pub fn encode_head(req: u64, msg: &Msg, payload_len: usize, room: usize) -> Vec<u8> {
    let mut body = Enc::with_capacity(64);
    msg.encode_body(&mut body);
    let h = Header {
        kind: msg.kind(),
        flags: if msg.is_response() { FLAG_RESPONSE } else { 0 },
        req,
        body_len: body.len() as u32,
        payload_len: payload_len as u32,
    };
    let mut out = Vec::with_capacity(HEADER_LEN + body.len() + room);
    out.extend_from_slice(&h.encode());
    out.extend_from_slice(body.as_slice());
    out
}

/// CRC32C of each 4 KiB block of `data` (the last block may be short).
pub fn block_crcs(data: &[u8]) -> Vec<u32> {
    data.chunks(4096).map(crc32c).collect()
}

/// Checks `data` against per-block CRCs.
pub fn verify_crcs(data: &[u8], crcs: &[u32]) -> Result<(), FrameError> {
    if data.len().div_ceil(4096) != crcs.len() {
        return Err(FrameError::Checksum(crcs.len()));
    }
    for (i, (b, c)) in data.chunks(4096).zip(crcs).enumerate() {
        if crc32c(b) != *c {
            return Err(FrameError::Checksum(i));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `h` encoded with `version` in the header's version field, as a
    /// build that wrote it would (checksum and all).
    fn header_with_version(h: &Header, version: u16) -> [u8; HEADER_LEN] {
        let mut b = h.encode();
        let mut e = Enc::with_capacity(2);
        e.u16(version);
        b[4..6].copy_from_slice(e.as_slice());
        let c = crc32c(&b[..HEADER_LEN - 4]);
        let mut e = Enc::with_capacity(4);
        e.u32(c);
        b[HEADER_LEN - 4..].copy_from_slice(e.as_slice());
        b
    }

    /// Frames stay readable across a rolling install (I311): a header
    /// says version 2, the layout every build since D150 reads, whatever
    /// the protocol's version, and one that says 2 or 3 is read.
    #[test]
    fn frame_headers_stay_readable_by_older_builds() {
        let h = Header {
            kind: kind::HELLO,
            flags: 0,
            req: 7,
            body_len: 12,
            payload_len: 0,
        };
        let ours = h.encode();
        // What a version-2 build writes and reads: the same bytes.
        assert_eq!(ours, header_with_version(&h, 2));
        for v in [2, 3] {
            let back = Header::decode(&header_with_version(&h, v)).unwrap();
            assert_eq!((back.kind, back.req, back.body_len), (h.kind, 7, 12));
        }
        for v in [1, 4] {
            assert!(matches!(
                Header::decode(&header_with_version(&h, v)),
                Err(FrameError::Version(x)) if x == v
            ));
        }
    }

    fn all() -> Vec<Msg> {
        let to = Target {
            pool: 1,
            pg: 2,
            map_epoch: 3,
            pg_epoch: 4,
            lease: 5,
        };
        let key = WireKey {
            ns: 1,
            name: b"vol".to_vec(),
            version: 9,
        };
        vec![
            Msg::Hello {
                min_version: 1,
                max_version: 1,
                id: 5,
                instance: 6,
            },
            Msg::Host {
                name: "hv-7".into(),
            },
            Msg::Capability {
                sealed: vec![1, 2, 3],
            },
            Msg::FsHeartbeat {
                id: "fsmeta-1".into(),
                addr: "127.0.0.1:7450".into(),
            },
            Msg::FsBeat {
                id: "fsmeta-1".into(),
                addr: "127.0.0.1:7450".into(),
                rooms: 3,
            },
            Msg::FsBeatOk {
                map_epoch: 9,
                version: 4,
                rooms: vec![
                    space::FsRoom {
                        fs: u128::MAX - 1,
                        referenced: 1 << 30,
                        avail: Some(5 << 30),
                    },
                    space::FsRoom {
                        fs: 7,
                        referenced: 0,
                        avail: None,
                    },
                ],
            },
            Msg::FsOwner {
                name: "alice".into(),
                groups: vec![500],
            },
            Msg::FsOwnerOk {
                extents: vec![(0, 1 << 31, 65536), (100_000, 3, 1)],
            },
            Msg::FsIdmap {
                tenant: 1,
                project: 2,
                fs: vec![7, u128::MAX],
            },
            Msg::FsIdmapOk { required: true },
            Msg::FsCall,
            Msg::FsReply,
            Msg::FsWrite {
                to,
                key: key.clone(),
                off: 8192,
                crcs: vec![3],
                version: 5,
            },
            Msg::FsFence {
                to,
                key: key.clone(),
                version: 6,
                from: 12345,
                end: FENCE_TO_END,
                epoch: 0,
            },
            Msg::FsFence {
                to,
                key: key.clone(),
                version: 7,
                from: 4096,
                end: 1 << 20,
                epoch: 0,
            },
            Msg::FsFence {
                to,
                key: key.clone(),
                version: 8,
                from: 0,
                end: FENCE_TO_END,
                epoch: 3,
            },
            Msg::FsFence {
                to,
                key: key.clone(),
                version: 9,
                from: 8192,
                end: 1 << 21,
                epoch: 4,
            },
            Msg::FsFloor {
                lineage: u128::MAX - 5,
                branch: 2,
                epoch: 11,
            },
            Msg::FsFloorOk { map_epoch: 12 },
            Msg::StartTls,
            Msg::StartTlsOk,
            Msg::StartTlsOffer { encrypt: true },
            Msg::StartTlsOffer { encrypt: false },
            Msg::StartTlsEncrypted,
            Msg::StartRdma {
                qpn: 0x1234,
                psn: 0xab_cdef,
                lid: 44,
                gid: 0xfe80_0000_0000_0000_0102_0304_0506_0708,
                window: 96,
                chunk: 16896,
                mtu: Some(4096),
            },
            Msg::StartRdmaOk {
                qpn: 9,
                psn: 1,
                lid: 23,
                gid: 7,
                window: 96,
                chunk: 16896,
                mtu: None,
            },
            Msg::NodeHost {
                node: 2,
                name: "storage-2".into(),
            },
            Msg::Unauthenticated {
                device: 2000,
                peers: vec![("192.0.2.7".into(), 3), ("2001:db8::7".into(), 1)],
            },
            Msg::HelloOk {
                version: 1,
                node: 2,
                map_epoch: 3,
            },
            Msg::Ping,
            Msg::Pong,
            Msg::GetMap { have_epoch: 7 },
            Msg::Map {
                epoch: 8,
                map: vec![1, 2, 3],
            },
            Msg::Write {
                to,
                key: key.clone(),
                off: 4096,
                crcs: vec![1, 2],
            },
            Msg::WriteOk { revision: 3 },
            Msg::Read {
                to,
                key: key.clone(),
                off: 0,
                len: 8192,
            },
            Msg::ReadOk { crcs: vec![4] },
            Msg::Repl {
                to,
                seq: 11,
                key,
                off: 0,
                crcs: vec![],
            },
            Msg::ReplOk { revision: 12 },
            Msg::Push {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"p".to_vec(),
                    version: 0,
                },
                crcs: vec![5],
            },
            Msg::PushOk,
            Msg::Exec {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
            },
            Msg::ExecOk,
            Msg::ReplExec {
                to,
                seq: 4,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
            },
            Msg::Lookup {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                kv_from: b"a".to_vec(),
                kv_to: Some(b"z".to_vec()),
                kv_limit: 10,
                sized: false,
                read_ts: 0,
            },
            Msg::Lookup {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                kv_from: vec![],
                kv_to: None,
                kv_limit: 0,
                sized: true,
                read_ts: 0,
            },
            Msg::Lookup {
                to,
                key: WireKey {
                    ns: 4,
                    name: b"r".to_vec(),
                    version: 0,
                },
                kv_from: b"a".to_vec(),
                kv_to: None,
                kv_limit: 7,
                sized: true,
                read_ts: 1 << 52,
            },
            Msg::LookupOk { found: true },
            Msg::PushObject {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
            },
            Msg::PushKv {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
            },
            Msg::Digests { to, deep: true },
            Msg::DigestsOk,
            Msg::Holds { to },
            Msg::HoldsOk,
            Msg::Referring { to, after: None },
            Msg::Referring {
                to,
                after: Some(WireKey {
                    ns: 1,
                    name: b"k".to_vec(),
                    version: 3,
                }),
            },
            Msg::ReferringOk { next: None },
            Msg::Heartbeat { node: 3 },
            Msg::HeartbeatOk {
                map_epoch: 4,
                lease_ms: 2000,
            },
            Msg::Fence {
                epoch: 9,
                pgs: vec![(1, 2), (1, 7)],
            },
            Msg::FenceOk,
            Msg::MapPush {
                epoch: 9,
                map: vec![1, 2],
            },
            Msg::MapPushOk,
            Msg::PeerDown {
                reporter: 1,
                peer: 2,
            },
            Msg::PeerDownOk,
            Msg::EndpointDown {
                reporter: 1,
                addr: "192.0.2.1:9100".parse().unwrap(),
            },
            Msg::PortReport {
                node: 1,
                ports: vec![PortSample {
                    name: "ibp12s0".into(),
                    up: true,
                    speed_mbps: 200_000,
                    addrs: vec!["192.0.2.1".parse().unwrap()],
                    tx_bytes: 1 << 40,
                    rx_bytes: 7,
                    own_tx: 1 << 30,
                    own_rx: 3,
                }],
            },
            Msg::BackfillDone {
                pool: 1,
                pg: 2,
                pg_epoch: 3,
                device: 4,
            },
            Msg::BackfillOk { map_epoch: 5 },
            Msg::Lease {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                mode: LEASE_RW,
                takeover: true,
                label: "vhost:node-1".into(),
            },
            Msg::LeaseOk { version: 3 },
            Msg::LeaseHeld {
                holder: 9,
                delegates: vec![10, 11],
                remaining_ms: 1500,
                label: "tool".into(),
            },
            Msg::LeaseDelegates {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                delegates: vec![12],
            },
            Msg::LeasePromote {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                label: "vhost:target".into(),
                dry_run: true,
            },
            Msg::LeaseRelease {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
            },
            Msg::LeaseRenew {
                pool: 0,
                map_epoch: 7,
                leases: vec![(1, 2, b"h/1".to_vec(), 8), (5, 6, b"h/2".to_vec(), 9)],
            },
            Msg::LeaseRenewOk {
                results: vec![(LEASE_RENEWED, 2), (LEASE_LOST, 0)],
            },
            Msg::Blocklist { ids: vec![77, 78] },
            Msg::BlocklistOk { map_epoch: 8 },
            Msg::DeviceFailed { device: 2001 },
            Msg::DeviceSpace {
                device: 2001,
                total_bytes: 1 << 40,
                free_bytes: 1 << 39,
            },
            Msg::DeviceKind {
                device: 2001,
                kind: 1,
            },
            Msg::DeviceFormat {
                device: 2001,
                format: 2,
            },
            Msg::PgSplit {
                pool: 1,
                pg: 9,
                pg_epoch: 77,
                device: 2001,
            },
            Msg::CacheRelease { pool: 3, pg: 12 },
            Msg::ReadCopy {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
                layers: Some(vec![(2, 0, 5)]),
                off: 4096,
                len: 8192,
            },
            Msg::ReadCopy {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"o".to_vec(),
                    version: 3,
                },
                layers: None,
                off: 0,
                len: 4096,
            },
            Msg::MemberSlow {
                reporter: 1000,
                pool: 1,
                pg: 2,
                pg_epoch: 3,
                device: 2000,
            },
            Msg::ScrubReport {
                pool: 1,
                pg: 2,
                unresolved: 4,
            },
            Msg::ScrubAges { pool: 1 },
            Msg::ScrubAgesOk {
                pgs: vec![(0, 0, 0), (7, 1_700_000_000, 1_699_000_000)],
            },
            Msg::ScrubNow {
                pgs: vec![(1, 2), (1, 9)],
                deep: true,
                cancel: false,
            },
            Msg::ScrubNowOk { queued: 2 },
            Msg::Stuck {
                device: 1000,
                pgs: vec![(1, 2, 6_305_791), (1, 9, 0)],
            },
            Msg::StuckState,
            Msg::StuckStateOk {
                stuck: vec![(1000, 1, 2, 6_305_791)],
            },
            Msg::DriveState,
            Msg::DriveStateOk {
                drives: vec![(2, "controller resetting: not read".into())],
            },
            Msg::FormatState,
            Msg::FormatStateOk {
                formats: vec![(2, 2), (3, 4)],
            },
            Msg::DeviceSlow { device: 2002 },
            Msg::DedupBacklog {
                device: 1001,
                pools: vec![PoolBacklog {
                    pool: 3,
                    bytes: 5 << 30,
                    rate: 64 << 20,
                    since_secs: 7200,
                }],
            },
            Msg::BacklogState,
            Msg::BacklogStateOk {
                backlogs: vec![(
                    1001,
                    PoolBacklog {
                        pool: 3,
                        bytes: 0,
                        rate: 1,
                        since_secs: 0,
                    },
                )],
            },
            Msg::SlowState,
            Msg::SlowStateOk {
                slow: vec![(2, false), (1001, true)],
            },
            Msg::Timestamps { count: 32 },
            Msg::TimestampsOk { first: 1 << 52 },
            Msg::SafePoint {
                below: 1 << 51,
                pgs: vec![(1, 7, 128), (2, 0, 64)],
            },
            Msg::SafePointOk {
                ts: 1 << 52,
                collect: 1 << 51,
            },
            Msg::DedupSweep {
                pool: 3,
                pgs: vec![(1, 9, 128, 4), (2, 1 << 40, 64, 5)],
                bytes: None,
                freed: None,
            },
            Msg::DedupSweep {
                pool: 3,
                pgs: vec![(1, 9, 128, 4), (2, 1 << 40, 64, 5)],
                bytes: Some(vec![(1 << 30, 1 << 20), (0, 0)]),
                freed: None,
            },
            Msg::DedupSweep {
                pool: 3,
                pgs: vec![],
                bytes: Some(vec![]),
                freed: Some(vec![(7, 1 << 40), (8, 3)]),
            },
            Msg::DedupSweep {
                pool: 3,
                pgs: vec![],
                bytes: Some(vec![]),
                freed: Some(vec![]),
            },
            Msg::DedupSweepOk {
                running: 5,
                complete: 4,
                pool: None,
            },
            Msg::DedupSweepOk {
                running: 5,
                complete: 4,
                pool: Some(SweptPool {
                    measured: Some((1 << 33, 1 << 31)),
                    swept_off: true,
                    free_held: None,
                }),
            },
            Msg::DedupSweepOk {
                running: 0,
                complete: 0,
                pool: Some(SweptPool {
                    measured: None,
                    swept_off: false,
                    free_held: Some(true),
                }),
            },
            Msg::KvHold {
                name: "fs/7/3".into(),
                ts: 1 << 52,
            },
            Msg::KvHoldOk {
                safe_point: 1 << 51,
            },
            Msg::PgUsage {
                device: 2000,
                full: true,
                pgs: vec![(1, 2, 4096), (1, 3, 0)],
            },
            Msg::PgUsageOk { known: 2 },
            Msg::PgSpace {
                device: 2000,
                full: true,
                heads: 7,
            },
            Msg::PgSpaceOk { known: 2, heads: 8 },
            Msg::PerfReport {
                report: perf::PerfReport {
                    device: 1001,
                    window_ms: 5000,
                    pgs: vec![perf::PgHeat {
                        pool: 1,
                        pg: 7,
                        reads: 40,
                        writes: 9,
                        read_bytes: 40 << 12,
                        write_bytes: 9 << 12,
                        top: vec![(1 << 100, 0, 30, 30 << 12), (5, 2, 19, 19 << 12)],
                    }],
                    service: vec![perf::Service {
                        op: perf::Service::COMMIT,
                        count: 3,
                        bytes: 1 << 20,
                        buckets: [0, 0, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                        max_us: 120,
                    }],
                    inflight_max: 17,
                    drive: Some(perf::Drive {
                        model: "M".into(),
                        firmware: "F".into(),
                        temperature_mc: Some(41850),
                        link: Some((4, 4, 80, 80)),
                        numa: (1, 0),
                        write_cache: true,
                        smart: Some(perf::Smart {
                            temperature_k: 315,
                            percentage_used: 3,
                            throttle_seconds: [12, 0],
                            ..Default::default()
                        }),
                        smart_note: String::new(),
                    }),
                },
            },
            Msg::PerfReport {
                report: perf::PerfReport::default(),
            },
            Msg::LeaderState,
            Msg::LeaderStateOk {
                heard: vec![(0, 40), (1, 1200)],
                inconsistent: vec![(1, 2, 3)],
                flapping: vec![(2, 6)],
                space: vec![(1000, 1 << 30, 1 << 29)],
            },
            Msg::Noted { map_epoch: 9 },
            Msg::Fetch {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
            },
            Msg::FetchOk { found: true },
            Msg::FetchPart {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
                first: false,
                kv_from: b"k7".to_vec(),
            },
            Msg::FetchPartOk {
                found: true,
                next: Some(b"k9".to_vec()),
            },
            Msg::FetchPartOk {
                found: false,
                next: None,
            },
            Msg::ReadAt {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
                layers: vec![(2, 0, 5), (0, 1, 3)],
                off: 4096,
                len: 8192,
            },
            Msg::Versions {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
            },
            Msg::VersionsOk {
                versions: vec![1, 3, 9],
            },
            Msg::Sources {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
                layers: vec![(2, 0, 5)],
                off: 0,
                len: 4096,
            },
            Msg::ReadAtOk {
                crcs: vec![1, 2],
                sources: vec![(0, 3), (u32::MAX, 0)],
            },
            Msg::DedupLookup {
                to,
                domain: 3,
                ids: vec![([1; 32], 7), ([2; 32], u64::MAX)],
                from: None,
            },
            Msg::DedupLookup {
                to,
                domain: 3,
                ids: vec![([1; 32], 7)],
                from: Some((vec![9; 28], 5)),
            },
            Msg::DedupConvert {
                to,
                name: vec![9; 24],
                version: 0,
            },
            Msg::DedupConvertOk,
            Msg::DedupUndo {
                to,
                max_bytes: 64 << 20,
                pace: None,
            },
            Msg::DedupUndo {
                to,
                max_bytes: 64 << 20,
                pace: Some(UndoPace {
                    kib_s: 21,
                    ms: 5000,
                }),
            },
            Msg::DedupUndoOk {
                rewritten: 1 << 20,
                left: 0,
            },
            Msg::DedupLookupOk {
                answers: vec![DEDUP_NEW, DEDUP_SEEN, DEDUP_PRESENT],
            },
            Msg::ReadRefsOk {
                crcs: vec![1, 2, 3],
                sources: vec![],
                refs: vec![WireRef {
                    at: 1,
                    domain: 9,
                    content: [4; 32],
                    offset: 14,
                    crcs: vec![2, 3],
                }],
            },
            Msg::DropVersions {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 0,
                },
                from: 4,
                upto: 9,
            },
            Msg::Flatten {
                to,
                key: WireKey {
                    ns: 1,
                    name: b"c".to_vec(),
                    version: 7,
                },
                layers: vec![(0, 0, 3)],
            },
            Msg::Watch {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                version: 4,
            },
            Msg::WatchOk {
                event: WATCH_QUIESCE,
                token: 11,
            },
            Msg::Quiesced {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                token: 11,
            },
            Msg::Snapshot {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                token: 5,
            },
            Msg::Quiesce {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                token: 5,
            },
            Msg::Release {
                to,
                key: WireKey {
                    ns: 3,
                    name: b"h".to_vec(),
                    version: 0,
                },
                token: 5,
            },
            Msg::Error {
                code: Code::NotPrimary,
                map_epoch: 5,
                detail: "x".into(),
            },
        ]
    }

    #[test]
    fn frames_round_trip() {
        for m in all() {
            let payload = vec![7u8; 100];
            let f = encode_frame(42, &m, &payload);
            let h = Header::decode(f[..HEADER_LEN].try_into().unwrap()).unwrap();
            assert_eq!(h.req, 42);
            assert_eq!(h.flags & FLAG_RESPONSE != 0, m.is_response());
            let body = &f[HEADER_LEN..HEADER_LEN + h.body_len as usize];
            assert_eq!(Msg::decode(h.kind, body).unwrap(), m);
            assert_eq!(&f[HEADER_LEN + h.body_len as usize..], &payload[..]);
        }
    }

    /// D567: a leader of protocol 27 sent `DedupUndo`'s rate as MiB/s in
    /// two bytes; a node of 28 reads it as a pace with no time limit.
    #[test]
    fn an_undo_rate_from_protocol_27_reads_as_a_pace_without_a_limit() {
        let to = Target::default();
        let mut e = Enc::new();
        to.enc(&mut e);
        e.u64(64 << 20).u16(3);
        let m = Msg::decode(kind::DEDUP_UNDO, &e.into_vec()).unwrap();
        assert_eq!(
            m,
            Msg::DedupUndo {
                to,
                max_bytes: 64 << 20,
                pace: Some(UndoPace {
                    kib_s: 3 << 10,
                    ms: 0
                }),
            }
        );
    }

    #[test]
    fn operation_lists_objects_and_lookups_round_trip() {
        let ops = vec![
            WireOp::AssertExists,
            WireOp::AssertAbsent,
            WireOp::AssertAttr {
                name: b"v".to_vec(),
                value: Some(b"7".to_vec()),
            },
            WireOp::AssertAttr {
                name: b"w".to_vec(),
                value: None,
            },
            WireOp::Touch,
            WireOp::Write {
                off: 4096,
                data: vec![1; 4096],
            },
            WireOp::Zero { off: 0, len: 4096 },
            WireOp::ZeroRange {
                off: 8192,
                len: 4096,
                fill: true,
            },
            WireOp::ZeroRange {
                off: 0,
                len: 8192,
                fill: false,
            },
            WireOp::Truncate(9),
            WireOp::SetAttr(b"a".to_vec(), b"b".to_vec()),
            WireOp::RmAttr(b"a".to_vec()),
            WireOp::KvPut(b"k".to_vec(), vec![0, 255]),
            WireOp::KvDel(b"k".to_vec()),
            WireOp::KvDelRange(b"a".to_vec(), b"z".to_vec()),
            WireOp::Delete,
            WireOp::Absorb(7),
            WireOp::AssertKv {
                key: b"k".to_vec(),
                value: Some(b"v".to_vec()),
            },
            WireOp::AssertKv {
                key: b"k".to_vec(),
                value: None,
            },
            WireOp::AssertKvEmpty {
                from: b"r\0\x01a".to_vec(),
                to: b"r\0\x01b".to_vec(),
            },
            WireOp::AssertReadsBefore {
                ts: 1 << 52,
                token: u64::MAX,
            },
            WireOp::ForgetReads,
            WireOp::AssertAttrAtMost {
                name: b"kv.collected".to_vec(),
                max: 1 << 52,
            },
            WireOp::AssertRevision(42),
            WireOp::Refer {
                off: 65536,
                domain: 7,
                content: [1; 32],
                offset: 0,
                crcs: vec![5; 16],
            },
            WireOp::WriteCrcs {
                off: 8192,
                data: vec![2; 8192],
                crcs: vec![7, 9],
            },
        ];
        assert_eq!(decode_ops(&encode_ops(&ops)).unwrap(), ops);
        // For a peer from before D279: plain writes, the rest unchanged.
        let old: Vec<WireOp> = ops.iter().cloned().map(WireOp::without_crcs).collect();
        assert_eq!(
            old.last(),
            Some(&WireOp::Write {
                off: 8192,
                data: vec![2; 8192]
            })
        );
        assert_eq!(old[..old.len() - 1], ops[..ops.len() - 1]);
        assert!(decode_ops(&[1, 0, 0, 0, 99]).is_err());
        let o = WireObject {
            size: 5000,
            data: vec![3; 8192],
            attrs: vec![(b"v".to_vec(), b"1".to_vec())],
            kv: vec![(b"x".to_vec(), b"y".to_vec())],
            runs: None,
            refs: Vec::new(),
        };
        let mut enc = encode_object(&o);
        assert_eq!(decode_object(&enc).unwrap(), o);
        // With holes: the blocks held, and their data alone.
        let sparse = WireObject {
            size: 5 * 4096,
            data: vec![4; 2 * 4096],
            runs: Some(vec![(1, 1), (4, 1)]),
            ..o.clone()
        };
        assert_eq!(decode_object(&encode_object(&sparse)).unwrap(), sparse);
        let short = WireObject {
            runs: Some(vec![(1, 3)]),
            ..sparse.clone()
        };
        assert!(decode_object(&encode_object(&short)).is_err());
        // With references (protocol 19): the runs encoded too, the
        // referenced blocks in neither.
        for runs in [None, Some(vec![(0, 1), (40, 1)])] {
            let refd = WireObject {
                size: 64 * 4096,
                data: vec![5; if runs.is_some() { 2 } else { 1 } * 4096],
                runs: runs.clone(),
                refs: vec![WireRef {
                    at: 16,
                    domain: 1,
                    content: [6; 32],
                    offset: 0,
                    crcs: vec![1; 16],
                }],
                ..o.clone()
            };
            let back = decode_object(&encode_object(&refd)).unwrap();
            assert_eq!(back.refs, refd.refs);
            assert_eq!(back.runs, runs.or(Some(vec![(0, 1)])));
        }
        let holds = vec![(
            WireKey {
                ns: 1,
                name: b"c".to_vec(),
                version: 2,
            },
            HeldBlocks {
                digest: 9,
                blocks: 3,
            },
        )];
        assert_eq!(decode_holds(&encode_holds(&holds)).unwrap(), holds);
        // A flipped data byte is refused.
        let at = enc.len() - 40;
        enc[at] ^= 1;
        assert!(decode_object(&enc).is_err());
        let mut l = Looked {
            size: 3,
            attrs: vec![(b"a".to_vec(), b"b".to_vec())],
            kv: vec![(b"k".to_vec(), b"v".to_vec())],
            kv_bytes: None,
        };
        let plain = encode_looked(&l);
        assert_eq!(decode_looked(&plain).unwrap(), l);
        // Sized: the count follows, and the rest reads as before.
        l.kv_bytes = Some(2);
        let sized = encode_looked(&l);
        assert_eq!(sized.len(), plain.len() + 8);
        assert_eq!(&sized[..plain.len()], &plain[..]);
        assert_eq!(decode_looked(&sized).unwrap(), l);
    }

    #[test]
    fn scrub_detail_rides_in_the_payload_and_may_grow() {
        let r = ScrubDetail {
            started: 1_700_000_000,
            took_ms: 1234,
            deep: true,
            compared: 100,
            inconsistent: 2,
            repaired: 1,
            damaged: 1,
            holes: 3,
            holes_repaired: 3,
            holes_skipped: String::new(),
        };
        let mut b = encode_scrub_detail(&r);
        assert_eq!(decode_scrub_detail(&b).unwrap(), r);
        // Fields added later are ignored by this decoder.
        b.extend_from_slice(&[7, 7, 7]);
        assert_eq!(decode_scrub_detail(&b).unwrap(), r);
        // The body stays what a map service from before reads.
        let frame = encode_frame(
            9,
            &Msg::ScrubReport {
                pool: 1,
                pg: 2,
                unresolved: 0,
            },
            &b,
        );
        let h = Header::decode(frame[..HEADER_LEN].try_into().unwrap()).unwrap();
        let body = &frame[HEADER_LEN..HEADER_LEN + h.body_len as usize];
        assert_eq!(
            Msg::decode(h.kind, body).unwrap(),
            Msg::ScrubReport {
                pool: 1,
                pg: 2,
                unresolved: 0
            }
        );
        assert!(decode_scrub_detail(&b[..5]).is_err());
    }

    /// D581: without an MTU both messages are what version 14 sent,
    /// which such a peer reads and sends; with one, two bytes more.
    #[test]
    fn a_start_rdma_without_an_mtu_is_what_version_14_sent() {
        for ok in [false, true] {
            let msg = |mtu| {
                let (qpn, psn, lid, gid, window, chunk) = (9, 1, 23, 7, 96, 16896);
                if ok {
                    Msg::StartRdmaOk {
                        qpn,
                        psn,
                        lid,
                        gid,
                        window,
                        chunk,
                        mtu,
                    }
                } else {
                    Msg::StartRdma {
                        qpn,
                        psn,
                        lid,
                        gid,
                        window,
                        chunk,
                        mtu,
                    }
                }
            };
            let frame = |m: &Msg| encode_frame(1, m, &[])[HEADER_LEN..].to_vec();
            let (old, new) = (frame(&msg(None)), frame(&msg(Some(1024))));
            assert_eq!(old.len(), 4 + 4 + 2 + 16 + 4 + 4);
            assert_eq!(new[..old.len()], old[..]);
            assert_eq!(new[old.len()..], 1024u16.to_le_bytes());
            let kind = msg(None).kind();
            assert_eq!(Msg::decode(kind, &old), Ok(msg(None)));
            assert_eq!(Msg::decode(kind, &new), Ok(msg(Some(1024))));
            assert!(Msg::decode(kind, &new[..old.len() + 1]).is_err());
        }
    }

    #[test]
    fn corrupt_headers_and_bodies_are_refused() {
        let f = encode_frame(1, &Msg::Ping, &[]);
        for i in 0..HEADER_LEN {
            let mut g = f.clone();
            g[i] ^= 0x40;
            assert!(
                Header::decode(g[..HEADER_LEN].try_into().unwrap()).is_err(),
                "byte {i}"
            );
        }
        let w = encode_frame(1, &all()[6], &[]);
        let h = Header::decode(w[..HEADER_LEN].try_into().unwrap()).unwrap();
        let body = &w[HEADER_LEN..HEADER_LEN + h.body_len as usize];
        for cut in 0..body.len() {
            assert!(Msg::decode(h.kind, &body[..cut]).is_err(), "cut {cut}");
        }
        let mut long = body.to_vec();
        long.push(0);
        assert!(Msg::decode(h.kind, &long).is_err(), "trailing bytes");
        assert_eq!(Msg::decode(500, body), Err(FrameError::Kind(500)));
    }

    #[test]
    fn crcs() {
        let d = vec![3u8; 10000];
        let c = block_crcs(&d);
        assert_eq!(c.len(), 3);
        verify_crcs(&d, &c).unwrap();
        let mut bad = d.clone();
        bad[5000] ^= 1;
        assert_eq!(verify_crcs(&bad, &c), Err(FrameError::Checksum(1)));
    }
}
